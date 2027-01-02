"""Consumer de validation : trie les messages de bluesky.veille.v1, puis les stocke.

    message valide   → normalisé, puis déposé dans MinIO (bucket raw), dans un fichier JSON Lines
    message invalide → envoyé dans la DLQ bluesky.veille.v1.dlq ET déposé en quarantaine dans MinIO, avec le motif
Un message invalide ne bloque donc jamais les autres, et il n'est jamais perdu.
Kafka efface les messages de bluesky.veille.v1 au bout de 7 jours ; les fichiers de raw, eux, restent.

C'est un batch : il trie tout ce qui est arrivé depuis le dernier lancement, dépose UN fichier, puis s'arrête.

Lancer (depuis la racine du dépôt, .venv activé, bluesky-kafka et bluesky-minio démarrés) :
    python bluesky_project/consumers/validation/valider.py                        # trier les nouveaux messages
    python bluesky_project/consumers/validation/valider.py --rejouer 2027-01-02   # renvoyer la quarantaine d'un jour dans le topic d'origine
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from confluent_kafka import Consumer, KafkaException, Producer
from jsonschema import Draft202012Validator, FormatChecker

sys.path.append(str(Path(__file__).parent.parent.parent))   # pour trouver journal.py, dans bluesky_project/
from journal import arreter, noter

TOPIC = "bluesky.veille.v1"
TOPIC_DLQ = "bluesky.veille.v1.dlq"
GROUPE = "g_validation"
BUCKET_VALIDE = "raw"                                    # les messages validés, doublons compris (silver.py les écarte)
BUCKET_REJETS = "quarantine"
PREFIXE = "bluesky/veille"
VERSION = "valider-v1"                                   # notée dans chaque rejet : on saura quelles règles l'ont refusé
FICHIER_ENV = Path(__file__).parent.parent.parent / ".env"

# ------------------------------------------------ LES RÈGLES
TEXTE = {"type": "string", "pattern": r"\S"}             # une chaîne avec au moins un caractère visible

# Niveaux 1 et 2 : les champs obligatoires, leur type et leur format. L'enveloppe est la même pour les deux sources.
ENVELOPPE = {
    "type": "object",
    "required": ["event_id", "event_type", "event_time", "source", "version", "payload"],
    "properties": {
        "event_id": TEXTE,
        "event_type": TEXTE,
        "event_time": {"type": "string", "format": "date-time"},
        "source": {"enum": ["bluesky-recherche", "postgres-mentions"]},
        "version": {"const": "1.0"},                     # une version inconnue peut avoir changé de forme : on ne devine pas
        "payload": {"type": "object"},
    },
}
# Le contenu change selon la source. Les champs en plus sont acceptés : une source peut en ajouter sans nous casser.
PAYLOAD = {
    "bluesky-recherche": {
        "required": ["mot", "post"],
        "properties": {"mot": TEXTE, "post": {
            "type": "object",
            "required": ["uri", "author", "record"],
            "properties": {
                "uri": {"type": "string", "pattern": "^at://"},
                "author": {"type": "object", "required": ["did", "handle"], "properties": {"did": TEXTE, "handle": TEXTE}},
                "record": {"type": "object", "properties": {"text": {"type": "string"}}},   # texte vide accepté : post avec seulement une image
                "likeCount": {"type": "integer", "minimum": 0},
            },
        }},
    },
    "postgres-mentions": {
        "required": ["id", "mot", "texte"],
        "properties": {"id": {"type": "integer", "minimum": 1}, "mot": TEXTE, "texte": TEXTE},
    },
}
TYPES = {"bluesky-recherche": ["bluesky.post.trouve"], "postgres-mentions": ["mention.enregistree", "mention.supprimee"]}

formats = FormatChecker()                                # sans lui, jsonschema ignore « format »


@formats.checks("date-time", raises=ValueError)
def est_une_date(valeur):
    """Une date ISO 8601 qui existe (pas de 32 janvier) et qui donne son fuseau."""
    return not isinstance(valeur, str) or datetime.fromisoformat(valeur).tzinfo is not None


def erreurs_schema(objet, schema):
    """TOUTES les erreurs, pas seulement la première : le motif dans la DLQ sera complet."""
    textes = []
    for e in Draft202012Validator(schema, format_checker=formats).iter_errors(objet):
        chemin, motif = list(map(str, e.absolute_path)), e.message[:200]
        if e.validator == "required":                    # jsonschema nomme le champ absent dans sa phrase : « 'texte' is a required property »
            chemin, motif = [*chemin, e.message.split("'")[1]], "champ obligatoire absent"
        textes.append(f"{'.'.join(chemin) or 'message'} : {motif}")
    return textes


def valider(event):
    """La liste des erreurs d'un message. Vide = valide."""
    erreurs = erreurs_schema(event, ENVELOPPE)
    if erreurs:
        return erreurs                                   # enveloppe cassée : inutile de regarder à l'intérieur
    source, payload = event["source"], event["payload"]
    erreurs = [f"payload.{e}" for e in erreurs_schema(payload, PAYLOAD[source])]

    # Niveau 3, règle métier : un message ne peut pas venir du futur (1 h de tolérance pour les horloges décalées)
    if datetime.fromisoformat(event["event_time"]) > datetime.now(timezone.utc) + timedelta(hours=1):
        erreurs.append(f"event_time : {event['event_time']} est dans le futur")
    # Niveau 4, cohérence entre les champs
    if event["event_type"] not in TYPES[source]:
        erreurs.append(f"event_type : {event['event_type']} n'existe pas pour {source}")
    if not erreurs:
        debut = f"mentions|{payload['id']}|" if source == "postgres-mentions" else f"{payload['mot']}|{payload['post']['uri']}"
        if not event["event_id"].startswith(debut):
            erreurs.append("event_id : ne correspond pas au contenu du message")
    return erreurs


def normaliser(event):
    """Une seule écriture pour chaque valeur. L'appliquer deux fois donne le même résultat (idempotent)."""
    date = datetime.fromisoformat(event["event_time"]).astimezone(timezone.utc)
    return event | {
        "event_time": date.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "payload": event["payload"] | {"mot": event["payload"]["mot"].strip().lower()},
    }


def trier(octets):
    """Un message Kafka → (message, erreurs). S'il y a des erreurs, le message est rendu tel que reçu."""
    texte = (octets or b"").decode(errors="backslashreplace")
    try:
        event = json.loads(texte)
    except json.JSONDecodeError as erreur:
        return texte, [f"JSON illisible : {erreur}"]
    erreurs = valider(event)
    return (event if erreurs else normaliser(event)), erreurs


# ------------------------------------------------ KAFKA ET MINIO
def connecter_s3():
    env = dict(ligne.strip().split("=", 1) for ligne in FICHIER_ENV.read_text().splitlines() if "=" in ligne)
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_URL", "http://127.0.0.1:9002"),
        aws_access_key_id="veille",
        aws_secret_access_key=env["MINIO_PASSWORD"],
        region_name="us-east-1",
    )


def deposer(s3, bucket, nom, lignes):
    """Dépose un fichier JSON Lines. date= : le jour du DÉPÔT (UTC), pas la date du post. L'heure évite d'écraser le fichier précédent."""
    try:
        s3.create_bucket(Bucket=bucket)
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    cle = f"{PREFIXE}/{datetime.now(timezone.utc):date=%Y-%m-%d/{nom}-%Hh%Mm%S}.jsonl"
    s3.put_object(Bucket=bucket, Key=cle, Body=("\n".join(lignes) + "\n").encode())
    noter("fichier_depose", f"{len(lignes)} messages → {bucket}/{cle}", bucket=bucket, cle=cle, messages=len(lignes))


KAFKA = {"bootstrap.servers": os.environ.get("KAFKA_ADRESSE", "localhost:9092"), "broker.address.family": "v4"}


def envoyer(messages):
    """Envoie des (topic, clé, valeur) et attend que Kafka les confirme TOUS. Sinon on s'arrête, sans commit."""
    producer = Producer(KAFKA | {"partitioner": "murmur2_random", "enable.idempotence": True})
    livres = 0

    def on_delivery(err, msg):
        nonlocal livres
        if err:
            noter("livraison_echec", f"ÉCHEC {err}", "ERROR")
        else:
            livres += 1

    for topic, cle, valeur in messages:
        producer.produce(topic, key=cle, value=valeur, callback=on_delivery)
        producer.poll(0)
    producer.flush(10)
    if livres != len(messages):
        arreter("livraison_incomplete", f"{livres} livrés sur {len(messages)} : rien n'est commité, relance la même commande.")


def trier_nouveaux(s3):
    consumer = Consumer(KAFKA | {"group.id": GROUPE, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    try:
        try:
            topics = consumer.list_topics(timeout=10).topics
        except KafkaException as erreur:
            arreter("kafka_injoignable", f"Kafka injoignable, rien n'est validé : {erreur}")
        if absents := {TOPIC, TOPIC_DLQ} - set(topics):
            arreter("topics_absents", f"Topics à créer d'abord (voir bluesky_project/README.md) : {', '.join(sorted(absents))}")
        consumer.subscribe([TOPIC])

        valides, rejets, dlq = [], [], []
        while (msg := consumer.poll(10)) is not None:    # s'arrête quand plus rien n'arrive pendant 10 s
            if msg.error():
                arreter("erreur_kafka", f"Erreur Kafka, rien n'est validé : {msg.error()}")
            message, erreurs = trier(msg.value())
            if not erreurs:
                valides.append(json.dumps(message))
                continue
            rejet = json.dumps({
                "original": message,                     # complet : sans lui, pas de rejeu possible
                "cle": msg.key().decode(errors="backslashreplace") if msg.key() else None,
                "error": " ; ".join(erreurs),
                "failed_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
                "consumer": VERSION,
                "origine": f"{msg.topic()}[{msg.partition()}]@{msg.offset()}",   # pour retrouver le message dans Kafka
            }, ensure_ascii=False)
            rejets.append(rejet)
            dlq.append((TOPIC_DLQ, msg.key(), rejet))
            # Seulement les champs en cause : le motif complet peut citer le message (données personnelles), il est dans la DLQ
            champs = ", ".join(e.split(" : ")[0] for e in erreurs)
            noter("message_rejete", f"REJETÉ {msg.topic()}[{msg.partition()}]@{msg.offset()} : {champs}", "WARNING", partition=msg.partition(), offset=msg.offset())
        lus = len(valides) + len(rejets)
        if not lus:
            noter("rien_a_trier", "Aucun nouveau message à valider.")
            return

        # Le commit vient en DERNIER : un crash avant lui donne des doublons, jamais une perte
        if rejets:
            envoyer(dlq)
            deposer(s3, BUCKET_REJETS, "rejets", rejets)
        if valides:
            deposer(s3, BUCKET_VALIDE, "messages", valides)
        consumer.commit(asynchronous=False)
        noter("tri_termine", f"{lus} lus | {len(valides)} valides | {len(rejets)} rejetés ({100 * len(rejets) / lus:.1f} %)", lus=lus, valides=len(valides), rejetes=len(rejets))
    finally:
        consumer.close()


def rejouer(s3, jour):
    """Après avoir corrigé une règle : renvoie les messages en quarantaine dans le topic d'ORIGINE.
    Ils repassent donc par la validation. Un message toujours invalide revient en quarantaine ; les doublons sont écartés par silver.py."""
    messages = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET_REJETS, Prefix=f"{PREFIXE}/date={jour}/"):
        for objet in page.get("Contents", []):
            for ligne in s3.get_object(Bucket=BUCKET_REJETS, Key=objet["Key"])["Body"].read().splitlines():
                rejet = json.loads(ligne)
                original = rejet["original"]             # une chaîne = le JSON était illisible : on renvoie le texte tel quel
                messages.append((TOPIC, rejet["cle"], original if isinstance(original, str) else json.dumps(original)))
    envoyer(messages)
    noter("rejeu", f"{len(messages)} messages du {jour} renvoyés dans {TOPIC}. Lance valider.py pour les trier à nouveau.", jour=jour, messages=len(messages))


if __name__ == "__main__":
    if len(sys.argv) == 1:
        trier_nouveaux(connecter_s3())
    elif len(sys.argv) == 3 and sys.argv[1] == "--rejouer":
        rejouer(connecter_s3(), sys.argv[2])
    else:
        sys.exit("Usage : python bluesky_project/consumers/validation/valider.py [--rejouer AAAA-MM-JJ]")
