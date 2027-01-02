"""Consumer d'archivage : copie les nouveaux messages de bluesky.veille.v1 dans un fichier JSON Lines, sur MinIO.

Kafka efface ces messages au bout de 7 jours ; les fichiers, eux, restent.
C'est un batch : il lit tout ce qui est arrivé depuis le dernier lancement, dépose UN fichier, puis s'arrête.

Lancer (depuis la racine du dépôt, .venv activé, bluesky-kafka et bluesky-minio démarrés) :
    python bluesky_project/consumers/archive/archiver.py                       # archiver les nouveaux messages
    python bluesky_project/consumers/archive/archiver.py --relire 2026-12-31   # relire les fichiers d'un jour
Page web : http://127.0.0.1:9001 (utilisateur veille, mot de passe MINIO_PASSWORD dans bluesky_project/.env)
"""
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import boto3
from confluent_kafka import Consumer, KafkaException

TOPIC = "bluesky.veille.v1"
GROUPE = "g_archive"
BUCKET = "raw"                                           # raw = données brutes, copiées sans transformation
PREFIXE = "bluesky/veille"
FICHIER_ENV = Path(__file__).parent.parent.parent / ".env"


def connecter_s3():
    env = dict(ligne.strip().split("=", 1) for ligne in FICHIER_ENV.read_text().splitlines() if "=" in ligne)
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_URL", "http://127.0.0.1:9002"),   # la ligne à changer pour parler à Amazon S3 (avec les identifiants)
        aws_access_key_id="veille",
        aws_secret_access_key=env["MINIO_PASSWORD"],
        region_name="us-east-1",                         # demandé par boto3, sans effet sur MinIO
    )


def lire_nouveaux(consumer):
    """Lit jusqu'à ce que plus rien n'arrive pendant 10 s. Tout tient en mémoire : quelques centaines de messages."""
    lignes = []
    while (msg := consumer.poll(10)) is not None:
        if msg.error():
            sys.exit(f"Erreur Kafka, rien n'est archivé : {msg.error()}")
        lignes.append(msg.value())                       # les octets reçus, tels quels : un message = une ligne JSON
    return lignes


def archiver(s3):
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_ADRESSE", "localhost:9092"),
        "broker.address.family": "v4",
        "group.id": GROUPE,
        "auto.offset.reset": "earliest",                 # 1er lancement : tout ce que le topic garde encore
        "enable.auto.commit": False,
    })
    try:
        try:
            consumer.list_topics(TOPIC, timeout=10)      # Kafka répond ? Sinon poll() ne donnerait rien, comme s'il n'y avait rien à lire
        except KafkaException as erreur:
            sys.exit(f"Kafka injoignable, rien n'est archivé : {erreur}")
        consumer.subscribe([TOPIC])
        lignes = lire_nouveaux(consumer)
        if not lignes:
            print("Aucun nouveau message : pas de fichier créé.")
            return

        try:
            s3.create_bucket(Bucket=BUCKET)
        except s3.exceptions.BucketAlreadyOwnedByYou:
            pass

        # date= : le jour de l'ARCHIVAGE (UTC), pas la date du post. L'heure évite d'écraser le fichier précédent.
        cle = f"{PREFIXE}/{datetime.now(timezone.utc):date=%Y-%m-%d/messages-%Hh%Mm%S}.jsonl"
        s3.put_object(Bucket=BUCKET, Key=cle, Body=b"\n".join(lignes) + b"\n")

        # Le commit vient APRÈS le dépôt : un crash entre les deux donne des doublons (même event_id), jamais une perte.
        consumer.commit(asynchronous=False)
        print(f"{len(lignes)} messages → {BUCKET}/{cle}")
    finally:
        consumer.close()


def relire(s3, jour):
    """Ouvre seulement les fichiers de ce jour."""
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"{PREFIXE}/date={jour}/")
    events = []
    for page in pages:                                   # S3 donne 1000 fichiers par page au maximum
        for objet in page.get("Contents", []):
            contenu = s3.get_object(Bucket=BUCKET, Key=objet["Key"])["Body"].read()
            nouveaux = [json.loads(ligne) for ligne in contenu.splitlines()]
            print(f"{objet['Key']} : {len(nouveaux)} messages")
            events += nouveaux
    print(f"Total : {len(events)} messages, {len({e['event_id'] for e in events})} event_id différents")
    print(f"Par source : {dict(Counter(e['source'] for e in events))}")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        archiver(connecter_s3())
    elif len(sys.argv) == 3 and sys.argv[1] == "--relire":
        relire(connecter_s3(), sys.argv[2])
    else:
        sys.exit("Usage : python bluesky_project/consumers/archive/archiver.py [--relire AAAA-MM-JJ]")
