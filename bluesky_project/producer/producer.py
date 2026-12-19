"""M1 — Producer : Bluesky Jetstream → Kafka (topic bluesky.jetstream.v1).

Ce que fait le script, en boucle :
  1. reçoit un événement poussé par Jetstream (WebSocket) ;
  2. le range dans l'enveloppe standard (event_id, event_type, event_time, source, version, payload) ;
  3. l'envoie dans Kafka avec la clé = did (le compte) ;
  4. toutes les 5 s, affiche une ligne de stats (débit, livrés, erreurs, répartition par partition).

AVANT le premier lancement, créer le topic (une seule fois) :
    docker exec lab-kafka kafka-topics --bootstrap-server localhost:9092 --create \
        --topic bluesky.jetstream.v1 --partitions 6 --replication-factor 1 \
        --config retention.ms=86400000 --config segment.ms=3600000
  - retention.ms=86400000 : on garde 24 h ;
  - segment.ms=3600000    : un nouveau fichier (segment) par heure. Kafka n'efface que des segments FERMÉS :
                            sans ça (segment de 1 Go par défaut), les vieux messages resteraient bien plus que 24 h.

Lancement (depuis ~/data-ingestion-lab, .venv activé) :
    python bluesky_project/producer/producer.py             # tourne jusqu'à Ctrl+C
    python bluesky_project/producer/producer.py --duree 30  # s'arrête tout seul après 30 s (pour tester)
"""
import asyncio
import hashlib
import json
import sys
import time
from collections import Counter
from datetime import datetime, timezone

import websockets
from confluent_kafka import Producer

JETSTREAM = "wss://jetstream2.us-east.bsky.network/subscribe"
TOPIC = "bluesky.jetstream.v1"
SOURCE = "bluesky-jetstream"
VERSION = "1.0"

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    # Même algorithme de hachage des clés que les clients Java (sinon une même clé irait dans une autre partition).
    "partitioner": "murmur2_random",
    # Protège contre les renvois faits par la bibliothèque elle-même (réponse du broker perdue) ; impose acks=all.
    # Ne protège PAS contre un redémarrage du script : c'est le rôle de event_id, côté consumer (M2).
    "enable.idempotence": True,
    # Les paquets de messages sont compressés AVANT l'envoi : le broker les stocke compressés tels quels.
    "compression.type": "zstd",
    # linger.ms et batch.size restent aux valeurs par défaut : on les règlera en M5 (performance).
})

# ─────────────────────────── compteurs pour les stats ───────────────────────────
stats = {"recus": 0, "livres": 0, "erreurs": 0, "illisibles": 0}
par_partition = Counter()


def on_delivery(err, msg):
    """Appelée plus tard, quand le broker a confirmé (ou refusé) un message. Déclenchée par producer.poll()."""
    if err:
        stats["erreurs"] += 1
        print(f"ÉCHEC  clé={msg.key().decode()}  erreur={err}")
    else:
        stats["livres"] += 1
        par_partition[msg.partition()] += 1


# ─────────────────────────── l'enveloppe ───────────────────────────
def calculer_event_id(e):
    # event_id déterministe : même événement → même id (sert à repérer les doublons)
    c = e.get("commit")
    if c:   # un objet (did + collection + rkey) dans une version (rev)
        base = f"{e['did']}|{c['collection']}|{c['rkey']}|{c['rev']}"
    else:   # identity / account : pas de commit, donc pas de collection / rkey / rev
        base = f"{e['did']}|{e.get('kind')}|{e['time_us']}"
    return hashlib.sha256(base.encode()).hexdigest()


def envelopper(e):
    c = e.get("commit")
    t = e["time_us"]   # microsecondes depuis 1970, horloge du serveur Jetstream
    return {
        # On calcule l'event_id qui sera utilisé par le consumer pour détecter les doublons (même événement reçu 2 fois).
        "event_id": calculer_event_id(e),
        "event_type": f"{c['collection']}.{c['operation']}" if c else e.get("kind"),
        # Découpé en secondes + microsecondes pour ne pas perdre de précision dans un float.
        "event_time": datetime.fromtimestamp(t // 1_000_000, tz=timezone.utc).replace(microsecond=t % 1_000_000).isoformat(),
        "source": SOURCE,
        "version": VERSION,
        "payload": e,   # le message brut complet, texte compris (décision du 30/11)
    }


def envoyer(e):
    # On enveloppe le message
    valeur = json.dumps(envelopper(e))
    while True:
        try:
            # Dépose le message dans la file locale ; rdk:broker1 l'enverra au broker
            producer.produce(TOPIC, key=e["did"], value=valeur, callback=on_delivery)
            break
        except BufferError:
            # La file locale (en RAM) du producer est pleine : Kafka n'arrive pas à suivre, ou il est arrêté.
            # poll traite les réponses du broker, ce qui libère la place dans la file ; puis on réessaie.
            producer.poll(0.5)
    producer.poll(0)   # lance les callbacks et libère la place des messages confirmés (sans attendre)


# ─────────────────────────── la boucle ───────────────────────────
async def ecouter(duree):
    debut = time.time()
    dernier_affichage, dernier_recus = debut, 0
    dernier_time_us = None   # position dans le flux Jetstream, pour reprendre après une coupure

    while duree is None or time.time() - debut < duree:
        url = JETSTREAM
        if dernier_time_us:
            # Reprise après une coupure : on redemande à partir de 2 s AVANT le dernier événement reçu,
            # pour ne pas créer de trou. Les quelques doublons renvoyés ont le même event_id → écartés en M2.
            url += f"?cursor={dernier_time_us - 2_000_000}"
        try:
            async with websockets.connect(url, user_agent_header="kafka-learning-lab/0.1") as ws:
                print(f"Connecté à Jetstream{' (reprise avec cursor)' if dernier_time_us else ''}")
                while duree is None or time.time() - debut < duree:
                    #  Ici on recupere chaque ligne de la source
                    brut = await ws.recv()
                    try:
                        # On convertit le json en dict Python
                        e = json.loads(brut)
                        e["did"], e["time_us"]   # les deux champs sans lesquels on ne peut rien faire
                    except (json.JSONDecodeError, KeyError, TypeError):
                        stats["illisibles"] += 1   # en M6, ces messages iront dans une DLQ
                        continue
                    # Lance l'enveloppage et l'envoi dans Kafka
                    envoyer(e)
                    stats["recus"] += 1
                    dernier_time_us = e["time_us"]

                    maintenant = time.time()
                    if maintenant - dernier_affichage >= 5:
                        debit = (stats["recus"] - dernier_recus) / (maintenant - dernier_affichage)
                        repartition = " ".join(f"P{p}:{par_partition[p]}" for p in sorted(par_partition))
                        print(f"{debit:4.0f} évts/s | reçus {stats['recus']} | livrés {stats['livres']} | "
                              f"erreurs {stats['erreurs']} | illisibles {stats['illisibles']} | {repartition}")
                        dernier_affichage, dernier_recus = maintenant, stats["recus"]
        except (websockets.ConnectionClosed, OSError) as err:
            print(f"Connexion perdue ({err}) : nouvel essai dans 2 s")
            await asyncio.sleep(2)


def verifier_topic():
    """Refuse de démarrer si le topic n'existe pas : sinon Kafka pourrait le créer tout seul (auto-création)
    avec les réglages par défaut (1 partition, rétention 7 jours), et ce ne serait pas notre topic."""
    topics = producer.list_topics(timeout=5).topics   # liste de TOUS les topics : ne déclenche aucune création
    if TOPIC not in topics:
        print(f"Le topic {TOPIC} n'existe pas. Crée-le d'abord (commande en haut de ce fichier).")
        sys.exit(1)


if __name__ == "__main__":
    duree = int(sys.argv[sys.argv.index("--duree") + 1]) if "--duree" in sys.argv else None
    verifier_topic()
    try:
        # La fonction principale
        asyncio.run(ecouter(duree))
    except KeyboardInterrupt:
        print("\nCtrl+C reçu")
    finally:
        # Sans flush(), les messages encore dans la file locale seraient perdus à la fermeture.
        restants = producer.flush(10)
        print(f"Arrêt. reçus {stats['recus']} | livrés {stats['livres']} | erreurs {stats['erreurs']} | "
              f"illisibles {stats['illisibles']} | non envoyés {restants}")
