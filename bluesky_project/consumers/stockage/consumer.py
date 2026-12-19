"""Étape M2 — le consumer de stockage : lit le topic et écrit chaque événement dans SQLite, sans perte et sans doublon.

Groupe Kafka « g_stockage » (indépendant du groupe « dashboard » : les deux reçoivent TOUS les messages).
Garantie visée : at-least-once côté Kafka (écrire, PUIS commit) + INSERT OR IGNORE sur event_id
               = chaque événement exactement une fois en base.

Lancer (depuis ~/data-ingestion-lab, .venv activé, bluesky-kafka démarré) :
    python bluesky_project/consumers/stockage/consumer.py                    # normal
    python bluesky_project/consumers/stockage/consumer.py --crash-apres 100  # labo doublon : meurt entre l'écriture et le commit du 101e
    python bluesky_project/consumers/stockage/consumer.py --commit-avant --crash-apres 100
                                                                             # labo perte : commit AVANT l'écriture, meurt entre les deux
Base : bluesky_project/data/bluesky.db (ignorée par Git). Regarder dedans :
    sqlite3 bluesky_project/data/bluesky.db "SELECT COUNT(*) FROM evenements"      # après : sudo apt install sqlite3
    python -c "import sqlite3; print(sqlite3.connect('bluesky_project/data/bluesky.db').execute('SELECT COUNT(*) FROM evenements').fetchone())"
Ctrl+C pour arrêter.
"""
import json
import os
import sqlite3
import sys
import time

from confluent_kafka import Consumer

TOPIC = "bluesky.jetstream.v1"
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "data", "bluesky.db")   # bluesky_project/data/

# ---------------------------------------------------------------- options des labos
commit_avant = "--commit-avant" in sys.argv          # le MAUVAIS ordre, pour voir un message perdu
crash_apres = None                                   # nombre de messages traités normalement avant de « mourir »
if "--crash-apres" in sys.argv:
    crash_apres = int(sys.argv[sys.argv.index("--crash-apres") + 1])

# ---------------------------------------------------------------- la base SQLite
base = sqlite3.connect(BASE)
base.execute("""
    CREATE TABLE IF NOT EXISTS evenements (
        event_id   TEXT PRIMARY KEY,     -- calculé par le producer à partir du contenu : même message = même event_id
        partition  INTEGER,              -- d'où vient le message dans Kafka : sert à vérifier les labos
        "offset"   INTEGER,              -- entre guillemets : OFFSET est un mot réservé en SQL (LIMIT … OFFSET …)
        event_type TEXT,
        event_time TEXT,
        did        TEXT,                 -- le compte (= la clé Kafka du message)
        enveloppe  TEXT                  -- le JSON complet, texte des posts compris (décision du 30/11 : on garde tout)
    )
""")
base.commit()

# ---------------------------------------------------------------- le consumer Kafka
consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "g_stockage",            # le groupe naît au premier lancement de ce script (rien à déclarer avant)
    "auto.offset.reset": "earliest",     # 1er lancement (aucun commit) : tout ce que le topic garde encore (low watermark)
                                         # ensuite : ignoré, on reprend au dernier offset commité
    "enable.auto.commit": False,         # pas de commit automatique en arrière-plan : c'est NOUS qui commitons, au bon moment
})
consumer.subscribe([TOPIC])
print(f"Abonné à {TOPIC} (groupe g_stockage) → {os.path.normpath(BASE)}")
print(f"Ordre : {'COMMIT PUIS ÉCRITURE (at-most-once, labo)' if commit_avant else 'écriture puis commit (at-least-once)'}"
      + (f" · crash prévu après {crash_apres} messages" if crash_apres is not None else ""))


def ecrire(msg, enveloppe):
    """INSERT OR IGNORE : si l'event_id est déjà en base (doublon), la ligne est ignorée sans erreur.
    Renvoie True si la ligne a été insérée, False si c'était un doublon."""
    curseur = base.execute(
        "INSERT OR IGNORE INTO evenements VALUES (?, ?, ?, ?, ?, ?, ?)",
        (enveloppe["event_id"], msg.partition(), msg.offset(), enveloppe["event_type"],
         enveloppe["event_time"], msg.key().decode(), msg.value().decode()),
    )
    base.commit()                        # commit SQLite : la ligne est vraiment sur le disque (≠ commit Kafka !)
    return curseur.rowcount == 1         # 1 = insérée, 0 = ignorée (event_id déjà présent)


def mourir(msg, quand):
    """Simule un kill -9 : os._exit arrête le processus tout de suite, sans finally, sans close(), sans rien."""
    print(f"\n💥 CRASH {quand} — P{msg.partition()} offset {msg.offset()} event_id {json.loads(msg.value())['event_id'][:16]}…")
    os._exit(1)


lus = inseres = ignores = 0
derniers = {}                            # partition → dernier offset traité
dernier_affichage = time.time()
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("ERREUR", msg.error())
            continue
        enveloppe = json.loads(msg.value())
        doit_crasher = crash_apres is not None and lus == crash_apres

        if commit_avant:
            # ---- MAUVAIS ORDRE (labo) : on dit à Kafka « traité » avant de l'avoir écrit
            consumer.commit(message=msg, asynchronous=False)
            if doit_crasher:
                mourir(msg, "après le commit, AVANT l'écriture → ce message ne sera jamais en base")
            nouveau = ecrire(msg, enveloppe)
        else:
            # ---- BON ORDRE : d'abord en base, ensuite on dit à Kafka « traité »
            nouveau = ecrire(msg, enveloppe)
            if doit_crasher:
                mourir(msg, "après l'écriture, AVANT le commit → ce message sera relu au redémarrage")
            # commit(message=msg) enregistre « prochain offset à lire = msg.offset() + 1 » pour SA partition.
            # asynchronous=False : on attend la réponse du broker (lent, mais on sait que c'est fait avant de continuer).
            consumer.commit(message=msg, asynchronous=False)

        lus += 1
        inseres += nouveau
        ignores += not nouveau
        derniers[msg.partition()] = msg.offset()

        if time.time() - dernier_affichage >= 5:
            parts = " ".join(f"P{p}:{o}" for p, o in sorted(derniers.items()))
            print(f"lus {lus} | insérés {inseres} | ignorés (doublons) {ignores} | derniers offsets {parts}")
            dernier_affichage = time.time()
except KeyboardInterrupt:
    print("\nCtrl+C reçu")
finally:
    consumer.close()                     # quitte le groupe tout de suite (les commits sont déjà faits, un par message)
    base.close()
    print(f"Arrêt. lus {lus} | insérés {inseres} | ignorés {ignores}")
