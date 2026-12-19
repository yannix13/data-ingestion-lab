"""Consumer : lit le topic `velib` et range chaque relevé en base (SQLite) avec un UPSERT sur event_id.

Garantie visée : at-least-once (on traite, PUIS on commite) + consumer idempotent (UPSERT)
= chaque relevé n'apparaît qu'une seule fois en base, même après un crash.

Usage :
    python kafka/consumer.py                          # tourne en continu, Ctrl+C pour arrêter proprement
    python kafka/consumer.py --crash-avant-commit 7   # labo : meurt juste après avoir traité l'offset 7, AVANT son commit
"""
import json
import os
import sqlite3
import sys

from confluent_kafka import Consumer

# --- Option de labo : à quel offset simuler le crash
crash_offset = None
if "--crash-avant-commit" in sys.argv:
    crash_offset = int(sys.argv[sys.argv.index("--crash-avant-commit") + 1])

# --- La base : un simple fichier SQLite à côté du script
db = sqlite3.connect(os.path.join(os.path.dirname(os.path.abspath(__file__)), "releves.db"))
db.execute("""
    CREATE TABLE IF NOT EXISTS releves (
        event_id    TEXT PRIMARY KEY,   -- contrainte d'unicité : c'est elle qui déclenche ON CONFLICT
        station_id  TEXT,
        velos_dispo INTEGER,
        event_time  TEXT
    )
""")

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "stockage",           # nom sous lequel la position est enregistrée dans __consumer_offsets
    "auto.offset.reset": "earliest",  # sans position enregistrée : commencer au plus ancien message
    "enable.auto.commit": False,      # la bibliothèque ne commite jamais seule : c'est nous, après traitement
})
c.subscribe(["velib"])


def traiter(msg):
    """Range le relevé en base. Rejouer le même message ne change rien (UPSERT)."""
    event = json.loads(msg.value())

    version = event.get("version", "0")  # pas de champ version → ancien format, sans enveloppe
    if version == "0":
        print(f"IGNORÉ   offset={msg.offset()}  ancien format sans enveloppe : {event}")
        return

    p = event["payload"]
    cur = db.execute(
        "INSERT INTO releves (event_id, station_id, velos_dispo, event_time) VALUES (?, ?, ?, ?) "
        "ON CONFLICT (event_id) DO NOTHING",
        (event["event_id"], p["station_id"], p["velos_dispo"], event["event_time"]),
    )
    db.commit()  # commit SQLite (écrire dans le fichier) : rien à voir avec le commit Kafka plus bas

    if cur.rowcount == 1:
        print(f"INSÉRÉ   offset={msg.offset()}  {p['station_id']} {event['event_time']}  id={event['event_id'][:8]}…")
    else:
        print(f"DOUBLON  offset={msg.offset()}  id={event['event_id'][:8]}… déjà en base → rien écrit")


try:
    while True:
        msg = c.poll(1.0)  # demander le prochain message, attendre 1 s maximum
        if msg is None:
            continue       # rien de nouveau : on redemande
        if msg.error():
            print(f"ERREUR   {msg.error()}")
            continue

        traiter(msg)  # ① traiter

        if msg.offset() == crash_offset:
            print(f"CRASH    après le traitement de l'offset {msg.offset()}, AVANT son commit (comme un kill -9)")
            os._exit(1)  # arrêt immédiat : pas de commit, pas de fermeture propre

        c.commit(message=msg, asynchronous=False)  # ② commiter : enregistre offset + 1, attend la confirmation
        print(f"COMMIT   position enregistrée : {msg.offset() + 1}")
except KeyboardInterrupt:
    print("Arrêt demandé (Ctrl+C)")
finally:
    c.close()   # quitte le groupe proprement
    db.close()
