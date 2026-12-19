"""Producer minimal : envoie 3 relevés Vélib' dans le topic `velib`, chacun dans une enveloppe d'événement.

Usage :
    python kafka/producer.py               # avec flush() à la fin
    python kafka/producer.py --sans-flush  # labo : sans flush()
    python kafka/producer.py --crash       # labo : le processus meurt juste après les produce()
"""
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

from confluent_kafka import Producer

p = Producer({
    "bootstrap.servers": "localhost:9092",  # le client se connecte au broker par l'adresse de bootstrap
    # Par défaut, confluent-kafka (librdkafka) hache les clés en CRC32, alors que les clients Java
    # (kafka-console-producer, Kafka Connect…) utilisent murmur2 : la même clé irait dans une autre partition.
    "partitioner": "murmur2_random",
    # Producer idempotent : si une réponse du broker se perd et que le producer renvoie le message,
    # le broker reconnaît producerId + sequence et ne l'écrit pas deux fois. Impose acks=all.
    # Ne couvre PAS un redémarrage du script (nouveau producerId) : c'est le rôle de event_id.
    "enable.idempotence": True,
})

# Les 3 relevés à envoyer : la station 42 passe de 5 à 4 vélos, la station 7 a 0 vélo.
# last_reported = heure du relevé par la borne (timestamp Unix), comme dans la vraie API Vélib'.
releves = [
    {"station_id": "station_42", "velos_dispo": 5, "last_reported": 1795421700},  # 23/11 08:15:00 UTC
    {"station_id": "station_7",  "velos_dispo": 0, "last_reported": 1795421730},  # 23/11 08:15:30 UTC
    {"station_id": "station_42", "velos_dispo": 4, "last_reported": 1795422000},  # 23/11 08:20:00 UTC
]

SOURCE = "api-velib"


def envelopper(r):
    """Range le relevé (payload) dans l'enveloppe d'événement du cours."""
    return {
        # calculé depuis la source : même relevé → même id, même après un crash et une relance
        "event_id": hashlib.sha256(f"{SOURCE}|{r['station_id']}|{r['last_reported']}".encode()).hexdigest(),
        "event_type": "releve_station",  # en dur : ce producer ne produit qu'un genre de fait
        # recopié depuis la source : l'heure de la borne, jamais datetime.now()
        "event_time": datetime.fromtimestamp(r["last_reported"], tz=timezone.utc).isoformat(),
        "source": SOURCE,                # en dur : qui a produit le fait
        "version": "1.0",                # en dur : la forme du payload (dit au consumer comment le lire)
        "payload": r,                    # recopié : la donnée métier
    }


def on_delivery(err, msg):
    """Appelée PLUS TARD, quand le broker a répondu (ou quand l'envoi a échoué)."""
    if err:
        print(f"ÉCHEC   clé={msg.key().decode()}  erreur={err}")
    else:
        print(f"LIVRÉ   clé={msg.key().decode()}  partition={msg.partition()}  offset={msg.offset()}")


for r in releves:
    p.produce(
        "velib",                  # le topic
        key=r["station_id"],      # clé = station → même station, même partition
        value=json.dumps(envelopper(r)),  # Kafka ne stocke que des octets : l'enveloppe devient du texte JSON
        callback=on_delivery,
    )
    print(f"EN FILE clé={r['station_id']}  (produce() a rendu la main, rien n'est encore envoyé)")

if "--crash" in sys.argv:
    print("CRASH simulé : le processus meurt sans rien fermer (comme un kill -9)")
    os._exit(1)  # arrête le processus immédiatement : pas de flush, pas de fermeture propre
elif "--sans-flush" in sys.argv:
    print("Fin du script SANS flush()")
else:
    p.flush()  # bloque jusqu'à ce que les 3 messages soient envoyés ET confirmés
    print("Fin du script après flush()")
