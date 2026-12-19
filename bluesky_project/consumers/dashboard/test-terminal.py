"""Étape A1 — le consumer « dashboard », version TERMINAL (pour tester / regarder le flux vite fait).

La version web, c'est api.py dans ce même dossier (A2) : la même boucle, mais qui pousse au navigateur.
⚠ Même groupe Kafka « dashboard » : ne jamais lancer test-terminal.py et api.py en même temps
  (Kafka partagerait les partitions entre les deux, chacun ne verrait qu'une partie des messages).

Lit le topic bluesky.jetstream.v1 et affiche une ligne par événement : partition, offset, type.
Lecture seule : il ne stocke rien et n'enregistre jamais sa position (pas de commit).

Lancer (depuis ~/data-ingestion-lab, .venv activé) :
    python bluesky_project/consumers/dashboard/test-terminal.py                  # le direct : seulement les nouveaux messages
    python bluesky_project/consumers/dashboard/test-terminal.py --depuis-debut   # relit tout ce que le topic garde encore (24 h)

En mode direct, il faut que le producer tourne en même temps (dans un autre terminal), sinon rien n'arrive.
Ctrl+C pour arrêter.
"""
import json
import sys

from confluent_kafka import Consumer

TOPIC = "bluesky.jetstream.v1"

depuis_debut = "--depuis-debut" in sys.argv

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    # Le nom du groupe : Kafka répartit les partitions entre les consumers d'un même groupe,
    # et garde un offset par groupe. Les autres groupes (g_stockage en M2…) ne sont pas touchés.
    "group.id": "dashboard",
    # Où commencer quand le groupe n'a AUCUN offset enregistré pour une partition.
    # Comme on ne commit jamais, c'est le cas à chaque démarrage :
    #   "latest"   → à la fin du topic : seulement les messages qui arrivent après le démarrage
    #   "earliest" → au plus vieux message encore présent (le low watermark)
    "auto.offset.reset": "earliest" if depuis_debut else "latest",
    # Pas de commit : un affichage en direct n'a pas besoin de reprendre là où il s'était arrêté.
    "enable.auto.commit": False,
})

# S'abonner au topic. Le groupe se met en place pendant les premiers poll() :
# le broker attribue des partitions à ce consumer (ici les 6, il est seul dans le groupe).
consumer.subscribe([TOPIC])

print(f"Abonné à {TOPIC} (groupe dashboard, départ : {'début' if depuis_debut else 'direct'}). Ctrl+C pour arrêter.")

lus = 0
try:
    while True:
        # Attend un message au plus 1 s. Renvoie None si rien n'est arrivé : on reboucle.
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            # Erreur remontée par Kafka pour ce poll (ex. topic inaccessible) : on l'affiche et on continue.
            print(f"ERREUR  {msg.error()}")
            continue

        # La value est le texte JSON de l'enveloppe écrite par producer.py → on la retransforme en dict.
        enveloppe = json.loads(msg.value())
        lus += 1
        print(f"P{msg.partition()}  offset {msg.offset():>6}  {enveloppe['event_type']}")
except KeyboardInterrupt:
    print("\nCtrl+C reçu")
finally:
    # close() prévient le broker que ce consumer quitte le groupe : ses partitions sont libérées tout de suite
    # (sans ça, le broker attendrait la fin de session.timeout.ms, 45 s par défaut, avant de le considérer parti).
    consumer.close()
    print(f"Arrêt. {lus} événements lus.")
