"""Connecteur PostgreSQL : lit la table mentions et l'envoie dans le même topic que bluesky.py.

Lancer (depuis la racine du dépôt, .venv activé, bluesky-kafka et bluesky-postgres démarrés) :
    python bluesky_project/connecteurs/postgres.py 2026-01-01T00:00:00Z   # 1er lancement : on donne la date (UTC)
    python bluesky_project/connecteurs/postgres.py                        # ensuite : les lignes nouvelles ou modifiées (+ 5 min relues)
"""
import os
import sys
from datetime import timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from sqlalchemy import create_engine, text

from base import BaseConnector

TOPIC = "bluesky.veille.v1"
FICHIER_ENV = Path(__file__).parent.parent / ".env"


class PostgresConnector(BaseConnector):                  # hérite de run(), lire_date(), noter_date()
    nom = "postgres:mentions"                            # une seule date pour toute la table
    marge = timedelta(minutes=5)                         # transactions lentes : validées après notre passage, avec une date antérieure

    def __init__(self, url):
        self.engine = create_engine(url)

    def extract(self, depuis):
        """Donne les lignes modifiées après cette date, de la plus ancienne à la plus récente."""
        requete = text("""
            SELECT id, mot, texte, updated_at, deleted_at
            FROM mentions
            WHERE updated_at > CAST(:depuis AS timestamptz)
            ORDER BY updated_at, id
        """)
        with self.engine.connect() as connexion:
            # yield_per : les lignes arrivent par lots de 1000, la table n'est jamais chargée entière en mémoire
            resultat = connexion.execution_options(yield_per=1000).execute(requete, {"depuis": depuis})
            yield from resultat.mappings()               # chaque ligne se lit comme un dict : ligne["mot"]

    def to_event(self, ligne):
        # toujours 6 décimales : run() compare les dates comme du texte, elles doivent avoir la même longueur
        date = ligne["updated_at"].astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        return {
            "event_id": f"mentions|{ligne['id']}|{date}",   # même ligne, même version → même event_id
            "event_type": "mention.supprimee" if ligne["deleted_at"] else "mention.enregistree",   # soft delete
            "event_time": date,
            "source": "postgres-mentions",
            "version": "1.0",
            "payload": {"id": ligne["id"], "mot": ligne["mot"], "texte": ligne["texte"]},
        }

    def cle(self, event):
        return str(event["payload"]["id"])               # même ligne → même partition : ses versions restent dans l'ordre


def lire_url():
    env = dict(ligne.strip().split("=", 1) for ligne in FICHIER_ENV.read_text().splitlines() if "=" in ligne)
    adresse = os.environ.get("POSTGRES_ADRESSE", "127.0.0.1:5432")
    return f"postgresql+psycopg2://veille:{env['POSTGRES_PASSWORD']}@{adresse}/veille"


if __name__ == "__main__":
    if len(sys.argv) not in (1, 2):
        sys.exit("Usage : python bluesky_project/connecteurs/postgres.py [date UTC, ex. 2026-01-01T00:00:00Z]")
    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_ADRESSE", "localhost:9092"),   # réglée par Docker quand c'est Airflow qui lance
        "broker.address.family": "v4",
        "partitioner": "murmur2_random",
        "enable.idempotence": True,
    })
    PostgresConnector(lire_url()).run(producer, TOPIC, depuis=sys.argv[1] if len(sys.argv) == 2 else None)
