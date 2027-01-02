"""Connecteur de recherche Bluesky, étape 5 : seulement ce qui est propre à Bluesky. Le reste est dans base.py.

Lancer (depuis la racine du dépôt, .venv activé, bluesky-kafka démarré, topic créé, bluesky_project/.env rempli) :
    python bluesky_project/connecteurs/bluesky.py kafka 2026-12-27T14:14:29Z   # 1er lancement : on donne la date (UTC)
    python bluesky_project/connecteurs/bluesky.py kafka                        # ensuite : la date est lue dans le fichier d'état
Attention : chaque lancement fait une connexion au compte, et Bluesky en accepte 10 par 24 h.
"""
import os
import sys
from datetime import timedelta
from pathlib import Path

import requests
from confluent_kafka import Producer

from base import BaseConnector
from reseau import get_avec_reprise

API = "https://bsky.social/xrpc"
TOPIC = "bluesky.veille.v1"
FICHIER_ENV = Path(__file__).parent.parent / ".env"


class BlueskyConnector(BaseConnector):                   # hérite de run(), lire_date(), noter_date()
    marge = timedelta(hours=1)                           # posts vus dans la recherche jusqu'à 31 min après leur publication

    def __init__(self, mot):
        self.mot = mot
        self.nom = f"bluesky-recherche:{mot}"            # une date par mot cherché

    # ------------------------------------------------ les deux méthodes imposées par BaseConnector
    def extract(self, depuis):
        """Se connecte, puis demande les pages une par une, jusqu'à ce qu'il n'y ait plus de cursor."""
        jeton = self.se_connecter()
        cursor = None
        while True:
            reponse = self.demander_page(jeton, depuis, cursor)
            yield from reponse["posts"]                  # donne les posts un par un à run()
            cursor = reponse.get("cursor")
            if cursor is None:
                break

    def to_event(self, post):
        return {
            "event_id": f"{self.mot}|{post['uri']}",     # même post → même event_id
            "event_type": "bluesky.post.trouve",
            "event_time": post["indexedAt"],
            "source": "bluesky-recherche",
            "version": "1.0",
            "payload": {"mot": self.mot, "post": post},
        }

    def cle(self, event):
        return event["payload"]["post"]["author"]["did"]   # même auteur → même partition

    # ------------------------------------------------ les détails de l'API Bluesky, utilisés par extract()
    def se_connecter(self):
        """Échange l'identifiant et le mot de passe d'application contre un jeton, valable environ 2 h."""
        env = dict(ligne.strip().split("=", 1) for ligne in FICHIER_ENV.read_text().splitlines() if "=" in ligne)
        reponse = requests.post(
            f"{API}/com.atproto.server.createSession",
            json={"identifier": env["BSKY_HANDLE"], "password": env["BSKY_APP_PASSWORD"]},
            timeout=10,
        )
        reponse.raise_for_status()
        return reponse.json()["accessJwt"]

    def demander_page(self, jeton, depuis, cursor):
        params = {"q": self.mot, "sort": "latest", "limit": 100, "since": depuis}
        if cursor:
            params["cursor"] = cursor
        reponse = get_avec_reprise(                      # réessaie sur 429, 5xx et coupure réseau
            f"{API}/app.bsky.feed.searchPosts",
            params=params,
            headers={"User-Agent": "kafka-learning-lab/0.1", "Authorization": f"Bearer {jeton}"},
        )
        return reponse.json()


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        sys.exit("Usage : python bluesky_project/connecteurs/bluesky.py <mot> [date UTC, ex. 2026-12-27T14:14:29Z]")
    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_ADRESSE", "localhost:9092"),   # réglée par Docker quand c'est Airflow qui lance
        "broker.address.family": "v4",
        "partitioner": "murmur2_random",
        "enable.idempotence": True,
    })
    connecteur = BlueskyConnector(mot=sys.argv[1])
    connecteur.run(producer, TOPIC, depuis=sys.argv[2] if len(sys.argv) == 3 else None)
