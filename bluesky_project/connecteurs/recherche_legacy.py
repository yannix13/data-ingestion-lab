"""ANCIENNE VERSION, remplacée par bluesky.py + base.py, gardée pour comparer.

Connecteur de recherche, étape 4 : récupérer toutes les pages depuis la dernière fois, et les envoyer dans Kafka.

Lancer (depuis la racine du dépôt, .venv activé, bluesky-kafka démarré, topic créé, bluesky_project/.env rempli) :
    python bluesky_project/connecteurs/recherche_legacy.py kafka 2026-12-25T19:48:30Z   # 1er lancement : on donne la date (UTC)
    python bluesky_project/connecteurs/recherche_legacy.py kafka                        # ensuite : la date est lue dans le fichier d'état
Si on donne une date alors que le fichier en contient déjà une, c'est celle de la commande qui sert (pour tout reprendre).
Attention : chaque lancement fait une connexion au compte, et Bluesky en accepte 10 par 24 h.
"""
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

import requests
from confluent_kafka import Producer

API = "https://bsky.social/xrpc"
TOPIC = "bluesky.veille.v1"
FICHIER_ENV = Path(__file__).parent.parent / ".env"      # bluesky_project/.env, ignoré par Git

FICHIER_ETAT = Path(__file__).parent.parent / "data" / "etat_recherche.json"   # {"kafka": "2026-12-27T04:51:15.141Z"}
MARGE = timedelta(hours=1)                               # certains posts apparaissent dans la recherche avec du retard (31 min vues)


# ---------------------------------------------------------------- 0. L'état : jusqu'où on a déjà tout récupéré
def lire_etat():
    return json.loads(FICHIER_ETAT.read_text()) if FICHIER_ETAT.exists() else {}


def ecrire_etat(etat):
    FICHIER_ETAT.parent.mkdir(exist_ok=True)
    FICHIER_ETAT.write_text(json.dumps(etat, indent=2))


if len(sys.argv) not in (2, 3):
    sys.exit("Usage : python bluesky_project/connecteurs/recherche_legacy.py <mot> [date UTC, ex. 2026-12-25T19:48:30Z]")
mot = sys.argv[1]
etat = lire_etat()                                       # une date par mot cherché

if len(sys.argv) == 3:
    depuis = sys.argv[2]                                 # date donnée dans la commande
elif mot in etat:
    depuis = (datetime.fromisoformat(etat[mot]) - MARGE).isoformat().replace("+00:00", "Z")   # date notée, moins la marge
else:
    sys.exit(f"Aucune date notée pour « {mot} » : donne-la pour ce premier lancement (ex. 2026-12-25T19:48:30Z).")
print(f"Recherche de « {mot} » depuis {depuis}")


# ---------------------------------------------------------------- 1. Se connecter (obligatoire dès la page 2)
def se_connecter():
    """Échange l'identifiant et le mot de passe d'application contre un jeton, valable environ 2 h."""
    env = dict(ligne.strip().split("=", 1) for ligne in FICHIER_ENV.read_text().splitlines() if "=" in ligne)
    reponse = requests.post(
        f"{API}/com.atproto.server.createSession",
        json={"identifier": env["BSKY_HANDLE"], "password": env["BSKY_APP_PASSWORD"]},
        timeout=10,
    )
    reponse.raise_for_status()
    return reponse.json()["accessJwt"]


# ---------------------------------------------------------------- 2. Demander UNE page
def demander_page(jeton, cursor):
    params = {"q": mot, "sort": "latest", "limit": 100, "since": depuis}     # since : l'API coupe à cette date
    if cursor:
        params["cursor"] = cursor                        # « la suite après… » ; absent pour la page 1
    reponse = requests.get(
        f"{API}/app.bsky.feed.searchPosts",
        params=params,
        headers={"User-Agent": "kafka-learning-lab/0.1", "Authorization": f"Bearer {jeton}"},
        timeout=10,
    )
    reponse.raise_for_status()                           # code 4xx ou 5xx → exception, on s'arrête ici
    return reponse.json()


# ---------------------------------------------------------------- 3. Ranger un post dans l'enveloppe standard
def envelopper(post):
    """La même enveloppe que producer.py : 5 champs communs à toutes les sources + le contenu brut."""
    return {
        "event_id": f"{mot}|{post['uri']}",              # uri = l'adresse unique du post : même post → même event_id
        "event_type": "bluesky.post.trouve",
        "event_time": post["indexedAt"],
        "source": "bluesky-recherche",
        "version": "1.0",
        "payload": {"mot": mot, "post": post},
    }


# ---------------------------------------------------------------- 4. Kafka
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family": "v4",                       # Kafka n'est publié que sur 127.0.0.1 : inutile d'essayer l'IPv6
    "partitioner": "murmur2_random",                     # mêmes réglages que producer.py
    "enable.idempotence": True,
})
livres = 0


def on_delivery(err, msg):
    """Appelée quand le broker a confirmé (ou refusé) un message."""
    global livres
    if err:
        print("ÉCHEC", err)
    else:
        livres += 1


# ---------------------------------------------------------------- 5. La boucle : 1 tour = 1 page = 1 requête HTTP
jeton = se_connecter()
cursor = None
page = 0
recus = 0
plus_recent = None                                       # la date à noter à la fin

while True:
    reponse = demander_page(jeton, cursor)
    posts = reponse["posts"]
    page += 1
    recus += len(posts)

    for post in posts:
        producer.produce(TOPIC, key=post["author"]["did"], value=json.dumps(envelopper(post)), callback=on_delivery)
        plus_recent = max(plus_recent or post["indexedAt"], post["indexedAt"])
    producer.poll(0)                                     # traite les confirmations déjà arrivées, sans attendre

    cursor = reponse.get("cursor")                       # None si l'API n'en donne pas
    dates = f"{posts[0]['indexedAt']} → {posts[-1]['indexedAt']}" if posts else "vide"
    print(f"page {page} : {len(posts)} posts | {dates} | cursor : {cursor}")
    if cursor is None:                                   # pas de cursor = pas de suite (une page incomplète ne suffit pas)
        break

producer.flush(10)                                       # attend les dernières confirmations, 10 s au maximum
print(f"\n{page} pages | {recus} posts reçus | {livres} livrés")
if livres != recus:
    sys.exit("Des posts n'ont pas été livrés : relance la même commande.")      # code de sortie 1 = échec

# ---------------------------------------------------------------- 6. Noter la date, EN DERNIER : tout est dans Kafka
if plus_recent:                                          # aucun post reçu → on garde l'ancienne date
    etat[mot] = plus_recent
    ecrire_etat(etat)
    print(f"Date notée : {plus_recent}")
