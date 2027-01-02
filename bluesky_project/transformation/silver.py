"""Couche silver : lit tous les fichiers bruts de MinIO (bucket raw) et écrit UN fichier Parquet propre (bucket silver).

Ce qui change par rapport à raw :
    - une seule ligne par post ou par mention (sa dernière version) : les doublons des marges disparaissent
    - des colonnes simples au lieu du JSON imbriqué
    - les mentions supprimées sont marquées supprime = true

Idempotent : on recalcule tout et on remplace le fichier. Lancé une ou dix fois, le résultat est le même.
(Possible tant que raw est petit. Avec beaucoup de données, on ne recalculerait que les jours qui ont changé.)

Lancer (depuis la racine du dépôt, .venv activé, bluesky-minio démarré). Airflow le lance aussi, après valider.py :
    python bluesky_project/transformation/silver.py
"""
import io
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.append(str(Path(__file__).parent.parent))        # pour trouver journal.py, dans bluesky_project/
from journal import noter

FICHIER_ENV = Path(__file__).parent.parent / ".env"
PREFIXE_RAW = "bluesky/veille/"
CLE_SILVER = "veille/messages.parquet"

# Les colonnes et leurs types : Parquet les enregistre dans le fichier, contrairement au CSV
SCHEMA = pa.schema([
    ("id", pa.string()), ("source", pa.string()), ("mot", pa.string()), ("date", pa.timestamp("us", tz="UTC")),
    ("auteur", pa.string()), ("texte", pa.string()), ("langue", pa.string()), ("likes", pa.int64()),
    ("lien", pa.string()), ("supprime", pa.bool_()),
])


def connecter_s3():
    env = dict(ligne.strip().split("=", 1) for ligne in FICHIER_ENV.read_text().splitlines() if "=" in ligne)
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_URL", "http://127.0.0.1:9002"),
        aws_access_key_id="veille",
        aws_secret_access_key=env["MINIO_PASSWORD"],
        region_name="us-east-1",
    )


def lire_raw(s3):
    """Donne tous les messages bruts, du fichier le plus ancien au plus récent (la date est dans le nom)."""
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="raw", Prefix=PREFIXE_RAW):
        for objet in page.get("Contents", []):           # S3 les donne triés par nom
            contenu = s3.get_object(Bucket="raw", Key=objet["Key"])["Body"].read()
            yield from (json.loads(ligne) for ligne in contenu.splitlines())


def aplatir(event):
    """Un message imbriqué → une ligne avec des colonnes simples."""
    payload = event["payload"]
    ligne = {"source": event["source"], "mot": payload["mot"], "date": datetime.fromisoformat(event["event_time"]),
             "supprime": event["event_type"] == "mention.supprimee"}
    if event["source"] == "postgres-mentions":
        return ligne | {"id": f"mentions|{payload['id']}", "texte": payload["texte"],
                        "auteur": None, "langue": None, "likes": None, "lien": None}
    post = payload["post"]
    record = post["record"]
    return ligne | {
        "id": f"{payload['mot']}|{post['uri']}",
        "texte": record.get("text", ""),
        "auteur": post["author"]["handle"],
        "langue": (record.get("langs") or [None])[0],
        "likes": post.get("likeCount", 0),
        "lien": f"https://bsky.app/profile/{post['author']['did']}/post/{post['uri'].rsplit('/', 1)[-1]}",
    }


def nettoyer(events):
    """Garde une ligne par id : la version la plus récente."""
    lignes = {}
    for event in events:
        ligne = aplatir(event)
        connue = lignes.get(ligne["id"])
        if connue is None or ligne["date"] >= connue["date"]:   # même date = relu plus tard : ses likes sont plus à jour
            lignes[ligne["id"]] = ligne
    return sorted(lignes.values(), key=lambda ligne: (ligne["date"], ligne["id"]))


if __name__ == "__main__":
    s3 = connecter_s3()
    bruts = list(lire_raw(s3))
    lignes = nettoyer(bruts)
    tampon = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(lignes, schema=SCHEMA), tampon)
    try:
        s3.create_bucket(Bucket="silver")
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    s3.put_object(Bucket="silver", Key=CLE_SILVER, Body=tampon.getvalue())   # même clé : remplace le fichier précédent
    noter("silver_remplace", f"{len(bruts)} messages bruts → {len(lignes)} lignes, dont {sum(l['supprime'] for l in lignes)} supprimée(s) → silver/{CLE_SILVER}", bruts=len(bruts), lignes=len(lignes))
