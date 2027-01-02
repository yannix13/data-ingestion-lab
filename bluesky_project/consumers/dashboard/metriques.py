"""Les 4 métriques de santé du pipeline de veille (séance 6), calculées à partir des fichiers de MinIO.

On ne regarde PAS si les scripts ont tourné : on regarde ce qui est réellement arrivé dans le stockage.
live.py appelle mesurer() pour l'onglet Monitoring. Les calculs sont dans calculer(), sans MinIO : facile à tester.
"""
import json
from datetime import datetime, timedelta, timezone
from statistics import median

# (à surveiller, alerte). Le cours donne des seuils pour un flux continu (fraîcheur < 15 min) ; ici on passe toutes les 12 h.
SEUILS = {
    "fraicheur_h": (13, 25),                             # 13 h = un passage manqué ; 25 h = deux
    "latence_h": (9, 15),                                # médiane : ~6 h en temps normal, ~12 h après un passage manqué, ~18 h après deux
    "rejet_pct": (1, 5),                                 # ceux du cours
}
fichiers_lus: dict = {}                                  # un fichier déposé ne change jamais : on ne le lit qu'une fois


def etat(valeur, seuils):
    if valeur is None:
        return "inconnu"
    return "alerte" if valeur > seuils[1] else "attention" if valeur > seuils[0] else "ok"


def heures(duree: timedelta) -> float:
    return duree.total_seconds() / 3600


def calculer(depots: list, maintenant: datetime) -> dict:
    """depots : [{"a": heure du dépôt, "valides": [(event_id, event_time)], "rejets": nombre}], un par fichier."""
    # 1. Un passage de valider.py dépose jusqu'à 2 fichiers, à quelques secondes d'écart : on les regroupe
    passages = []
    for depot in sorted(depots, key=lambda d: d["a"]):
        if not passages or depot["a"] - passages[-1]["a"] > timedelta(seconds=10):
            passages.append({"a": depot["a"], "valides": [], "rejets": 0})
        passages[-1]["valides"] += depot["valides"]
        passages[-1]["rejets"] += depot["rejets"]

    # 2. Dans chaque passage : les messages jamais vus avant (les autres sont relus, à cause des marges des connecteurs)
    vus, plus_recent = set(), None
    for p in passages:
        nouveaux = {i: date for i, date in p["valides"] if i not in vus}
        vus |= set(nouveaux)
        p["nouveaux"], p["relus"] = len(nouveaux), len(p["valides"]) - len(nouveaux)
        # Latence : du moment où le message est créé au moment où il est rangé. Médiane : un vieux message ne la fausse pas
        p["latence_h"] = median(heures(p["a"] - date) for date in nouveaux.values()) if nouveaux else None
        plus_recent = max([d for d in (plus_recent, *nouveaux.values()) if d], default=None)

    # 3. Les métriques
    jour = [p for p in passages if maintenant - p["a"] <= timedelta(hours=24)]
    nouveaux, valides, rejets = (sum(f(p) for p in jour) for f in (lambda p: p["nouveaux"], lambda p: len(p["valides"]), lambda p: p["rejets"]))
    fraicheur = heures(maintenant - plus_recent) if plus_recent else None
    latence = next((p["latence_h"] for p in reversed(passages) if p["latence_h"] is not None), None)
    taux = 100 * rejets / (valides + rejets) if valides + rejets else None
    return {
        "fraicheur": {"valeur": fraicheur, "etat": etat(fraicheur, SEUILS["fraicheur_h"]), "seuils": SEUILS["fraicheur_h"]},
        "volume": {"valeur": nouveaux, "etat": "ok" if nouveaux else "alerte"},
        "latence": {"valeur": latence, "etat": etat(latence, SEUILS["latence_h"]), "seuils": SEUILS["latence_h"]},
        "rejet": {"valeur": taux, "etat": etat(taux, SEUILS["rejet_pct"]), "seuils": SEUILS["rejet_pct"], "rejets": rejets, "lus": valides + rejets},
        "passages": [{"a": p["a"].timestamp(), "nouveaux": p["nouveaux"], "relus": p["relus"], "rejets": p["rejets"], "latence_h": p["latence_h"]}
                     for p in passages[-10:]],
    }


def mesurer(s3) -> dict:
    depots = []
    for bucket in ("raw", "quarantine"):
        try:
            objets = [o for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket) for o in page.get("Contents", [])]
        except s3.exceptions.NoSuchBucket:               # aucun rejet pour l'instant
            continue
        for o in objets:
            cle = (bucket, o["Key"])
            if cle not in fichiers_lus:
                lignes = [json.loads(ligne) for ligne in s3.get_object(Bucket=bucket, Key=o["Key"])["Body"].read().splitlines()]
                valides = [(m["event_id"], datetime.fromisoformat(m["event_time"])) for m in lignes] if bucket == "raw" else []
                fichiers_lus[cle] = {"a": o["LastModified"], "valides": valides, "rejets": len(lignes) if bucket == "quarantine" else 0}
            depots.append(fichiers_lus[cle])
    return calculer(depots, datetime.now(timezone.utc))
