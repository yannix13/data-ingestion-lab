"""Les alertes du pipeline de veille (séance 6). Chacune dit ce qui ne va pas ET quoi faire (le « runbook »).

Deux origines :
    - les métriques (metriques.py) : aucune donnée fraîche, aucun nouveau message, trop de rejets
    - Airflow : le DAG veille écrit une ligne dans data/alertes.jsonl quand une tâche échoue, et une autre quand il réussit
Une alerte disparaît d'elle-même quand le problème est réglé.
"""
import json
from pathlib import Path
from urllib.parse import quote

JOURNAL = Path(__file__).resolve().parents[2] / "data" / "alertes.jsonl"   # rempli par airflow/dags/veille.py

RUNBOOK = {
    "fraicheur": ("Aucune donnée fraîche", [
        "Regarder la barre Airflow dans l'onglet Architecture : le DAG a-t-il tourné à 8 h ou 20 h ?",
        "S'il n'a pas tourné : vérifier que Docker est lancé, puis « docker compose up -d » dans bluesky_project/.",
        "S'il a tourné sans rien ramener : lire le log de la tâche bluesky dans Airflow.",
    ]),
    "volume": ("Aucun nouveau message en 24 h", [
        "Le DAG est peut-être vert : ouvrir le log de la tâche bluesky et regarder le nombre de messages reçus.",
        "0 reçu : chercher le mot-clé sur bsky.app pour savoir si la source est vraiment vide.",
        "Des messages reçus mais rien de nouveau : regarder la DLQ dans l'onglet Architecture.",
    ]),
    "rejet": ("Trop de messages rejetés", [
        "Ouvrir la case bluesky.veille.v1.dlq dans l'onglet Architecture et lire les motifs.",
        "Même motif partout : la source a changé de format, ou une règle de valider.py est trop stricte.",
        "Corriger la règle, puis rejouer la quarantaine : valider.py --rejouer AAAA-MM-JJ.",
    ]),
    "tache": ("Une tâche a échoué", [
        "Lire le log de la tâche (lien ci-dessous) : la dernière erreur dit pourquoi.",
        "Service arrêté ou réseau coupé : le relancer, puis faire un Clear de la tâche.",
        "Erreur dans le code ou mot de passe refusé : corriger d'abord, réessayer ne sert à rien.",
    ]),
}


def details(metriques: dict) -> dict:
    """Le chiffre qui a déclenché chaque alerte."""
    f, r = metriques["fraicheur"], metriques["rejet"]
    return {
        "fraicheur": f"Le message le plus récent a {f['valeur']:.0f} h (limite : {f['seuils'][1]} h)." if f["valeur"] is not None else "",
        "volume": "Le pipeline n'a rien rapporté de nouveau depuis 24 h.",
        "rejet": f"{r['rejets']} messages rejetés sur {r['lus']} en 24 h (limite : {r['seuils'][1]} %)." if r["valeur"] is not None else "",
    }


def lien_log(echec: dict) -> str:
    """La page d'Airflow qui montre le log de cette tâche, pour ce lancement."""
    return f"http://127.0.0.1:8082/dags/veille/runs/{quote(echec['lancement'], safe='')}/tasks/{echec['tache']}"


def lire_journal() -> list:
    return [json.loads(ligne) for ligne in JOURNAL.read_text().splitlines()] if JOURNAL.exists() else []


def alertes(metriques: dict | None, journal: list) -> dict:
    """{"en_cours": […], "echecs": les 10 derniers échecs de tâche}. metriques = None : MinIO ne répond pas."""
    en_cours = []
    if metriques:
        for nom, detail in details(metriques).items():
            if metriques[nom]["etat"] == "alerte":
                en_cours.append({"type": nom, "detail": detail})
    # Un échec reste en cours tant que le DAG n'a pas réussi APRÈS lui
    reussites = [ligne["a"] for ligne in journal if ligne["type"] == "reussite"]
    echecs = [ligne for ligne in journal if ligne["type"] == "echec"]
    ouverts = {ligne["tache"]: ligne for ligne in echecs if not reussites or ligne["a"] > max(reussites)}   # une seule alerte par tâche
    en_cours += [{"type": "tache", "detail": f"La tâche {e['tache']} a échoué après son dernier essai.", "a": e["a"], "log": lien_log(e)} for e in ouverts.values()]
    for alerte in en_cours:
        alerte["titre"], alerte["que_faire"] = RUNBOOK[alerte["type"]]
    return {"en_cours": en_cours, "echecs": [e | {"resolu": e["tache"] not in ouverts or e["a"] < ouverts[e["tache"]]["a"]} for e in echecs[:-11:-1]]}
