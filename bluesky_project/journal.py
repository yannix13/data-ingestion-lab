"""Les logs de tous nos scripts (séance 6) : une phrase dans le terminal, et une ligne JSON dans data/logs.jsonl.

Un seul fichier pour tous les scripts : on peut suivre un lancement du DAG d'un bout à l'autre grâce au champ « lancement ».
Utilisation :  noter("tri_termine", "32 lus | 32 valides", lus=32, rejetes=0)
Jamais de contenu de message (données personnelles) ni de secret : les mots de passe de .env sont masqués, au cas où.
"""
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

DOSSIER = Path(__file__).parent
FICHIER = Path(os.environ.get("VEILLE_LOGS", DOSSIER / "data" / "logs.jsonl"))


def lire_secrets():
    env = DOSSIER / ".env"
    lignes = env.read_text().splitlines() if env.exists() else []
    return [valeur for nom, _, valeur in (ligne.strip().partition("=") for ligne in lignes) if nom.endswith("PASSWORD") and valeur]


SECRETS = lire_secrets()


def masquer(texte):
    for secret in SECRETS:
        texte = texte.replace(secret, "***")
    return texte


class EnPhrase(logging.Formatter):
    def format(self, record):
        return masquer(record.getMessage())


class EnJson(logging.Formatter):
    def format(self, record):
        return masquer(json.dumps({
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "script": Path(sys.argv[0]).name,
            # Remplis par Airflow pour chaque tâche ; absents quand on lance le script à la main
            "lancement": os.environ.get("AIRFLOW_CTX_DAG_RUN_ID"),
            "essai": os.environ.get("AIRFLOW_CTX_TRY_NUMBER"),
            "event": record.event,                       # un nom fixe, facile à chercher ; la phrase, elle, peut changer
            "message": record.getMessage(),
            **record.champs,
        }, ensure_ascii=False, default=str))


FICHIER.parent.mkdir(exist_ok=True)
log = logging.getLogger("veille")
log.setLevel(logging.INFO)
log.propagate = False
for sortie, forme in ((logging.StreamHandler(sys.stdout), EnPhrase()), (logging.FileHandler(FICHIER, encoding="utf-8", delay=True), EnJson())):
    sortie.setFormatter(forme)
    log.addHandler(sortie)


def noter(event, message, niveau="INFO", **champs):
    log.log(getattr(logging, niveau), "%s", message, extra={"event": event, "champs": champs})


def arreter(event, message, **champs):
    """Une erreur qu'on a prévue : on la note, puis on arrête le script en échec (Airflow le verra)."""
    noter(event, message, "ERROR", **champs)
    sys.exit(1)


def noter_plantage(type_, erreur, trace):
    """Appelée par Python pour toute erreur qu'on n'a PAS prévue : sans ça, elle manquerait dans le fichier de logs."""
    if not issubclass(type_, KeyboardInterrupt):
        noter("plantage", f"{type_.__name__} : {str(erreur).strip().splitlines()[0][:300] if str(erreur).strip() else 'sans message'}", "ERROR")
    sys.__excepthook__(type_, erreur, trace)


sys.excepthook = noter_plantage
