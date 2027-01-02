"""Le vrai pipeline : les deux connecteurs en parallèle, puis la validation (qui range dans MinIO) et la couche silver.

Chaque tâche lance un script de bluesky_project/, comme on le fait à la main dans le terminal.
Attention : chaque lancement de bluesky.py fait une connexion au compte, et Bluesky en accepte 10 par 24 h.
"""
import json
import time
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

PROJET = "/opt/bluesky"                    # bluesky_project/, vu depuis le conteneur (voir docker-compose.yml)

JOURNAL = f"{PROJET}/data/alertes.jsonl"   # lu par le dashboard (consumers/dashboard/alertes.py)


def noter(ligne):
    with open(JOURNAL, "a") as fichier:
        fichier.write(json.dumps({"a": time.time(), **ligne}, ensure_ascii=False) + "\n")


def noter_echec(context):
    """Appelée par Airflow quand une tâche a échoué POUR DE BON, après son dernier essai."""
    noter({"type": "echec", "tache": context["task_instance"].task_id, "lancement": context["run_id"], "erreur": str(context.get("exception"))[:300]})


def noter_reussite(context):
    """Appelée quand tout le DAG a réussi : les alertes d'avant sont réglées."""
    noter({"type": "reussite", "lancement": context["run_id"]})


@dag(
    schedule="0 8,20 * * *",               # minute 0, à 8 h et 20 h, tous les jours (syntaxe cron) ; « Déclencher » marche toujours
    start_date=pendulum.datetime(2027, 1, 2, tz="Europe/Paris"),   # premier passage possible, et le fuseau horaire utilisé
    catchup=False,                         # Mac éteint 3 jours : on rejoue seulement le dernier passage manqué, pas les 6
    max_active_runs=1,                     # jamais deux lancements en même temps
    on_success_callback=noter_reussite,    # sur le DAG entier
    default_args={
        "on_failure_callback": noter_echec, # sur chaque tâche
        # Réglages par défaut, gardés par postgres et valider (services locaux : ils reviennent vite ou pas du tout)
        "retries": 1,                      # en cas d'échec, un deuxième essai…
        "retry_delay": timedelta(minutes=1),             # … une minute plus tard
        "execution_timeout": timedelta(minutes=10),      # une tâche bloquée est arrêtée au bout de 10 min
    },
    tags=["bluesky"],
)
def veille():
    bluesky = BashOperator(
        task_id="bluesky",
        bash_command=f"python {PROJET}/connecteurs/bluesky.py kafka",
        retries=2,                         # dépend d'Internet : 3 essais au total, pas plus (chaque essai = 1 connexion sur 10)
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=2.0,     # l'attente double : 2 à 4 min, puis 4 à 8 (le « True » du cours vaut 1 ici : aucun effet)
        max_retry_delay=timedelta(minutes=10),           # plafond de l'attente
    )
    postgres = BashOperator(task_id="postgres", bash_command=f"python {PROJET}/connecteurs/postgres.py")
    # Des messages invalides ne font pas échouer la tâche : ils partent dans la DLQ et en quarantaine, les autres continuent
    valider = BashOperator(task_id="valider", bash_command=f"python {PROJET}/consumers/validation/valider.py")

    silver = BashOperator(
        task_id="silver",
        bash_command=f"python {PROJET}/transformation/silver.py",
        retries=0,                         # surtout du calcul : un bug échouerait pareil au deuxième essai
    )

    [bluesky, postgres] >> valider >> silver   # les deux connecteurs en parallèle, puis le tri, puis le nettoyage


veille()
