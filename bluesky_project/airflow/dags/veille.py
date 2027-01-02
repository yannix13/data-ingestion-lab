"""Le vrai pipeline : les deux connecteurs en parallèle, puis l'archivage dans MinIO, puis la couche silver.

Chaque tâche lance un script de bluesky_project/, comme on le fait à la main dans le terminal.
Attention : chaque lancement de bluesky.py fait une connexion au compte, et Bluesky en accepte 10 par 24 h.
"""
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

PROJET = "/opt/bluesky"                    # bluesky_project/, vu depuis le conteneur (voir docker-compose.yml)


@dag(
    schedule="0 8,20 * * *",               # minute 0, à 8 h et 20 h, tous les jours (syntaxe cron) ; « Déclencher » marche toujours
    start_date=pendulum.datetime(2027, 1, 2, tz="Europe/Paris"),   # premier passage possible, et le fuseau horaire utilisé
    catchup=False,                         # Mac éteint 3 jours : on rejoue seulement le dernier passage manqué, pas les 6
    max_active_runs=1,                     # jamais deux lancements en même temps
    default_args={
        # Réglages par défaut, gardés par postgres et archiver (services locaux : ils reviennent vite ou pas du tout)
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
    archiver = BashOperator(task_id="archiver", bash_command=f"python {PROJET}/consumers/archive/archiver.py")

    silver = BashOperator(
        task_id="silver",
        bash_command=f"python {PROJET}/transformation/silver.py",
        retries=0,                         # surtout du calcul : un bug échouerait pareil au deuxième essai
    )

    [bluesky, postgres] >> archiver >> silver   # les deux connecteurs en parallèle, puis l'archivage, puis le nettoyage


veille()
