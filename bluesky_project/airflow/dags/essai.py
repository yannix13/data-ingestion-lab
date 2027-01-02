"""DAG d'essai : trois tâches qui affichent une phrase, dans le même ordre que notre vrai pipeline.

Aucun lien avec Bluesky, Kafka ou MinIO : il sert seulement à voir comment Airflow se comporte.
"""
import time

from airflow.sdk import dag, task


@dag(schedule=None, tags=["essai"])        # schedule=None : ne part que si on clique sur le bouton
def essai():

    @task
    def bluesky():
        time.sleep(10)                     # 10 s, pour avoir le temps de la voir tourner
        print("Je suis bluesky")

    @task
    def postgres():
        time.sleep(5)
        print("Je suis postgres")

    @task
    def archiver():
        print("Je suis archiver : les deux autres ont fini")

    [bluesky(), postgres()] >> archiver()  # >> veut dire « puis »


essai()
