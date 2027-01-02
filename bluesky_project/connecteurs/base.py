"""Le code commun à tous les connecteurs. Ce fichier ne se lance pas : voir bluesky.py."""
import fcntl
import json
import os
import sys
from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent))        # pour trouver journal.py, dans bluesky_project/
from journal import arreter, noter

FICHIER_ETAT = Path(__file__).parent.parent / "data" / "etat_connecteurs.json"   # une date par connecteur, ignoré par Git


class BaseConnector(ABC):
    nom = None                                           # chaque connecteur donne le sien : la clé dans le fichier d'état
    marge = timedelta(0)                                 # de combien on recule à la reprise (données en retard)

    # ------------------------------------------------ À ÉCRIRE pour chaque source
    @abstractmethod
    def extract(self, depuis):
        """Donne les éléments bruts de la source publiés depuis cette date, un par un."""

    @abstractmethod
    def to_event(self, element):
        """Range UN élément brut dans l'enveloppe standard."""

    # ------------------------------------------------ COMMUN à toutes les sources
    def cle(self, event):
        """La clé Kafka. Par défaut l'event_id ; un connecteur peut en choisir une autre."""
        return event["event_id"]

    def run(self, producer, topic, depuis=None):
        """Lire la date → extraire → envoyer → attendre Kafka → noter la date."""
        depuis = depuis or self.lire_date()
        noter("extraction_debut", f"{self.nom} : depuis {depuis}", connecteur=self.nom, depuis=depuis)
        recus, livres, plus_recent = 0, 0, None

        def on_delivery(err, msg):
            nonlocal livres
            if err:
                noter("livraison_echec", f"ÉCHEC {err}", "ERROR", connecteur=self.nom)
            else:
                livres += 1

        for element in self.extract(depuis):             # la version de la classe fille
            event = self.to_event(element)               # idem
            producer.produce(topic, key=self.cle(event), value=json.dumps(event), callback=on_delivery)
            producer.poll(0)
            recus += 1
            if plus_recent is None or event["event_time"] > plus_recent:
                plus_recent = event["event_time"]

        producer.flush(10)
        noter("extraction_fin", f"{recus} reçus | {livres} livrés", connecteur=self.nom, recus=recus, livres=livres)
        if livres != recus:
            raise RuntimeError("Tout n'a pas été livré : date non notée, relance la même commande.")
        if plus_recent:                                  # rien reçu → on garde l'ancienne date
            self.noter_date(plus_recent)

    # ------------------------------------------------ l'état
    def lire_etat(self):
        return json.loads(FICHIER_ETAT.read_text()) if FICHIER_ETAT.exists() else {}

    def lire_date(self):
        etat = self.lire_etat()
        if self.nom not in etat:
            arreter("date_absente", f"Aucune date notée pour « {self.nom} » : donne-la pour ce premier lancement.", connecteur=self.nom)
        return (datetime.fromisoformat(etat[self.nom]) - self.marge).isoformat().replace("+00:00", "Z")

    def noter_date(self, date):
        FICHIER_ETAT.parent.mkdir(exist_ok=True)
        # Airflow lance les connecteurs en parallèle : un seul à la fois modifie le fichier, sinon l'un efface la date de l'autre
        with open(FICHIER_ETAT.with_suffix(".lock"), "w") as verrou:
            fcntl.flock(verrou, fcntl.LOCK_EX)           # attend que l'autre ait fini ; libéré à la sortie du with
            etat = self.lire_etat()
            etat[self.nom] = date
            provisoire = FICHIER_ETAT.with_suffix(".tmp")
            provisoire.write_text(json.dumps(etat, indent=2))
            os.replace(provisoire, FICHIER_ETAT)         # d'un seul coup : personne ne lit un fichier à moitié écrit
        noter("date_notee", f"Date notée : {date}", connecteur=self.nom, date=date)
