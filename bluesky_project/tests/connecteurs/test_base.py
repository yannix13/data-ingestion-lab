"""Tests de base.py : run(). La règle à protéger : la date n'est notée que si tout est dans Kafka.

Ni Kafka, ni Bluesky, ni le vrai fichier d'état : tout est remplacé.
"""
import json

import pytest

import base

ANCIENNE_DATE = "2026-12-26T00:00:00Z"


class FauxProducer:
    """Imite le Producer de Kafka. confirme=False : le broker ne répond jamais."""

    def __init__(self, confirme):
        self.confirme = confirme
        self.en_attente = []                             # les callbacks pas encore appelés

    def produce(self, topic, key, value, callback):
        self.en_attente.append(callback)

    def poll(self, timeout):
        if self.confirme:
            for callback in self.en_attente:
                callback(None, None)                     # err=None → message livré
            self.en_attente = []

    def flush(self, timeout):
        self.poll(timeout)
        return len(self.en_attente)


class FauxConnecteur(base.BaseConnector):
    """Le plus petit connecteur possible : il rend les dates qu'on lui a données."""
    nom = "test"

    def __init__(self, dates):
        self.dates = dates

    def extract(self, depuis):
        yield from self.dates

    def to_event(self, date):
        return {"event_id": date, "event_time": date}


@pytest.fixture
def etat(tmp_path, monkeypatch):
    """Remplace le fichier d'état par un fichier temporaire, qui contient déjà l'ancienne date."""
    fichier = tmp_path / "etat.json"
    fichier.write_text(json.dumps({"test": ANCIENNE_DATE}))
    monkeypatch.setattr(base, "FICHIER_ETAT", fichier)   # remis en place à la fin du test
    return fichier


def date_notee(etat):
    return json.loads(etat.read_text())["test"]


def test_tout_livre_la_date_est_notee(etat):
    connecteur = FauxConnecteur(["2026-12-27T09:00:00Z", "2026-12-27T10:00:00Z", "2026-12-27T08:00:00Z"])

    connecteur.run(FauxProducer(confirme=True), "topic")

    assert date_notee(etat) == "2026-12-27T10:00:00Z"    # la plus récente, même si elle n'est pas la première


def test_rien_livre_la_date_ne_bouge_pas(etat):
    connecteur = FauxConnecteur(["2026-12-27T10:00:00Z", "2026-12-27T09:00:00Z"])

    with pytest.raises(RuntimeError):
        connecteur.run(FauxProducer(confirme=False), "topic")

    assert date_notee(etat) == ANCIENNE_DATE             # le prochain lancement redemandera tout


def test_aucun_post_la_date_ne_bouge_pas(etat):
    FauxConnecteur([]).run(FauxProducer(confirme=True), "topic")

    assert date_notee(etat) == ANCIENNE_DATE
