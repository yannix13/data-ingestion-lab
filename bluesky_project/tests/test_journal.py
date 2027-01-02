import json

import pytest

import journal


def derniere_ligne():
    return json.loads(journal.FICHIER.read_text().splitlines()[-1])


def test_une_ligne_json_avec_les_champs_du_lancement(monkeypatch, capsys):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "scheduled__2027")
    journal.noter("tri_termine", "32 lus", lus=32)
    ligne = derniere_ligne()
    assert ligne["event"] == "tri_termine" and ligne["lus"] == 32 and ligne["lancement"] == "scheduled__2027"
    assert ligne["level"] == "INFO" and ligne["ts"].endswith("Z")


def test_un_mot_de_passe_est_masque(monkeypatch):
    monkeypatch.setattr(journal, "SECRETS", ["secret-de-test"])
    journal.noter("plantage", "connexion refusée avec secret-de-test", "ERROR", url="http://veille:secret-de-test@minio")
    assert "secret-de-test" not in journal.FICHIER.read_text()
    assert derniere_ligne()["url"] == "http://veille:***@minio"


def test_arreter_note_l_erreur_et_sort_en_echec():
    with pytest.raises(SystemExit) as sortie:
        journal.arreter("kafka_injoignable", "Kafka injoignable")
    assert sortie.value.code == 1 and derniere_ligne()["level"] == "ERROR"
