from datetime import datetime, timedelta, timezone

from consumers.dashboard.alertes import alertes
from consumers.dashboard.metriques import calculer

MIDI = datetime(2027, 1, 2, 12, tzinfo=timezone.utc)
ECHEC = {"type": "echec", "a": 100, "tache": "postgres", "lancement": "scheduled__2027-01-02T07:00:00+00:00", "erreur": "connexion refusée"}


def metriques(il_y_a_h=1, valides=20, rejets=0):
    a = MIDI - timedelta(hours=il_y_a_h)
    return calculer([{"a": a, "valides": [(str(i), a) for i in range(valides)], "rejets": rejets}], MIDI)


def types(resultat):
    return [a["type"] for a in resultat["en_cours"]]


def test_tout_va_bien():
    assert types(alertes(metriques(), [])) == []


def test_sans_donnees_depuis_30_h():
    assert types(alertes(metriques(il_y_a_h=30), [])) == ["fraicheur", "volume"]


def test_plus_de_5_pourcent_de_rejets_mais_pas_5_pile():
    assert types(alertes(metriques(valides=18, rejets=2), [])) == ["rejet"]
    assert types(alertes(metriques(valides=19, rejets=1), [])) == []


def test_un_echec_disparait_quand_le_dag_reussit_ensuite():
    assert types(alertes(metriques(), [ECHEC, ECHEC | {"a": 110}])) == ["tache"]      # deux échecs de la même tâche : une alerte
    resultat = alertes(metriques(), [ECHEC, {"type": "reussite", "a": 200}])
    assert types(resultat) == [] and resultat["echecs"][0]["resolu"]
    assert types(alertes(metriques(), [{"type": "reussite", "a": 50}, ECHEC])) == ["tache"]


def test_minio_arrete_montre_quand_meme_les_echecs_et_dit_quoi_faire():
    alerte = alertes(None, [ECHEC])["en_cours"][0]
    assert "postgres" in alerte["detail"] and alerte["que_faire"]
    assert alerte["log"].endswith("/runs/scheduled__2027-01-02T07%3A00%3A00%2B00%3A00/tasks/postgres")
