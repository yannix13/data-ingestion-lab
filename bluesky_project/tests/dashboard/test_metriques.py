from datetime import datetime, timedelta, timezone

from consumers.dashboard.metriques import calculer

MIDI = datetime(2027, 1, 2, 12, tzinfo=timezone.utc)


def depot(il_y_a_h, ids=(), age_h=1, rejets=0):
    """Un fichier déposé il y a N heures, avec des messages créés age_h heures avant le dépôt."""
    a = MIDI - timedelta(hours=il_y_a_h)
    return {"a": a, "valides": [(i, a - timedelta(hours=age_h)) for i in ids], "rejets": rejets}


def test_un_message_relu_ne_compte_qu_une_fois():
    m = calculer([depot(12, ["a", "b"]), depot(1, ["b", "c"])], MIDI)
    assert m["volume"]["valeur"] == 3
    assert m["passages"][-1]["nouveaux"] == 1 and m["passages"][-1]["relus"] == 1


def test_le_pipeline_tourne_mais_rien_de_nouveau_n_arrive():
    """Le cas « DAG vert, dashboard vide » : le passage a eu lieu, mais les données ont 30 h."""
    m = calculer([depot(30, ["a"]), depot(1, ["a"])], MIDI)
    assert m["fraicheur"]["etat"] == "alerte"
    assert m["volume"] == {"valeur": 0, "etat": "alerte"}


def test_taux_de_rejet_et_regroupement_des_deux_fichiers_d_un_passage():
    m = calculer([depot(1, [str(i) for i in range(18)]), depot(1, rejets=2)], MIDI)
    assert len(m["passages"]) == 1
    assert m["rejet"]["valeur"] == 10 and m["rejet"]["etat"] == "alerte"


def test_un_passage_manque_se_voit_dans_la_latence():
    """24 h sans passage, un message par heure : la médiane d'attente est de 12 h."""
    a = MIDI - timedelta(hours=1)
    m = calculer([{"a": a, "valides": [(str(h), a - timedelta(hours=h)) for h in range(25)], "rejets": 0}], MIDI)
    assert m["latence"]["valeur"] == 12 and m["latence"]["etat"] == "attention"


def test_latence_et_aucune_donnee():
    assert calculer([depot(1, ["a"], age_h=6)], MIDI)["latence"] == {"valeur": 6, "etat": "ok", "seuils": (9, 15)}
    assert calculer([], MIDI)["fraicheur"]["etat"] == "inconnu"
