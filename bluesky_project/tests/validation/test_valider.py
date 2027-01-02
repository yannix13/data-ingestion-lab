import json

import pytest

from consumers.validation.valider import normaliser, trier


def mention(**champs):
    date = champs.get("event_time", "2026-12-31T12:00:00.000000Z")
    return {"event_id": f"mentions|2|{date}", "event_type": "mention.enregistree", "event_time": date, "source": "postgres-mentions",
            "version": "1.0", "payload": {"id": 2, "mot": "airflow", "texte": "Une vidéo"}} | champs


def post(texte="Bonjour"):
    uri = "at://did:plc:a/app.bsky.feed.post/1"
    return {"event_id": f"kafka|{uri}", "event_type": "bluesky.post.trouve", "event_time": "2026-12-31T10:00:00.000Z",
            "source": "bluesky-recherche", "version": "1.0",
            "payload": {"mot": "kafka", "post": {"uri": uri, "author": {"did": "did:plc:a", "handle": "a.bsky.social"}, "record": {"text": texte}}}}


def erreurs(event):
    return trier(json.dumps(event).encode())[1]


@pytest.mark.parametrize("event", [mention(), post(), post(texte="")])
def test_un_message_correct_est_accepte(event):
    assert erreurs(event) == []


@pytest.mark.parametrize("event, attendu", [
    (mention(event_time="2027-01-32T10:00:00Z"), "event_time"),                          # date impossible
    (mention(event_time="2099-01-01T00:00:00Z"), "futur"),
    (mention(version="2.0"), "version"),
    (mention(event_type="bluesky.post.trouve"), "event_type"),                           # type d'une autre source
    (mention(event_id="mentions|99|x"), "event_id"),
    (mention(payload={"id": "deux", "mot": "airflow", "texte": "x"}), "payload.id"),
    (mention(payload={"id": 2, "mot": "airflow"}), "payload.texte : champ obligatoire absent"),
    ({"bonjour": 1}, "event_id : champ obligatoire absent"),
    (["pas", "un", "objet"], "object"),
])
def test_un_message_piege_est_rejete_avec_son_motif(event, attendu):
    assert attendu in " ; ".join(erreurs(event))


@pytest.mark.parametrize("octets", [b'{"event_id": "coup', b"", None, b"\xff\xfe"])
def test_un_message_illisible_ne_fait_pas_planter(octets):
    assert "JSON illisible" in trier(octets)[1][0]


def test_toutes_les_erreurs_sont_donnees():
    assert len(erreurs(mention(payload={"id": "deux", "mot": " ", "texte": ""}))) == 3


def test_normaliser_deux_fois_donne_le_meme_resultat():
    une_fois = normaliser(mention(event_time="2026-12-31T13:00:00+01:00", payload={"id": 2, "mot": " Airflow ", "texte": "x"}))
    assert une_fois["event_time"] == "2026-12-31T12:00:00.000000Z"
    assert une_fois["payload"]["mot"] == "airflow"
    assert normaliser(une_fois) == une_fois
