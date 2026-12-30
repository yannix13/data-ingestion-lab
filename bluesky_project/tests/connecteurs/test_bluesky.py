"""Tests de bluesky.py : to_event() et extract(). Aucune requête vers Bluesky, les réponses sont écrites à la main.

Lancer (depuis la racine du dépôt, .venv activé) :
    python -m pytest bluesky_project
"""
import pytest
import requests

from bluesky import BlueskyConnector

DATE = "2026-12-27T00:00:00Z"


def faux_post(numero):
    return {"uri": f"at://auteur/app.bsky.feed.post/{numero}", "indexedAt": "2026-12-27T10:00:00Z", "author": {"did": "auteur"}}


# ================================================================ to_event()
def test_meme_post_meme_event_id():
    connecteur = BlueskyConnector("kafka")

    event_1 = connecteur.to_event(faux_post(1))          # 1er passage du post
    event_2 = connecteur.to_event(faux_post(1))          # le même, une 2e fois

    assert event_1["event_id"] == event_2["event_id"]    # sinon le consumer ne verrait pas le doublon


def test_posts_differents_event_id_differents():
    connecteur = BlueskyConnector("kafka")

    event_1 = connecteur.to_event(faux_post(1))
    event_2 = connecteur.to_event(faux_post(2))

    assert event_1["event_id"] != event_2["event_id"]    # sinon le consumer jetterait le 2e à tort


def test_enveloppe_complete():
    post = faux_post(1)

    event = BlueskyConnector("kafka").to_event(post)

    assert set(event) == {"event_id", "event_type", "event_time", "source", "version", "payload"}
    assert event["event_time"] == post["indexedAt"]
    assert event["payload"] == {"mot": "kafka", "post": post}


# ================================================================ extract()
def faux_connecteur(reponses):
    """Un vrai BlueskyConnector, dont les 2 méthodes qui font des requêtes sont remplacées.

    reponses : ce que demander_page() rend, dans l'ordre des appels. Une exception dans la liste est levée.
    connecteur.cursors_recus : le cursor reçu à chaque appel, pour vérifier la pagination.
    """
    connecteur = BlueskyConnector("kafka")
    connecteur.cursors_recus = []
    a_rendre = iter(reponses)

    def fausse_page(jeton, depuis, cursor):
        connecteur.cursors_recus.append(cursor)
        reponse = next(a_rendre)
        if isinstance(reponse, Exception):
            raise reponse
        return reponse

    connecteur.se_connecter = lambda: "faux-jeton"
    connecteur.demander_page = fausse_page
    return connecteur


def test_une_seule_page():
    connecteur = faux_connecteur([{"posts": ["post1", "post2"]}])

    assert list(connecteur.extract(DATE)) == ["post1", "post2"]
    assert connecteur.cursors_recus == [None]            # un seul appel


def test_deux_pages():
    connecteur = faux_connecteur([
        {"posts": ["post1", "post2"], "cursor": "abc"},  # il y a une suite
        {"posts": ["post3"]},                            # fini
    ])

    assert list(connecteur.extract(DATE)) == ["post1", "post2", "post3"]
    assert connecteur.cursors_recus == [None, "abc"]     # la page 2 a été demandée avec le cursor de la page 1


def test_aucun_post():
    connecteur = faux_connecteur([{"posts": []}])

    assert list(connecteur.extract(DATE)) == []


def test_panne_a_la_page_2():
    connecteur = faux_connecteur([
        {"posts": ["post1", "post2"], "cursor": "abc"},
        requests.ConnectionError("coupure"),
    ])

    with pytest.raises(requests.ConnectionError):        # l'erreur doit sortir, pas être cachée
        list(connecteur.extract(DATE))


def test_connexion_echouee():
    connecteur = faux_connecteur([])

    def connexion_refusee():
        raise requests.HTTPError("401")

    connecteur.se_connecter = connexion_refusee

    with pytest.raises(requests.HTTPError):
        list(connecteur.extract(DATE))
    assert connecteur.cursors_recus == []                # aucune page demandée sans jeton
