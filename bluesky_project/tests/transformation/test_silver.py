from transformation.silver import nettoyer


def post(likes):
    return {"event_id": "kafka|at://did:plc:a/app.bsky.feed.post/1", "event_type": "bluesky.post.trouve",
            "event_time": "2026-12-31T10:00:00.000Z", "source": "bluesky-recherche",
            "payload": {"mot": "kafka", "post": {"uri": "at://did:plc:a/app.bsky.feed.post/1", "likeCount": likes,
                                                 "author": {"did": "did:plc:a", "handle": "a.bsky.social"}, "record": {"text": "Bonjour"}}}}


def mention(date, type_="mention.enregistree"):
    return {"event_id": f"mentions|2|{date}", "event_type": type_, "event_time": date, "source": "postgres-mentions",
            "payload": {"id": 2, "mot": "airflow", "texte": "Une vidéo"}}


def test_un_post_relu_donne_une_seule_ligne_avec_ses_derniers_likes():
    lignes = nettoyer([post(1), post(5)])
    assert len(lignes) == 1
    assert lignes[0]["likes"] == 5


def test_une_mention_supprimee_est_marquee_meme_si_son_ancienne_version_est_relue():
    creee, supprimee = mention("2026-12-31T12:00:00.000000Z"), mention("2026-12-31T14:00:00.000000Z", "mention.supprimee")
    lignes = nettoyer([creee, supprimee, creee])
    assert len(lignes) == 1
    assert lignes[0]["supprime"] is True


def test_relancer_ne_change_rien():
    bruts = [post(1), mention("2026-12-31T12:00:00.000000Z")]
    assert nettoyer(bruts) == nettoyer(bruts + bruts)
