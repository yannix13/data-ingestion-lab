"""Envoie 5 messages cassés exprès dans bluesky.veille.v1, pour voir valider.py les rejeter (labo de la séance 7).

Lancer (depuis la racine du dépôt) :
    python bluesky_project/consumers/validation/envoyer_pieges.py
    python bluesky_project/consumers/validation/valider.py
"""
import json

from valider import TOPIC, envoyer

BASE = {"event_id": "mentions|999|piege", "event_type": "mention.enregistree", "event_time": "2027-01-01T08:00:00.000000Z",
        "source": "postgres-mentions", "version": "1.0", "payload": {"id": 999, "mot": "piege", "texte": "Message piégé"}}

PIEGES = [
    '{"event_id": "mentions|999|piege", "event_ty',                          # JSON coupé au milieu
    json.dumps(BASE | {"event_time": "2027-01-32T08:00:00Z"}),               # 32 janvier
    json.dumps(BASE | {"payload": {"id": "abc", "mot": "piege"}}),           # id en texte ET champ texte manquant : deux motifs
    json.dumps(BASE | {"version": "2.0"}),                                   # version de schéma inconnue
    json.dumps(BASE | {"event_type": "bluesky.post.trouve"}),                # type d'une autre source
]

if __name__ == "__main__":
    envoyer([(TOPIC, "piege", piege) for piege in PIEGES])
    print(f"{len(PIEGES)} messages piégés envoyés dans {TOPIC}. Lance maintenant valider.py, ou le DAG.")
