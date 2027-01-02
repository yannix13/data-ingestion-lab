"""Requête GET qui réessaie quand l'erreur est passagère. Utilisable par tous les connecteurs REST."""
import random
import time

import requests

from journal import noter

A_REESSAYER = {408, 429, 500, 502, 503, 504}             # passager. Les autres 4xx : la même requête échouera pareil
ATTENTE_MAX = 300                                        # au-delà de 5 min, on abandonne plutôt que de bloquer le script


def get_avec_reprise(url, essais=5, **options):
    """Comme requests.get, avec 5 essais au maximum : attend environ 1 s, 2 s, 4 s, puis 8 s entre deux essais."""
    for essai in range(essais):
        dernier = essai == essais - 1
        attente = 2 ** essai                             # backoff exponentiel : 1, 2, 4, 8
        try:
            reponse = requests.get(url, timeout=10, **options)
        except (requests.ConnectionError, requests.Timeout) as err:   # aucune réponse du tout
            if dernier:
                raise
            raison = type(err).__name__
        else:
            if reponse.status_code not in A_REESSAYER or dernier:
                reponse.raise_for_status()               # 401, 404… ou dernier essai raté → exception
                return reponse
            raison = f"code {reponse.status_code}"
            demande = reponse.headers.get("Retry-After", "")
            if demande.isdigit():                        # l'API dit elle-même combien de secondes attendre
                attente = int(demande)
                if attente > ATTENTE_MAX:
                    reponse.raise_for_status()

        attente += random.uniform(0, 1)                  # jitter : évite que plusieurs clients reviennent au même instant
        noter("nouvel_essai", f"{raison} : nouvel essai dans {attente:.1f} s ({essai + 1}/{essais})", "WARNING", raison=raison, essai_http=essai + 1)
        time.sleep(attente)
