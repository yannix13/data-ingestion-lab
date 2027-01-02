# Connecteurs → topic `bluesky.veille.v1`

Deux sources, un seul topic, la même enveloppe : `event_id`, `event_type`, `event_time`, `source`, `version`, `payload`. Le code commun est dans `base.py`.

| | `bluesky.py` | `postgres.py` |
|---|---|---|
| **Source** | posts publics de Bluesky contenant un mot | table `mentions` de PostgreSQL |
| **Lecture** | API REST `searchPosts`, pagination par curseur | `SELECT` trié par `updated_at`, lots de 1000 (SQLAlchemy) |
| **`source`** | `bluesky-recherche` | `postgres-mentions` |
| **`event_type`** | `bluesky.post.trouve` | `mention.enregistree`, `mention.supprimee` (soft delete) |
| **`event_id`** | `mot\|uri` | `mentions\|id\|updated_at` |
| **Clé Kafka** | `did` de l'auteur | `id` de la ligne |
| **Marge relue** | 1 h (posts indexés en retard) | 5 min (transactions lentes) |
| **`.env`** | `BSKY_HANDLE`, `BSKY_APP_PASSWORD` | `POSTGRES_PASSWORD` |

## Installer
- `pip install requests confluent-kafka sqlalchemy psycopg2-binary`
- Remplir `bluesky_project/.env` (non versionné).
- `cd bluesky_project && docker compose up -d` : Kafka sur `localhost:9092`, PostgreSQL sur `localhost:5432`. La table et 3 lignes sont créées au premier démarrage.
- Créer le topic (3 partitions) : le broker ne crée pas les topics tout seul.

## Lancer (depuis la racine du dépôt)
Premier lancement, avec une date de départ en UTC :
```bash
python bluesky_project/connecteurs/bluesky.py kafka 2026-12-27T00:00:00Z
python bluesky_project/connecteurs/postgres.py 2026-01-01T00:00:00Z
```
Lancements suivants, à partir de la dernière date notée : les mêmes commandes, sans la date. Le DAG Airflow `veille` les lance aussi, à 8 h et 20 h (voir le [README du projet](../README.md)).

## À savoir
- **Reprise :** la dernière date est notée dans `bluesky_project/data/etat_connecteurs.json`, une fois tous les messages confirmés par Kafka.
- **Doublons :** livraison *at-least-once*. La marge renvoie des éléments déjà envoyés, à écarter avec `event_id`.
- **Suppressions :** `postgres.py` ne voit pas un `DELETE`. Pour supprimer : `UPDATE mentions SET deleted_at = now(), updated_at = now() WHERE id = …`
- **Modifications :** un `UPDATE` n'est vu que s'il change aussi `updated_at`.
- **Limite de Bluesky :** 10 connexions par 24 h, une par lancement.
- **Erreurs réseau (`bluesky.py`) :** 5 essais au maximum sur 408, 429, 500, 502, 503, 504 et coupure réseau lors de la recherche (backoff exponentiel, `Retry-After` respecté).
- **Tests :** `pip install pytest`, puis `python -m pytest bluesky_project`. Ils couvrent `base.py` et `bluesky.py`, pas `postgres.py`.
