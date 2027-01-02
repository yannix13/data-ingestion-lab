# Veille Bluesky

Pipeline d'ingestion orchestré par Airflow. Le DAG `veille` tourne tous les jours à 8 h et 20 h (Paris) :

```
bluesky  ─┐
          ├─► archiver ─► silver
postgres ─┘
```

| Tâche | Script | Rôle |
|---|---|---|
| `bluesky` | `connecteurs/bluesky.py` | API Bluesky → topic Kafka `bluesky.veille.v1` |
| `postgres` | `connecteurs/postgres.py` | table PostgreSQL → même topic |
| `archiver` | `consumers/archive/archiver.py` | topic Kafka → fichiers JSON Lines dans MinIO (`raw`) |
| `silver` | `transformation/silver.py` | `raw` → un fichier Parquet propre et dédoublonné (`silver`) |

## Démarrer

1. Remplir `bluesky_project/.env` (non versionné) : `BSKY_HANDLE`, `BSKY_APP_PASSWORD`, `POSTGRES_PASSWORD`, `MINIO_PASSWORD` (8 caractères minimum), `AIRFLOW_PASSWORD`.
2. `cd bluesky_project && docker compose up -d`. L'image MinIO doit déjà être sur la machine : le compose ne la télécharge pas.
3. Au premier démarrage seulement : créer le topic `bluesky.veille.v1` (3 partitions), puis lancer chaque connecteur une fois avec une date de départ ([README des connecteurs](connecteurs/README.md)).

| Interface | Adresse |
|---|---|
| Airflow | http://127.0.0.1:8082 (utilisateur `veille`) |
| MinIO | http://127.0.0.1:9001 (utilisateur `veille`) |

Documentation détaillée : ouvrir `docs/site/architecture.html` dans un navigateur.

## Idempotence

Relancer le DAG ne crée pas de doublon dans `silver`, la couche que lit le dashboard.

**Pourquoi :** `raw` garde tout ce qui arrive, répétitions comprises. `silver` est recalculé en entier à chaque lancement,
garde une seule ligne par message (sa version la plus récente) et remplace le fichier précédent.

**Test du 02/01/2027 :** un lancement complet réussi, puis un Clear de ses 4 tâches.

| | Avant le Clear | Après le Clear |
|---|---|---|
| Messages dans `raw` | 1 039 | 1 047 |
| `event_id` distincts dans `raw` | 963 | 964 |
| Lignes dans `silver` | 962 | 963 |
| Doublons dans `silver` | 0 | 0 |

La relance a ajouté 8 messages dans `raw` : 7 déjà connus, relus par sécurité, et 1 nouveau. `silver` n'a gagné que le nouveau,
et aucune ligne n'a été perdue.

**Refaire le test :** dans Airflow, ouvrir un lancement réussi du DAG `veille`, puis « Clear » sur tout le lancement.
Chaque relance utilise une connexion Bluesky (10 au maximum par 24 h).
