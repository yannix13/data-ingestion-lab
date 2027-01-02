# Veille Bluesky

Pipeline d'ingestion orchestré par Airflow. Le DAG `veille` tourne tous les jours à 8 h et 20 h (Paris) :

```
bluesky  ─┐
          ├─► valider ─► silver
postgres ─┘
```

| Tâche | Script | Rôle |
|---|---|---|
| `bluesky` | `connecteurs/bluesky.py` | API Bluesky → topic Kafka `bluesky.veille.v1` |
| `postgres` | `connecteurs/postgres.py` | table PostgreSQL → même topic |
| `valider` | `consumers/validation/valider.py` | messages valides → fichiers JSON Lines dans MinIO (`raw`) ; invalides → DLQ et quarantaine |
| `silver` | `transformation/silver.py` | `raw` → un fichier Parquet propre et dédoublonné (`silver`) |

## Démarrer

1. Remplir `bluesky_project/.env` (non versionné) : `BSKY_HANDLE`, `BSKY_APP_PASSWORD`, `POSTGRES_PASSWORD`, `MINIO_PASSWORD` (8 caractères minimum), `AIRFLOW_PASSWORD`.
2. `cd bluesky_project && docker compose up -d`. L'image MinIO doit déjà être sur la machine : le compose ne la télécharge pas.
3. Au premier démarrage seulement : créer les topics (commandes ci-dessous), puis lancer chaque connecteur une fois avec une date de départ ([README des connecteurs](connecteurs/README.md)).

```bash
docker exec bluesky-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic bluesky.veille.v1 --partitions 3
docker exec bluesky-kafka kafka-topics --bootstrap-server localhost:9092 --create --topic bluesky.veille.v1.dlq --partitions 1 --config retention.ms=2592000000   # 30 jours
```

| Interface | Adresse |
|---|---|
| Airflow | http://127.0.0.1:8082 (utilisateur `veille`) |
| MinIO | http://127.0.0.1:9001 (utilisateur `veille`) |

Documentation détaillée : ouvrir `docs/site/architecture.html` dans un navigateur.

## Validation, DLQ et quarantaine

`valider.py` vérifie chaque message avec JSON Schema, plus deux règles écrites en Python :

| Niveau | Exemple de rejet |
|---|---|
| Structure | JSON illisible, champ obligatoire manquant |
| Types et formats | `id` en texte, 32 janvier, date sans fuseau |
| Règle métier | message daté dans le futur |
| Cohérence | type d'événement d'une autre source, `event_id` qui ne correspond pas au contenu |

Un message rejeté va dans le topic `bluesky.veille.v1.dlq` (30 jours) **et** dans le bucket MinIO `quarantine` (sans limite de temps), avec le message
d'origine, tous les motifs, la date et la version du validateur. Les autres messages continuent.

**Voir un rejet :** envoyer 5 messages piégés, puis les trier.

```bash
python bluesky_project/consumers/validation/envoyer_pieges.py
python bluesky_project/consumers/validation/valider.py        # 5 lus | 0 valides | 5 rejetés
```

**Rejouer :** corriger la règle dans `valider.py`, puis renvoyer la quarantaine du jour (date UTC) dans le topic d'origine.

```bash
python bluesky_project/consumers/validation/valider.py --rejouer 2027-01-02
python bluesky_project/consumers/validation/valider.py
```

Un message toujours invalide revient en quarantaine. Un message renvoyé deux fois ne crée pas de doublon dans `silver`.

## Monitoring et alertes

Le dashboard (onglet Monitoring) mesure ce qui est réellement arrivé dans MinIO, pas seulement si les scripts ont tourné.

| Alerte | Se déclenche quand |
|---|---|
| Aucune donnée fraîche | le message le plus récent a plus de 25 h (deux passages manqués) |
| Aucun nouveau message | 0 en 24 h |
| Trop de rejets | plus de 5 % en 24 h |
| Une tâche a échoué | après son dernier essai (`on_failure_callback` dans `airflow/dags/veille.py`) |

Chaque alerte affiche quoi faire, et disparaît quand le problème est réglé. Les seuils sont dans `consumers/dashboard/metriques.py`, les consignes
dans `consumers/dashboard/alertes.py`. Limite : les alertes s'affichent dans le dashboard, rien n'est envoyé à l'extérieur.

**Test du 02/01/2027 :** PostgreSQL coupé, DAG lancé → une alerte sur `postgres` après son 2ᵉ essai. PostgreSQL rallumé, Clear → DAG réussi, alerte disparue.

## Logs

Tous les scripts du DAG écrivent dans un seul fichier, `data/logs.jsonl` (non versionné), une ligne JSON par événement, grâce à `journal.py` :

```json
{"ts": "2027-01-02T12:06:53.788Z", "level": "INFO", "script": "valider.py", "lancement": "scheduled__…", "essai": "1", "event": "tri_termine", "message": "…", "lus": 1, "valides": 1, "rejetes": 0}
```

`lancement` est l'identifiant du lancement Airflow : il relie les lignes de toutes les tâches d'un même passage. Les logs se consultent dans l'onglet
Monitoring (filtres par niveau, script, lancement et texte). Les mots de passe sont masqués, et le contenu des messages n'est pas écrit.

## Idempotence

Relancer le DAG ne crée pas de doublon dans `silver`, la couche que lit le dashboard.

**Pourquoi :** `raw` garde tout ce qui arrive, répétitions comprises. `silver` est recalculé en entier à chaque lancement,
garde une seule ligne par message (sa version la plus récente) et remplace le fichier précédent.

**Test du 02/01/2027 :** un lancement complet réussi, puis un Clear de ses 4 tâches (à cette date, `archiver` à la place de `valider`).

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
