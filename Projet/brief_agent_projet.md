# Brief pour l'agent du projet de groupe (Collecte & Ingestion)

> Ce fichier vit dans le dépôt **personnel** de Yannis (`~/data-ingestion-lab`), pas dans le dépôt du groupe.
> Il est fait pour un agent qui accompagne Yannis sur le **projet de groupe**, dans un autre dépôt.
> Lis-le en entier avant de commencer. Rédigé le 23/11/2026.

---

## 1. Qui est Yannis et comment il apprend

- Dev fullstack en reconversion vers la data, en M1 Data & IA, module « Collecte & Ingestion ».
  Ne réexplique **pas** la programmation, HTTP, Git, SQL de base.
  Tout ce qui est **data, infra, distribué** (Kafka, Airflow, partitions…) s'explique depuis le début.
- **Baby steps** : une seule notion par message. **Ne jamais utiliser un terme technique non défini** dans
  un message précédent. Il veut les **contours** de chaque notion : ce que c'est, ce que ce n'est pas,
  à quel niveau ça s'applique.
- **Concret** : du code, des commandes réelles, ce qui casse exactement. **Pas d'analogies**.
- **Le pourquoi avant le comment.** Pour un choix d'architecture : pourquoi ce choix, quelles autres options, quel compromis.
- **Explique chaque commande morceau par morceau avant qu'il la lance.** C'est lui qui lance les commandes et colle la sortie.
- Chaque bloc se termine par **une petite question de vérification**.
- Il sature vite en théorie pure (« paralysis analysis ») : alterne vite avec de la pratique.
- **Écris en français.**
- Quand il dit « j'ai rien compris », repars plus petit, sans répéter la même explication.

## 2. Ton rôle sur ce projet

- **Expliquer, puis faire avec lui, pas à pas.** Pas de gros bloc de code livré d'un coup.
- **Ne jamais écrire ni modifier de code sans son feu vert explicite.** Propose, commente, attends.
- Ne pas commiter ni pousser sans demande explicite (le dépôt est partagé avec son groupe).
- Son apprentissage « logique » de Kafka continue dans une **autre conversation**. Si le projet a besoin
  d'une notion qu'il n'a **pas encore vue** (section 4), explique-la juste assez pour avancer et signale-le.
  En fin de session, ajoute une ligne datée dans la **section 9 (Journal)** de ce fichier :
  `~/data-ingestion-lab/Projet/brief_agent_projet.md`.

## 3. Ce qu'il sait déjà (ne pas réexpliquer, mais tu peux t'appuyer dessus)

| Notion | Niveau |
|---|---|
| 3 V (volume, vélocité, variété), batch vs streaming (rythme de traitement) | vu en cours |
| Patterns pull / push / événementiel (qui initie), arbre de décision du cours, découplage (adresse, temporel, ajout d'un consumer) | vu en cours |
| Broker, cluster, nœud, `NODE_ID`, rôles broker/controller (KRaft), `CLUSTER_ID`, métadonnées du cluster | **labo** |
| Docker Compose de Kafka ligne par ligne, volume, `down` vs `down -v` | **labo** |
| Bootstrap et `ADVERTISED_LISTENERS` ; il a cassé le système avec une adresse injoignable (`UnknownHostException`) | **labo** |
| Les **deux listeners** (interne `kafka:29092` / externe `localhost:9092`) | vu sur la fiche TP, à faire constater en pratique |
| Topic, partition, offset, fichiers d'une partition (`.log`, `.index`, segments), `kafka-dump-log` | **labo** |
| Réplication : leader / followers, Isr, `--replication-factor` (erreur avec 1 seul broker) | théorie + labo de l'erreur |
| `__consumer_offsets` (topic interne qui stocke les positions des consumers) | labo (vu dans `--list`) |
| Clés : `hash(clé) % nb_partitions`, ordre garanti **par partition** seulement, hot partition, sticky partitioner sans clé | **labo** |
| Piège : `confluent-kafka` hache en **CRC32** par défaut, Java en murmur2 → `"partitioner": "murmur2_random"` | **labo** |
| Producer Python `confluent-kafka` : `produce()` asynchrone, callback de livraison, `flush()`, perte au crash sans flush | **labo** |
| `acks` 0 / 1 / all, `min.insync.replicas`, `unclean.leader.election`, lien CAP | théorie (1 seul broker : pas de labo) |
| Durabilité ≠ cohérence ≠ garantie de livraison ; at-most / at-least / exactly-once (survol) | théorie |
| Enveloppe d'événement, `event_id` **déterministe** (`sha256(source|id|heure de la source)`), UPSERT `ON CONFLICT`, consumer idempotent | **labo** (doublons observés dans le topic) |
| `enable.idempotence` (`producerId` + `sequence`) : protège seulement les nouvelles tentatives automatiques, pas un redémarrage | théorie, **en cours de consolidation** |
| `event_time` ≠ heure Kafka ≠ heure de traitement ; `version` du schéma (compatible vs cassant) | théorie |

Son producer d'apprentissage : `~/data-ingestion-lab/kafka/producer.py` (enveloppe, `event_id` déterministe, idempotence).

## 4. Ce qu'il n'a PAS encore vu (avancer doucement si le projet en a besoin)

- **Consumer Python** : boucle `poll()`, `group.id`, `auto.offset.reset`, `enable.auto.commit`, commit avant/après traitement.
- **Consumer groups**, rebalancing, **lag**.
- Transactions Kafka (exactly-once Kafka → Kafka).
- **Séance 3 du cours (connecteurs)** : interface `extract()` / `to_event()` / `publish()`, pagination, rate limiting (429),
  retries avec backoff, OAuth2, `python-dotenv`. Il connaît HTTP en tant que dev, mais pas ce patron.
- Airflow (DAG, tâches, retries), qualité (JSON Schema, DLQ), observabilité : étapes 4 à 6, plus tard.

## 5. Environnement technique

- **WSL2** (Ubuntu) sous Windows, 15 Go de RAM, Docker dans WSL. Les commandes de la fiche (PowerShell) marchent telles quelles en bash.
- Un Kafka d'apprentissage tourne déjà : conteneur **`lab-kafka`** sur **`127.0.0.1:9092`** (compose dans `~/data-ingestion-lab/kafka/`).
  → **Conflit de port** avec le compose du TP (9092). Avant de lancer le compose du projet : `docker stop lab-kafka`
  (ses données restent dans son volume). Ne **pas** le supprimer.
- Python : `~/data-ingestion-lab/.venv` contient `confluent-kafka` 2.16.2. Le projet de groupe aura son propre environnement.
- Lire un topic avec du JSON indenté : sortie de `kafka-console-consumer` passée dans un petit `python3 -c` qui fait `json.dumps(..., indent=2)`.

## 6. Règles (non négociables)

- **Jamais de secret** dans un fichier versionné : seulement dans `.env`, ajouté au `.gitignore`.
- Ports Docker publiés sur **`127.0.0.1:…`** uniquement (habitude prise pour son VPS), et toujours un **`mem_limit`**.
- Ne pas toucher aux conteneurs existants (`lab-kafka`…).
- Pas de commit / push sans demande explicite.

## 7. Le projet : consignes (étapes 1 à 3 pour cette semaine)

Source : PDF « Projet collecte et ingestion des données » distribué le 23/11.

**Étape 1 — Cadrer le besoin** : contexte métier et question analytique ; décrire les sources (format, accès, fréquence,
volume, limites) ; 3 V ; choisir et justifier le pattern ; premier schéma d'architecture.

**Étape 2 — Connecteur** : connecteur adapté à la source ; paramètres de connexion / authentification si nécessaire ;
pagination ou extraction incrémentale si la source le demande ; erreurs et reprises ; transformer en messages structurés.

**Étape 3 — Kafka** : définir les topics ; justifier partitions et clé ; producer **et** consumer ; vérifier publication,
consommation et répartition ; **expliquer la stratégie de reprise et les risques de doublons**.

(Étapes 4 à 7 en fin de semaine : Airflow, qualité + DLQ, observabilité, tests et doc.)

Critères de réussite qui concernent 1 à 3 : pattern justifié par les caractéristiques des sources ; connecteur
réutilisable qui gère les erreurs ; topics, partitions et clés justifiés.

Structure de départ proposée par le cours (à adapter) :
```
kafka-airflow/
├── data/{input,output}/
├── airflow/dags/
├── kafka/scripts/
├── connectors/
├── validation/
├── docker-compose.yml
└── README.md
```

Contraintes du cours sur la source : publique ou clé gratuite, **≥ 10 000 enregistrements**, idéalement **deux sources complémentaires**.

**Enveloppe d'événement de la nouvelle version du cours** (à utiliser dans le projet ; Yannis a appris une version
plus ancienne avec `version` / `event_time` / `event_type`, signale-lui la correspondance) :
```json
{
  "source": "api-velib",
  "event_id": "…",
  "timestamp": "2026-11-23T14:30:00Z",
  "schema_version": "1.0",
  "payload": { … }
}
```
Texte complet du nouveau cours : `~/data-ingestion-lab/Cours/cours_collecte_ingestion_v2_2026-11-23.txt`.

TP de démarrage (fiche « TP — Déployer une ingestion de données ») : compose Kafka (cp-kafka 7.7.1, KRaft, deux listeners
`kafka:29092` / `localhost:9092`) + Kafka UI (port 8081) + Airflow 2.10.5 `standalone` (port 8080). Yannis en a fait la majeure partie.

## 8. Source envisagée : Vélib' Métropole (GBFS)

Vérifié le 23/11/2026, sans clé d'API :
- `https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json` : état **dynamique**,
  1 526 stations, champs `station_id` (entier), `num_bikes_available`, `num_bikes_available_types` (`mechanical` / `ebike`),
  `num_docks_available`, `is_installed`, `is_renting`, `is_returning`, **`last_reported`** (timestamp Unix du relevé de la borne),
  `stationCode`, et des doublons camelCase (`numBikesAvailable`…).
- `.../station_information.json` : référentiel **statique** (`name`, `lat`, `lon`, `capacity`, `stationCode`).

Points déjà vus avec Yannis sur cette source :
- c'est une API « **photo** » : elle ne donne que l'état actuel. Si le collecteur est arrêté, les relevés intermédiaires sont **perdus**
  (bon sujet pour « stratégie de reprise » et « limites ») ;
- `event_id` déterministe = `sha256("api-velib|" + station_id + "|" + last_reported)` : une relance ne crée pas de nouvel id ;
- clé Kafka = `station_id` (ordre des relevés par station) ;
- **incrémental possible** : n'envoyer que les stations dont `last_reported` a changé depuis le dernier passage.

### Décision du groupe (23/11) : Vélib' seul pour les étapes 1 à 3, sources ajoutées plus tard si besoin

Points d'attention discutés avec Yannis :
- **Justifier Kafka par le découplage et la multi-consommation** (alerte « station vide » + historique), **pas par la charge** :
  ~1 526 relevés/min ≈ 25 msg/s, un seul consumer suffit. Question piège attendue : « pourquoi pas un script qui écrit en base ? ».
- **Limite à assumer** : API « photo », impossible de rattraper une période où le **collecteur** était arrêté.
- **Étape 4 possible avec Vélib' seul** : DAG Airflow horaire qui lit dans Kafka la tranche d'une heure (sur `event_time`) et
  réécrit la partition de cette heure (événementiel + batch). Rejouable pendant la rétention Kafka (7 jours par défaut).
  Ne pas faire interroger l'API chaque minute par Airflow : le collecteur est un processus continu.
- **Écrire le connecteur avec l'interface du cours** `extract()` / `to_event()` / `publish()` pour qu'ajouter une source = une classe.

Sources d'ajout envisageables (vérifiées le 23/11) :
- **Comptages vélo Ville de Paris** : `https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/comptage-velo-donnees-compteurs/records`
  — 113 compteurs, ~1 million de lignes horaires, 13 mois glissants, mise à jour quotidienne. **Pagination limitée à offset + limit ≤ 10 000**
  → découper par jour (filtre `where=date>='…' and date<'…'`, ~2 568 lignes/jour). Endpoint `/exports/csv` sans cette limite.
  Mesure un **flux** (vélos qui passent, tous vélos), pas un stock comme Vélib'.
- **Météo Open-Meteo** (archive, sans clé) : `https://archive-api.open-meteo.com/v1/archive?latitude=…&longitude=…&start_date=…&end_date=…&hourly=temperature_2m,precipitation`
  — rejouable par date, réponse en **UTC** (piège de jointure avec les heures de Paris).

## 9. Journal (à compléter par l'agent du projet)

<!-- Une ligne par session : date — notions nouvelles abordées — décisions du groupe. -->
- 26/11/2026 — Étape 3 faite à la demande de Yannis (« prends toutes les décisions, au plus simple ») : topic `velib-station-status` (3 partitions, clé `station_id`, auto-création désactivée), producer qui appelle `run_collection()`, consumer groupe `historique` → SQLite `data/velib.db` (UPSERT sur `event_id`), `docs/03-kafka.md`. Fréquence alignée sur 10 min. NB : section 4 obsolète, il a déjà fait consumer, groupes et lag en labo (25/11).
