# Reprise — où on en est et marche à suivre

> **31/12/2026 — Bonus : onglet « Vue 3D » du dashboard** (Three.js, `bluesky_project/consumers/dashboard/ui/src/trois/`).
> Le pipeline en maquette d'architecte (`SceneMaquette.tsx`), style retenu par Yannis après essais ; les autres styles sont supprimés. Mode Direct ou Simulation.
> Cinq colonnes comme l'onglet Architecture, avec `archiver.py` et MinIO (une plaque = un fichier).
> Mode Direct testé avec des ticks rejoués ; reste à le voir pendant que `producer.py` écrit.

> **01/12/2026 — Schéma Kafka interactif : `Cours/mini_gotham_kafka.html`.** Pipeline fictif d'événements mondiaux
> (GDELT, ACLED, USGS, OpenSky, Bluesky → 3 brokers, 7 topics → 6 consumer groups), vues logique / physique,
> labos de panne (brokers, consumer, lag), fiches cliquables. Batch vs streaming retravaillé : le batch se définit
> par l'unité de travail (un lot fini), l'accumulation peut se faire chez la source (GDELT) ou chez soi (archivage).
> Questions ouvertes pour Yannis : RF 3 + min.insync 2 (combien de brokers avant refus d'écriture / de lecture ?),
> et OpenSky : lot ou événement ?

> **29/11/2026 — Révisions Kafka : `kafka_jeux/` créé.** Ouvrir `kafka_jeux/index.html` : 14 QCM (globaux, ciblés, labos, bonus), 147 questions,
> modes entraînement / examen, « Mes erreurs ». **+ 5 mini-jeux** (crash du consumer, acks, consumer group, partitionneur, listeners), fond blanc.
> Prochaine action : Yannis joue et relit (questions ou simulations fausses → les signaler), puis reprise du cours (étape 3 : connecteurs).

> **26/11/2026 — Projet de groupe Vélib', étape 3 (Kafka) faite** dans `~/paris-velib-pipeline` (clone du dépôt de SalmaTal), **poussée sur `main` le 26/11 (commit `dae4820`)**.
> Ajouté : `docker-compose.yml` (Kafka + création du topic + Kafka UI, ports réglables par `KAFKA_PORT` / `KAFKA_UI_PORT`),
> `kafka/producer.py`, `kafka/consumer.py`, `docs/03-kafka.md`, README à jour (collecte : 10 min).
> Testé sur 19092/18081 car `lab-kafka` (9092) et le `kafka-ui` du TP (8081) tournent. Prochaine action : prévenir le groupe, puis étape 4 (Airflow).

*Mis à jour le 16/11/2026. On quitte le VPS pour continuer dans **WSL sur le PC portable** ; le dépôt passe par GitHub.*

## 1. Le contexte en 30 secondes

- **Qui :** Yannis, dev fullstack en reconversion vers la data. Kafka, Airflow et Docker sont nouveaux pour lui.
- **Priorité absolue :** le module **Collecte & Ingestion** du M1 Data & IA (7 séances, à partir de la semaine du 23/11/2026).
  Les séances 1 et 2 (Kafka) ont lieu le même jour. Tout ce qui n'est pas dans le cours est un **bonus**.
- **Ce dépôt** (`data-ingestion-lab`) est le dépôt personnel d'apprentissage : notes de cours, feuille de route, labos.
  Le projet d'école précédent, `movie-pipeline` (TMDB → JSONL → Parquet → PostgreSQL → Hugging Face), est **terminé**.
- **Machine :** à partir de maintenant, on travaille dans **WSL sur le PC portable** (c'est la machine du TP).
  Le VPS reste disponible plus tard (bonus, ou pour comparer).

## 2. Ce qu'il y a dans ce dépôt

| Chemin | Contenu |
|---|---|
| `Cours/cours_collecte_ingestion.md` | Le support de cours intégral (référence pour les notions et les livrables) |
| `Cours/recap_preparation_kafka.md` | La préparation à Kafka déjà faite avec un autre agent. **S'arrête à « Partitions & clés ».** |
| `Cours/Carte apprentissage.html` | Carte interactive des notions vues et des boucles ouvertes |
| `Infra_learning/infra_roadmap.md` | **La feuille de route** : cours en priorité (étapes 1 à 6, séance par séance), bonus ensuite |
| `Infra_learning/infra_learning.md` | Journal des leçons infra (VPS : nginx-gateway, certbot, logs Docker, swap, RAM) |
| `CLAUDE.md` | Les consignes pour l'agent (façon d'apprendre, règles) |

## 3. Décisions déjà prises

- Le cours passe avant tout ; TMDB conteneurisé, Airflow sur le VPS, Celery, k3s et Spark sont en bonus.
- Nouveau dépôt pour le cours plutôt que `movie-pipeline` (projet fini, à garder propre).
- **16/11 : environnement du TP monté directement dans WSL** (et non d'abord sur le VPS puis dans WSL).
- Projet de groupe proposé : **Vélib' × météo** (à valider avec le groupe ; il aura son propre dépôt).
- Les **données TMDB** servent aux **labos Kafka**, pas au projet de groupe. Exemple prévu : publier les films avec
  `original_language` comme clé → hot partition (les films `en` sont majoritaires), puis avec `id` → répartition équilibrée.
  Il faudra relancer l'ingestion TMDB (clé dans un `.env`) ou commencer avec des messages écrits à la main.
- Idée à garder pour plus tard : TMDB a une clé d'API, de la pagination et `/movie/changes` (incrémental). Ça coche le livrable S3, que Vélib' ne coche pas. À discuter avec le groupe et le prof.

## 4. Le compose Kafka proposé (pas encore écrit dans `kafka/`)

Proposé le 16/11, **en attente de relecture et de feu vert** de Yannis avant d'être écrit dans `kafka/docker-compose.yml`.

Pourquoi l'exemple du cours (`cours_collecte_ingestion.md`, « Docker Compose, structure clé ») ne suffit pas tel quel :

1. **Le conteneur s'arrête au démarrage.** En KRaft, le broker est aussi controller (il gère les métadonnées : topics, partitions, leaders).
   Il lui faut `KAFKA_CONTROLLER_QUORUM_VOTERS`, `KAFKA_CONTROLLER_LISTENER_NAMES` et un `CLUSTER_ID`, sans lequel l'image Confluent refuse de démarrer.
2. **`KAFKA_ADVERTISED_LISTENERS`** est l'adresse que le broker renvoie aux clients. Le client se connecte, demande « où sont les leaders ? »,
   puis se reconnecte à l'adresse annoncée. Si elle est fausse : connexion initiale OK, puis timeout à la publication.
3. **Port :** `"9092:9092"` écoute sur toutes les interfaces. Sur le VPS, Docker contourne ufw. Dans WSL, c'est moins exposé,
   mais on garde le réflexe `127.0.0.1:9092:9092`.
4. **Mémoire :** l'image lance la JVM avec `-Xmx1G` par défaut. Avec `mem_limit: 1g`, le noyau tue le processus (`Exited (137)`).
   Il faut un heap plus petit que la limite.
5. **Un seul broker :** `__consumer_offsets` (offsets des consumer groups) a un facteur de réplication de 3 par défaut.
   Il faut le mettre à 1, sinon les consumer groups ne fonctionnent pas.

```yaml
services:
  kafka:
    image: confluentinc/cp-kafka:7.6.0       # même image que le cours
    container_name: lab-kafka
    mem_limit: 1g                            # borne la RAM prise à WSL
    environment:
      # --- KRaft : ce nœud est broker ET controller, sans ZooKeeper
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"   # fixe : le volume est formaté avec cet id
      # --- Listeners : 9092 pour les clients, 9093 pour le controller (interne)
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      # --- Un seul broker : réplication des topics internes à 1
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      # --- Heap JVM sous le mem_limit (défaut 1G → tué par le noyau)
      KAFKA_HEAP_OPTS: "-Xms256m -Xmx512m"
    ports:
      - "127.0.0.1:9092:9092"                # pas d'exposition réseau
    volumes:
      - kafka-data:/var/lib/kafka/data       # les messages survivent à un down/up

volumes:
  kafka-data:
```

**Question de vérification laissée en suspens :** avec `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092`, un script Python lancé
**hors Docker** avec `bootstrap.servers=localhost:9092` arriverait-il à publier ? Que se passerait-il exactement ?

## 4 bis. Parcours en baby steps (20/11) — avant de reprendre la question ci-dessus

Yannis n'avait pas les notions nécessaires à la question de la section 4. On les reprend une à une :

1. ✅ Client (producer / consumer = le programme qui se connecte au broker, comme `psycopg2` pour Postgres)
2. ✅ Partition (dossiers `topic-N/`, offsets propres à chaque partition, message = (partition, offset))
3. ✅ Cluster, réplique, leader/follower (le leader = rôle d'une réplique, une par partition ; `kafka-topics --describe`)
   + vus en chemin : nœud et `NODE_ID`, controller (rôle, mode combiné / séparé), `CLUSTER_ID` et `meta.properties`,
     métadonnées (`__cluster_metadata`, écrites par Kafka dans le volume), compose vs volume, un processus = plusieurs ports,
     un nœud = un conteneur = un volume, compose lu ligne par ligne (sauf les 3 lignes de réplication à 1, à détailler)
4. ✅ **Bootstrap** (vu en vrai dans les logs : `Connection to node -1` = l'adresse de bootstrap)
5. ✅ Adresse annoncée (`ADVERTISED_LISTENERS`) : vue en vrai au labo 7b
6. ✅ Où tourne le client (WSL ou conteneur, nom `kafka` connu seulement du réseau Docker) : vu avec la question de départ ;
   solution à deux listeners (interne Docker / externe WSL) annoncée, à mettre en place quand Airflow parlera à Kafka
7. ✅ Question de la section 4 : répondue juste (voir 22/11 ci-dessous)

**21/11 — passage à la pratique (Yannis saturé de théorie) :** `kafka/docker-compose.yml` écrit et lancé ;
volume inspecté (`meta.properties`, `__cluster_metadata-0`) ; topic `commandes` à 3 partitions créé ;
6 messages sans clé → **tous dans la partition 1** (sticky partitioner, ~16 Ko par partition) ;
`down`/`up` : les 6 messages sont toujours là. Contenu d'un dossier de partition lu fichier par fichier
(`.log`, `.index`, `.timeindex`, `.snapshot`, `leader-epoch-checkpoint`, `partition.metadata`), `kafka-dump-log`
(paquet de 6 messages, 163 octets = 61 d'en-tête + 6 × 17), segments (nom = premier offset, rétention par fichier entier).
**22/11 — labo 7 fait :** 7a `--replication-factor 2` → `InvalidReplicationFactorException … only 1 broker(s) are registered`,
topic non créé ; `__consumer_offsets` (50 partitions, RF 1) découvert dans `--list`. 7b `ADVERTISED_LISTENERS=b9:9092` →
`Error connecting to node b9:9092 (id: 1)` + `UnknownHostException` en boucle (bootstrap OK, étape 4 KO) ; compose remis à
`localhost:9092`, A–F intacts, G jamais écrit. Question de la section 4 : **répondue juste** (bootstrap OK, casse quand le client reçoit `kafka:9092`).
Précision donnée : `kafka-topics.sh` (cours, distribution Apache) = `kafka-topics` (image Confluent).
**22/11 — partitions & clés faits :** topic `velib` (clé `station_id` → ordre par station, murmur2 recalculé en Python = partitions observées), topic `velib-commune` (clé commune → 0 / 300 / 1100 : hot partition).
**22/11 — producer Python commencé :** `.venv` + `confluent-kafka` 2.16.2 ; `kafka/producer.py` (3 relevés, clé `station_id`, callback, options `--sans-flush` / `--crash`). Piège découvert : librdkafka hache en **CRC32** par défaut, Java en **murmur2** → même clé, autre partition ; corrigé avec `partitioner: murmur2_random`. Sans `flush()` : messages arrivés par chance, aucune callback ; `--crash` : perdus. Topic `velib` recréé propre.
**22/11 — `acks` vus en baby steps :** trajet ①→④, 0 / 1 / all, retry automatique + idempotence, Isr (« à jour » = `replica.lag.time.max.ms` 30 s), `unclean.leader.election.enable` (dispo vs intégrité → lien CAP), `min.insync.replicas` (prod : 3 répliques + acks=all + min.insync=2). Pas de labo (1 seul broker : 1 et all équivalents) → labo multi-nœuds en bonus.
**23/11 — enveloppe d'événement commencée :** enveloppe = convention (Kafka ne la lit pas), payload + métadonnées ; `event_id` sert à **reconnaître** les doublons (pas à les éviter) → UPSERT `ON CONFLICT (event_id)` côté consumer ; at-least-once + consumer idempotent = résultat exactly-once. UUID aléatoire ≠ déterministe : `sha256(source|station|last_reported)` recalculé depuis la source après un crash. Limite d'une API « photo » (relevé remplacé avant envoi = perdu). Rappel producer idempotent (`enable.idempotence`, désactivé par défaut dans confluent-kafka ; ne couvre pas un redémarrage).
**23/11 — enveloppe terminée :** `event_time` (heure de la borne ≠ heure Kafka ≠ heure de traitement ; calculs par tranche sur `event_time`), `version` (écrite en dur par le producer, lue par le consumer ; ajout = compatible 1.0→1.1, renommer/supprimer = cassant 2.0 ; déployer le consumer d'abord), `event_type`, `source`. `producer.py` modifié (enveloppe + `enable.idempotence`). Labo : 2 exécutions → offsets 6–8 et 9–11 avec les **mêmes `event_id`** (Kafka ne vérifie rien ; idempotence producer inopérante entre deux exécutions). Offsets 0–5 : anciens messages sans enveloppe, toujours là. Astuce lecture : sortie du console-consumer passée dans un `python3 -c` qui indente le JSON.
**23/11 — cours en direct :** nouvelle version du cours Gamma (lien `…d43ezij8ilqfuu7`) récupérée en texte brut dans `Cours/cours_collecte_ingestion_v2_2026-11-23.txt` (Playwright headless dans /tmp). Changements majeurs : séance 2 = 23/11, séances 5–6 = 18/12, séance 7 = 18/01 ; enveloppe déplacée en séance 3 avec `timestamp` + `schema_version` (plus d'`event_type`) ; Kafka+ZooKeeper+Airflow dans le TP S1 ; `linger.ms`/`batch.size` ajoutés.
**23/11 — TP séance 1 lancé :** fiche « Déployer une ingestion de données » → `tp1/docker-compose.yml` (Kafka 7.7.1 + Kafka UI + Airflow 2.10.5 standalone), copie de la fiche + 2 écarts (ports sur `127.0.0.1`, `mem_limit` + heap Kafka). `lab-kafka` arrêté (port 9092 en conflit ; volume `kafka_kafka-data` conservé). Deux listeners vus : 29092 (`kafka:29092`, clients dans Docker) / 9092 (`localhost:9092`, clients dans WSL) ; changer le port publié impose de changer aussi l'adresse annoncée. Les 3 services sont lancés (RAM : Kafka 320 Mo, UI 270 Mo, Airflow 1,3 Go). Reste : étapes 5 à 8 de la fiche, à faire par Yannis.
**23–24/11 — consumer en baby steps (théorie) :** `enable.idempotence` consolidé (protège contre la bibliothèque qui renvoie, pas contre la relance du script ; `producerId` + `sequence`) ; `confluent-kafka` = bibliothèque client (≠ `kafka-console-producer`, programme Java) ; `poll()` ; `group.id` ; `auto.offset.reset` (ne sert que sans position enregistrée) ; position en RAM vs commitée ; commit automatique (5 s, les deux risques) ; commit manuel : commit→traiter = at-most-once, traiter→commit = at-least-once, + UPSERT `event_id` = résultat exactly-once.
**24/11 — consumer Python + labo crash faits :** `kafka/consumer.py` (groupe `stockage`, `enable.auto.commit=False`, traiter → commit, UPSERT SQLite `kafka/releves.db`, messages sans `version` ignorés, option `--crash-avant-commit N`). Labo : crash après traitement de l'offset 7 → relance reprend à 7 → `DOUBLON` ; offsets 9–11 (doublons producer) → `DOUBLON` ; base = **3 lignes** pour 6 messages enveloppés. Prédiction juste. Rappel : activer le `.venv` (`source .venv/bin/activate`) dans chaque nouveau terminal. Environnement : `lab-kafka` relancé, Kafka du TP (`kafka`) arrêté.
**25/11 — consumer groups + lag :** labo `demo-groupes` lancé par l'agent (4 consumers `c1`–`c4`, groupe `demo`) : c4 à 0 partition ; 10 clés → 2/3/5 messages ; arrêt propre de c2 → rebalancing qui redistribue tout (c3 prend P1, c4 prend P2) ; nouveaux messages P1 lus par c3 sans relire l'ancien. Clé = choisie par message, regroupe ce qui doit rester ordonné ; sans clé variée, un seul consumer travaille. Lag = LOG-END-OFFSET − CURRENT-OFFSET (mesuré : `stockage` 0, `demo` 0). `*.db` ajouté au `.gitignore`.
**26–27/11 — trous séances 1-2 bouchés (7/7) :** ① couplage point à point N×M (30) vs Kafka N+M (11) ; ② Kafka (transport, rejeu par offset) vs Airflow (orchestration, backfill) ; ③ `--reset-offsets` (groupe arrêté, dans la rétention, consumer idempotent) ; ④ `linger.ms` / `batch.size` (débit vs latence) ; ⑤ formats String / JSON / Avro + Schema Registry (service HTTP à part, cache, id dans le message) ; ⑥ batch vs streaming vs micro-batch (`poll` = 1 message, `consume(500)` = paquet ; `poll(1.0)` = attente max, pas une période ; long polling Fetch) ; push / pull / événementiel = **une étiquette par liaison**, batch / streaming = **une étiquette pour le traitement** ; événementiel = la donnée passe par un broker (producer push → broker ← consumer pull) ; source externe = pull/push avant Kafka, son application = `produce()` direct ; double écriture base + Kafka → **pattern outbox** (+ CDC/Debezium en séance 3) ; architectures hybrides, **Lambda** (2 codebases) vs **Kappa** (1 codebase + rejeu, rétention longue, tiered storage transparent) ; ⑦ clé nulle : cours = round-robin, réalité = **sticky partitioner** (vu le 21/11 : 6 messages en P1), pas d'ordre garanti sans clé.
**27/11 — projet pratique « Bluesky × Kafka » lancé** (`bluesky_project/`) : flux public Bluesky Jetstream (WebSocket, ~440 évts/s, 65 % de likes, create/update/delete) préféré à Wikimedia (SSE, ~46/s). 9 milestones M0 → M8 qui couvrent toutes les notions Kafka (dont les labos optionnels et les 4 petits trous restants : RabbitMQ vs Kafka, ZooKeeper/KRaft, nommage de topic, transactions). Suivi : `bluesky_project/avancement.md` (journal) + `bluesky_project/docs/doc.html` (doc visuelle : architecture cliquable, frise, notions ; « ce qu'on va faire » puis « ce qu'on a fait »).
**28/11 — app en direct ajoutée au projet :** dashboard qui grandit à chaque milestone ; stack FastAPI (backend = consumer Kafka, groupe `dashboard`, pont WebSocket vers le navigateur) + React/Vite + Tailwind + ECharts ; panneaux Pouls, Salle des machines, Viralité, Hashtags, Langues, Alertes, Rejeu.
**28–30/11 — M0 (exploration Jetstream) terminé :** `explorer.py` (capture 30 s = 9 115 évts, analyse) ; structure en 3 étages, records ; décisions : clé `did`, `event_id = did + collection + rkey + rev` (un commit peut contenir plusieurs actions), `event_time = time_us`, payload complet (textes + pseudos gardés en local, suppressions plus tard). Mini-site `bluesky_project/docs/site/` (page API exploration). Test `cursor` reporté en M7. Vus en chemin : RabbitMQ vs Kafka, nombre de groupes vs partitions.
**04–05/12 — M1 : Bluesky est entré dans Kafka.** Kafka dédié `bluesky-kafka` (`bluesky_project/docker-compose.yml`, `127.0.0.1:9092`, auto-création désactivée ; `lab-kafka` **arrêté, pas supprimé** : `docker start lab-kafka` pour revenir, mais conflit de port 9092 avec `bluesky-kafka`). Topic `bluesky.jetstream.v1` créé (6 partitions, RF 1, 24 h, segments 1 h). `producer.py --duree 30` : 12 270 reçus = 12 270 livrés, 0 erreur, 0 non envoyé ; `kafka-get-offsets` : somme des 6 high watermarks = 12 270. Piège : `compose up` pendant le conflit de port → conteneur sans réseau → `--force-recreate`. Page `docs/site/cheminement.html` (étapes 1 à 8 faites). Règle « correction d'orthographe » activable (mémoire).
06–07/12 — A1 fait : `dashboard_consumer.py` (groupe `dashboard`, sans commit) relit les 12 270 messages ; labo 6 consumers = 1 partition chacun. Notions §6 (réplication) et Cheminement étape 9 ajoutés.

07–11/12 — A2 écrit, pas encore lancé : `bluesky_project/dashboard/api.py` (1 processus, thread Kafka + boucle asyncio, pont `call_soon_threadsafe`), relu ligne par ligne (décorateurs, asyncio/boucle, create_task, yield, Event, Queue ; démos /tmp/demo_loop.py et /tmp/deco.py). Page doc `docs/site/dashboard-api.html` (schéma relié, ordre d'exécution, carte du fichier, notions).

16/12 — **A2 validé** : fastapi 0.168.1 / uvicorn 0.58.0 installés ; 1 client WebSocket reçoit le JSON de 4 champs, toutes partitions ; 2 clients = mêmes messages, 1 seul consumer ; fermeture d'un client → `onglet fermé` ; Ctrl+C → `onglet fermé (0)`, `[kafka] consumer fermé`, arrêt propre.

17/12 — **A2 terminé** : route `GET /` + `dashboard/static/index.html` (WebSocket, compteur, 50 dernières lignes colorées par partition) ; 2 onglets identiques (7 653 reçus chacun), Ctrl+C → « déconnecté ».

17/12 — rangement : tout le groupe `dashboard` dans `bluesky_project/consumers/dashboard/` (`test-terminal.py` = ex-`dashboard_consumer.py`, `api.py`, `static/`) ; M2 ira dans `consumers/stockage/`. Cheminement : étape 10 = A2, `consumer.py` en 11.

18/12 — **M2 terminé** : `consumers/stockage/consumer.py` (groupe `g_stockage`, `enable.auto.commit=False`, écriture SQLite PUIS commit synchrone, `INSERT OR IGNORE` sur `event_id`, base `bluesky_project/data/bluesky.db`). Labo 1 : 1er passage `earliest` = 34 433 lus/insérés, 2e passage = 0 lu (reprise au commit) ; `--describe` lu (CURRENT / LOG-END / LAG, `__consumer_offsets`). Labo 2 `--crash-apres 100` : crash P0/16273, commit resté à 16273 → relu, `ignorés 1`, 1 seule ligne (48 045 = 34 433 + 13 612). Labo 3 `--commit-avant --crash-apres 100` : crash P0/18565, commit à 18566 → jamais relu, `ignorés 0`, absent en base (62 003 = 48 045 + 13 959 − 1) : perte silencieuse. Vus en chemin : `auto.commit=True` (minuteur 5 s → pertes ET doublons), `asynchronous` (plus de doublons, pas de perte), high watermark vs LOG-END. Doc : Cheminement étape 11 + modale, Notions §7e-7g.

19/12 — **M3 terminé** (lag + scaling), avec **Kafka UI** (`bluesky-kafka-ui`, http://127.0.0.1:8080, ajouté au `bluesky_project/docker-compose.yml`, `mem_limit 512m`) ; il a fallu un 2e listener `DOCKER://kafka:29092` sur `bluesky-kafka` (conteneur recréé, volume conservé). Topic : First Offset = low watermark, Next Offset = log-end ; la rétention 24 h a supprimé les messages > 24 h (P0 commence à 16 173) — ils restent en base. Lag : consumer arrêté + producer 30 s → Total lag 13 898 = livrés ; rattrapage 1 consumer ~110 msg/s (State EMPTY → STABLE, Consumer ID = id de membre donné par le broker, Host 172.21.0.1 = passerelle du réseau Docker). 3 consumers : 3 ID, 2 partitions chacun, ~195 msg/s (pas ×3 : SQLite un seul écrivain → goulot déplacé vers la destination ; solution = lots, M5). Base : 87 986 lignes, 0 doublon. Labo « kill -9 d'un des 3 consumers → rebalance après session.timeout » reporté à l'app React (A3).

19/12 — **Organiser ses topics** (discussion + page doc `docs/site/organiser-topics.html`, 3 animations pas à pas) : un topic = un type d'événement, pas une source ; pourquoi le cours veut 2 sources dans 1 topic (consumers indépendants des sources, enveloppe) ; cas réels ; plusieurs types dans un topic quand l'ordre compte ; routage brut → topics par type (M4) ; une partition = (topic, numéro) ; bronze/argent/or ; ELT vs ETL (« le collecteur reste bête ») ; ordre (garder la clé à chaque maillon) ; piège : un like lisible à 2 endroits. Site refait en style « pâte à modeler » (`theme.css`), pages M2 et M3. Sources Guardian + GDELT notées pour un projet ultérieur. Kafka arrêté (exit 143) au 19/12 : `cd bluesky_project && docker compose up -d`.

19/12 — **A3 démarré : l'interface React** (décision : UI temps réel maintenant, améliorée à chaque étape ; **tout le cours sur Bluesky d'abord, Vélib' à la fin** ; style coloré et lisible, PAS « pâte à modeler »). Node v26.15.1 via nvm. Backend `consumers/dashboard/live.py` (groupe `dashboard-live`, port 8001) : agrège et envoie 1 « tick » JSON/s (msg/s, types, partitions, derniers événements, lag de `g_stockage` mesuré par AdminClient + watermarks toutes les 2 s). Front `consumers/dashboard/ui/` (Vite 8 + React 19 + Tailwind 4 + ECharts 6, `127.0.0.1:5173`, proxy `/ws` → 8001) : panneaux Pouls, Types, Partitions, Salle des machines, Flux. Testé : 262 msg/s, lag 3 044 (EMPTY).

20–24/12 — **live.py compris de bout en bout** (verbalisé par Yannis) : AdminClient (client d'administration, ne lit aucun message), `mesurer_lag(admin)` réécrit lisible et **sans consumer** (`list_consumer_group_offsets` + `list_offsets` earliest/latest), nombre de partitions **demandé au broker** (`compter_partitions`, plus de `NB_PARTITIONS` en dur, `stats.fixer_partitions`) ; classe `Stats` étape par étape (propriétés « total » gardées vs « fenetre » remises à 0, `Counter`, copie `dict()/list()`), verrou (2 threads, 1 objet ; `with` = acquire/release), processus ⊃ threads ⊃ tâches, `await asyncio.sleep` vs `time.sleep`. Doc `live.html` : sections « 3 bis · processus et threads » (cadres + chronologie pas à pas) et « 4 bis · propriétés de stats » (lignes remises à 0 en bleu). Reste à lire : l'envoi (202-206) et `connexion(ws)` (223-235).

24/12 — **Réseau Thales (Zscaler)** : l'API REST Bluesky (`public.api.bsky.app`, `bsky.social`) est **bloquée par politique** (403 « Social Networking category ») ; Jetstream passe. Certificats Thales installés dans WSL (détail dans `Infra_learning/infra_learning.md`). → Connecteur REST `searchPosts` à faire **depuis une autre machine** (ou le VPS). Questions en suspens : compte Bluesky + *app password* ?

25/12 — **Reprise sur le Mac** (Docker Desktop, `.venv` Python 3.15, topic recréé, 12 336 messages ; `bluesky_project/data/` et `.env` pas encore créés). API REST Bluesky joignable depuis le Mac : `searchPosts` répond sur `api.bsky.app` sans compte, mais la page 2 (avec `cursor`) → 403 : compte + *app password* à prévoir. **Onglet « Architecture » ajouté au dashboard** (http://127.0.0.1:5173/#architecture) : schéma du pipeline avec uniquement des valeurs mesurées, ou marquées « déduit » (producer, Jetstream) ; gris = on ne sait pas. `live.py` a un 2e thread `surveiller()` (broker, lag, lignes SQLite, débits, `mesure_age`). Testé sur un Kafka temporaire : `kill -9` des consumers, arrêt et relance du broker. Leçon : après un redémarrage du broker, l'ancien `AdminClient` ne reprend pas les demandes sur le groupe → en recréer un. **Yannis doit encore relire `live.py`.** Métriques publiées par le producer : à faire en séance 6 (monitoring).

25/12 (suite) — **Compte Bluesky prêt**, identifiants dans `bluesky_project/.env` (ignoré par Git). Testé via `https://bsky.social/xrpc/` : `createSession` → 200, puis 3 pages de `searchPosts` avec `cursor` → 200 (sans compte, la page 2 répondait 403). Constats pour le connecteur : `createSession` est limité à **10 par 24 h** (en-têtes `ratelimit-*`) → garder et renouveler le jeton (`accessJwt`, 120 min), ne pas se reconnecter à chaque lancement ; `searchPosts` : 3 000 requêtes / 5 min ; une page peut être incomplète (4 posts pour `limit=5`) alors qu'il reste un `cursor` → s'arrêter sur l'absence de `cursor`, pas sur une page courte. En cours : `BaseConnector`.

26/12 — **Connecteur `searchPosts`, étapes 1 à 3 sur 5** (`bluesky_project/connecteurs/recherche.py <mot> <date UTC>`) : recherche, envoi dans `bluesky.veille.v1`, pagination par curseur jusqu'à la date donnée à la main (paramètre `since`). Testé : 5 pages, 472 posts, 0 doublon. Le curseur Bluesky = date + did + id du post, encodé en base64. Vu en vrai : `flush()` qui abandonne (0 livré) après une sortie de veille du Mac ; trou entre deux lancements avec `limit=10`. Constat pour la suite : l'ordre de l'API ne suit pas exactement `indexedAt` (8 inversions sur 472). 

27/12 — **Étape 4 écrite** : `recherche.py <mot>` lit et note sa date (watermark) dans `bluesky_project/data/etat_recherche.json` (ignoré par Git), écrite en dernier, après `flush()` et contrôle des livraisons. Marge de 1 h à la reprise (posts indexés jusqu'à 31 min après leur publication). Étape 3 comprise et lancée par Yannis (135 posts, trou comblé, 10 doublons). Lancée par Yannis : 38 posts avec la date, puis 11 sans la date (relus à cause de la marge). **Étape 5 commencée** : `connecteurs/base.py` (`BaseConnector` : `run()`, état) et `connecteurs/bluesky.py` (`extract()`, `to_event()`), mêmes 202 messages que `recherche.py` au test ; `recherche.py` renommé `recherche_legacy.py`, gardé pour comparer. État dans `data/etat_connecteurs.json`. Classes comprises, `bluesky.py` lancé par Yannis (38 reçus, 38 livrés). `connecteurs/reseau.py` ajouté : reprise sur 408/429/5xx et coupures, `Retry-After`, backoff exponentiel + jitter. 

29/12 — `reseau.py` relu et compris. **11 tests unitaires** (`python -m pytest bluesky_project`) dans `bluesky_project/tests/connecteurs/` : `to_event()`, `extract()`, `run()` ; 4 bugs introduits exprès sur une copie, tous détectés. README du connecteur écrit (`bluesky_project/connecteurs/README.md`). **Prochaine action :** relire le README, puis notions du cours restantes en séance 3 : OAuth2 client credentials, pagination par en-tête `Link`.

30/12 — Livrable S3 commité (`fe3739e`). Dashboard, onglet Architecture : ajout de `bluesky.py` et du topic `bluesky.veille.v1` (mesure dans `live.py`, au repos entre deux lancements). `bluesky.jetstream.v1` est vide : rétention de 24 h ; SQLite garde les 152 269 lignes. OAuth2 et en-tête `Link` reportés à la fin (choix de Yannis). **Prochaine action :** séance 4, deuxième connecteur (base PostgreSQL conseillée), question posée : une ligne supprimée est-elle vue par `WHERE updated_at > …` ?

31/12 — Dashboard : colonnes, consumer groups et partitions, bouton « Voir les détails », vignette de rebalance (non commité). **Séance 4 commencée :** PostgreSQL dans le compose (`bluesky-postgres`, `127.0.0.1:5432`, 256 Mo, `POSTGRES_PASSWORD` dans `bluesky_project/.env`), table `mentions` (`bluesky_project/postgres/01_mentions.sql`), connecteur `bluesky_project/connecteurs/postgres.py` vers `bluesky.veille.v1`. Testé sur une base et un topic temporaires : seules les lignes nouvelles ou modifiées partent ; une ligne supprimée n'est pas vue. À installer : `pip install sqlalchemy psycopg2-binary`. Premier lancement réel fait (3 messages). Schéma du dashboard : cases PostgreSQL (lignes comptées par `live.py`) et `postgres.py` (reconnu par le champ `source` des nouveaux messages). Livrable vérifié en vrai par Yannis (insertion, `DELETE` non vu, soft delete vu). Ajoutés : colonne `deleted_at` + `event_type` `mention.supprimee`, marge de 5 min (transactions lentes) : chaque relance renvoie donc au moins la dernière ligne, à dédoublonner par `event_id`. Pièges du watermark vus (dates identiques et transaction lente : en théorie seulement). Polling vs CDC vu (théorie). Doc à jour : `connecteurs/README.md`, Notions §5 et §8e, Architecture animée, Cheminement, `avancement.md`, `infra_learning.md`. **Bonus :** partie « Anatomie » du site (`bluesky_project/docs/site/anatomie.html`, 6 machines animées, simulation) ; à valider par Yannis avant de la brancher sur les vraies mesures de `live.py`. **MinIO fait :** `bluesky-minio` dans le compose, `consumers/archive/archiver.py` (groupe `g_archive`) archive `bluesky.veille.v1` en JSON Lines ; premier lancement réel par Yannis : 688 messages, lag 0 ; contenu des fichiers lisible dans le dashboard. Tout le travail de la séance 4 est non commité. OAuth2 et en-tête `Link` toujours à faire à la fin.

01/01/2027 — **Séance 4 terminée** : formats CSV / JSON Lines / Parquet, architecture médaillon, table / vue / vue matérialisée (théorie). Prévu avec Airflow : `bluesky.py` et `postgres.py` en parallèle → `archiver.py` → couche silver en Parquet dans MinIO.

**Séance 5 commencée :** Airflow 3.4.1 dans le compose (`bluesky-airflow`, `127.0.0.1:8082`, utilisateur `veille`, `AIRFLOW_PASSWORD` dans `.env`), DAG `essai` puis DAG `veille` (`bluesky` et `postgres` en parallèle → `archiver`). Premier lancement réel par Yannis le 01/01 : 130 messages, 3 tâches réussies, 2e fichier dans MinIO. Adresses des scripts réglables (`KAFKA_ADRESSE`, `POSTGRES_ADRESSE`, `MINIO_URL`). Dashboard : halo vert quand des données passent.

**Panne volontaire faite par Yannis** (PostgreSQL coupé) : nouvel essai, `upstream_failed`, puis Clear des 2 tâches en échec. **Couche silver :** `bluesky_project/transformation/silver.py` (4e tâche du DAG, 3 tests, `pip install pyarrow`), affichée dans l'onglet « Veille » du dashboard. La mention 1, effacée par `DELETE`, y est encore visible : suppression invisible.

**Horaire actif :** DAG `veille` à 8 h et 20 h (Paris), à partir du 02/01.

02/01/2027 — **Séance 5 terminée** : essais réglés par tâche, Clear sans doublon prouvé (`bluesky_project/README.md`), reste de la théorie vu (séances 5 à 7, OAuth2, en-tête `Link`).

02/01/2027 — **Séance 7** : `consumers/validation/valider.py` remplace `archiver.py` (supprimé, encore dans Git) : il trie et dépose lui-même les messages valides dans `raw`. DAG : `[bluesky, postgres] >> valider >> silver`. Un seul topic en plus, la DLQ `bluesky.veille.v1.dlq` ; bucket `quarantine`, rejeu. Testé avec 5 messages piégés. Visible dans l'onglet Architecture.

Premier passage automatique réussi le 02/01 à 8 h (32 messages, 0 rejet). **Séance 6 commencée :** onglet Monitoring (fraîcheur, volume, latence, taux de rejet), calculs dans `consumers/dashboard/metriques.py`. Dashboard : menu déroulant.

Alertes faites : `consumers/dashboard/alertes.py` + callbacks du DAG (`data/alertes.jsonl`), bandeau sur toutes les pages, runbook dans Monitoring. Testé avec PostgreSQL coupé.

Logs JSON : `journal.py` → `data/logs.jsonl`, consultables dans Monitoring. **Les 7 séances du cours sont faites.**

Prochaine action : révisions QCM (`kafka_jeux/` ne couvre que Kafka), puis le même modèle sur le projet de groupe Vélib' (étape 4, Airflow). *Notes plus anciennes (avant les séances 3-4) :* sur une nouvelle machine : `git pull`, recréer le `.venv` (`confluent-kafka`, `fastapi`, `uvicorn`, `websockets`), `cd bluesky_project && docker compose up -d`, recréer le topic `bluesky.jetstream.v1` (6 partitions) si le volume est neuf, `npm install` dans `consumers/dashboard/ui`. Puis le connecteur `searchPosts` (BaseConnector + checkpoint par page, watermark `>=` + dédup `event_id`, topic `bluesky.veille.v1`, panneau « Veille »). En option ensuite : courbe du lag dans notre dashboard (panneau « Salle des machines »). Variante `enable.auto.commit=True` + `kill -9` non faite (optionnelle, théorie vue). React (A3) en bonus. Labo bonus noté : 3 brokers sur une machine (réplication, ISR, élection de leader, `min.insync.replicas`). Quiz séances 1-2 et séance 3 (connecteurs) en parallèle selon le calendrier.