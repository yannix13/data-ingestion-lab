# Projet Bluesky × Kafka : avancement

Projet d'entraînement personnel : faire passer le flux public de Bluesky (**Jetstream**) dans Kafka
pour pratiquer en vrai les notions des séances 1-2 (et un peu au-delà).

- Doc visuelle : [`doc.html`](doc.html) (à ouvrir dans le navigateur). Chaque milestone y est d'abord décrite
  (« ce qu'on va faire »), puis complétée (« ce qu'on a fait »).
- Ce fichier-ci : le journal, une entrée datée à chaque avancement.
- **L'app** : un dashboard en direct qui grandit à chaque milestone. Stack : **FastAPI** (backend = un consumer Kafka de plus,
  pont vers le navigateur en WebSocket) + **React / Vite** + **Tailwind** + **ECharts**. Règle : toute l'intelligence reste
  dans Kafka et ses consumers, le front n'est qu'un écran.

## Milestones

| # | Milestone | Notions pratiquées | Côté app | Statut |
|---|---|---|---|---|
| M0 | Explorer l'API Jetstream | 3 V, variété, structure d'un événement, choix de la clé | champs utiles aux panneaux | ✅ fait (30/11) |
| M1 | Faire entrer Bluesky dans Kafka | push → Kafka, nommage de topic, clé `did`, enveloppe, `event_id` | socle FastAPI + React, panneau Pouls du réseau | ⚪ à venir |
| M2 | Consumer de stockage idempotent | commit manuel, at-least-once, UPSERT, `kill -9`, `auto.commit` | Salle des machines v1 (offsets) | ⚪ à venir |
| M3 | Lag et scaling | lag, consumer groups, rebalancing, consumer inactif | Salle des machines v2 (lag, rebalancing) | ⚪ à venir |
| M4 | Plusieurs groupes : stats et alertes | découplage, consumer qui est aussi producer (topic dérivé) | Viralité, Hashtags, Langues, Alertes | ⚪ à venir |
| M5 | Performance | `linger.ms`, `batch.size`, micro-batch (`consume` + `executemany`) | débits et taille des paquets | ⚪ à venir |
| M6 | Robustesse | DLQ, message empoisonné, versioning 1.0 → 1.1 | compteur DLQ | ⚪ à venir |
| M7 | Rejeu et reprise | `--reset-offsets` (Kappa), `cursor` Jetstream, `event_time` vs heure Kafka | bouton « revoir la dernière heure » | ⚪ à venir |
| M8 | Bonus | compaction et tombstones (les `delete`), Avro + Schema Registry, transactions | — | ⚪ à venir |

## Journal

### 27/11 : projet lancé

- **Source choisie : Bluesky Jetstream** (`wss://jetstream2.us-east.bsky.network/subscribe`), WebSocket public sans clé.
  Comparé à Wikimedia EventStreams (SSE, ~46 événements/s), jugé plus parlant.
- **Premières mesures (10 s de flux)** : 4 374 événements, soit ~440/s.
  - Par collection : `like` 2 848 · `post` 469 · `repost` 438 · `follow` 385 · `fm.teal.feed.play` 99 · `block` 22.
  - Par opération : `create` 4 243 · `delete` 88 · `update` 26.
- ~~Règle : on ne stocke pas le texte des posts~~ → remplacée le 30/11 (voir plus bas).
- **Ajout de M0 (exploration)** à la demande de Yannis : regarder la structure réelle des données avant de choisir clé,
  enveloppe et `event_id`.
- Prochaine action : détailler M0 et obtenir le feu vert pour le script d'exploration.

### 28/11 : ajout d'une app en direct

- Idée de Yannis : une app « stylée » branchée sur Kafka pour voir le flux en live et tirer le maximum de Kafka.
- Point clé : un navigateur ne parle pas le protocole Kafka → un **backend pont** (FastAPI) est un consumer de plus,
  qui pousse vers le navigateur en WebSocket.
- Stack validée : FastAPI + React / Vite (React = librairie d'interface, Vite = outil de build et serveur de dev) + Tailwind + ECharts.
- Panneaux prévus : Pouls du réseau, Salle des machines (partitions, lag, rebalancing, DLQ), Viralité (fenêtres temporelles),
  Hashtags, Langues, Alertes, mode Rejeu. Répartis dans les milestones (colonne « Côté app »).
- Prochaine action : M0 (exploration), feu vert à demander.

### 28/11 : M0 — script d'exploration écrit

- `websockets` installé dans le `.venv` ; `bluesky_project/data/` ajouté au `.gitignore`.
- `explorer.py` écrit (pas encore lancé) : `capture 30` → `data/capture.jsonl` ; `analyser` → 9 sections
  (volume, kinds, collection × opération, structure, champs optionnels, clé did vs collection, unicité pour l'event_id,
  langues / hashtags / likes pour l'app, horloges createdAt vs time_us) ; `cursor` → test de rejeu côté source.
- Prochaine action : Yannis lit le script, puis on lance les 3 commandes.

### 29/11 : mini-site de doc lancé

- `site/` : `style.css` commun + `api-exploration.html` (fond blanc, navbar fine, menu « Pages »). Contenu décidé par Yannis, page par page.
- Page API exploration : source, volume, anatomie en 3 étages (did/time_us/kind → commit → record), les 3 kind, collections × opérations, rkey/rev/cid, pièges (delete sans record, unlike avec état), décisions.
- Reste de M0 : `record` collection par collection, lecture de la sortie de `analyser` (clé, event_id).
- Ajout : boutons `{ }` → modales avec 13 exemples réels (`site/exemples.js`, généré depuis `data/exemples.json`, did pseudonymisés en compte-A…, textes masqués, liens remplacés), champs importants surlignés.
- Vus en chemin : like et follow (record), `plc` / annuaire PLC (ajouté au site), « un delete est une indication, Kafka n'efface rien » + état de départ (ajouté au site), Debezium / WAL / polling vs CDC / connecteur vs producer (**à noter plus tard**, page « Notions » à créer ?).

### 30/11 : décision « on garde tout »

- **Décision de Yannis** : stocker **tout**, textes des posts et pseudos compris, pour faire un maximum de data et de ML (apprentissage perso,
  rien ne sort de sa machine). **Pas de gestion des suppressions pour l'instant** : on verra à la fin (droit à l'effacement, RGPD).
- Garde-fous : données uniquement dans `data/` et des `*.db` (ignorés par Git) ; le site (versionné) garde des exemples pseudonymisés.
- Les pseudos ne sont **pas** dans le flux (seulement le `did`) → étape d'**enrichissement** à prévoir : did → pseudo via l'annuaire / l'API publique, avec cache.
- App : panneau **Feed en direct** (les posts qui défilent).
- Vu en chemin : RGPD (finalité, minimisation, durée de conservation, effacement, pas de profilage, sécurité) ; une donnée pseudonymisée reste personnelle.
- **À faire quand on travaillera la qualité des données** : `langs` est déclaré par l'appli (langue du téléphone), donc parfois faux
  ou absent → passer les textes dans un détecteur de langue et mesurer l'écart avec `langs`.

### 30/11 : M0 terminé

- Record d'un post vu : `langs` (89 %), `facets` (30 % ; tag / link / mention), `reply` (35 % ; parent / root), `embed` (44 % ; external, images, record, video…, l'image elle-même n'est pas dans le flux).
- Sortie de `analyser` lue :
  - **clé = `did`** : 4 127 comptes, le plus actif = 4,4 % (hot key : comptes qui ajoutent 200 `listitem` d'un coup) ; `collection` = hot partition (likes 55 %) ;
  - **`event_id = did + collection + rkey + rev`** : `did + rev` donne 100 collisions, car **un commit peut contenir plusieurs actions** ;
  - **`event_time = time_us`** : `createdAt` varie de −1 671 s à +71 190 s par rapport à Jetstream ;
  - champs optionnels → lecture avec `.get()` ; langues à normaliser (`en` / `en-US`).
- Vus en chemin : plusieurs consumer groups sur un même topic (pas de limite de groupes ; dans un groupe, consumers actifs ≤ partitions) ; RabbitMQ (message supprimé après ack, un seul consumer le reçoit) vs Kafka (journal, offset par groupe) ; augmenter les partitions casse la correspondance clé → partition, les réduire est impossible.
- Site : sections « Le record d'un post », « Ce que dit la capture », décisions passées en « décidé ».
- Reporté : test `cursor` (→ M7).
- Prochaine action : **M1, producer Jetstream → Kafka** (feu vert à demander).

### 01/12 : M1 — choix validés, producer écrit (pas encore lancé)

- Validé : **option C** (un topic brut maintenant, découpage par entité en M4 via `g_routage`), `bluesky.jetstream.v1`, **6 partitions**
  (débit : 1 suffirait ; parallélisme des consumers en M3), rétention 24 h, `zstd`, clé `did`, enveloppe (`event_id` = `did|collection|rkey|rev`,
  ou `did|kind|time_us` pour identity / account ; pas d'`uuid4`, qui changerait au renvoi).
- Topics prévus : environ 9 à la fin (brut, 5 par entité, trending, alertes, DLQ).
- Site : page `doc_site/m1-producer.html` (chemin, A/B/C, topics prévus, config, partitions, enveloppe).
- `producer.py` écrit : enveloppe, clé did, `zstd`, reprise après coupure avec `cursor` (−2 s), BufferError, stats toutes les 5 s, `flush` à l'arrêt,
  refus de démarrer si le topic n'existe pas (auto-création).
- Prochaine action : Yannis lit `producer.py`, crée le topic, lance `--duree 30`.
- Site : page `doc_site/notions.html` (push / pull / événementiel en deux niveaux, une étiquette par liaison, batch / streaming,
  architecture événementielle, RabbitMQ vs Kafka, consumer groups et partitions, Debezium / CDC).
- Site : page `doc_site/architecture.html`, **schéma d'architecture animé** (demande de Yannis, sur le modèle de `Cours/mini_gotham_kafka.html`) :
  5 colonnes, cases du milestone en cours animées, cases prévues en gris (sélecteur M0 → M8, `architecture.html#M8` = tout),
  modales au clic, labos M1 (couper Jetstream → reprise cursor −2 s et doublons ; arrêter Kafka → file locale, expiration à 5 min ;
  Ctrl+C → flush, puis trou au redémarrage sans cursor). Mode **simulé** maintenant ; mode **réel** (vrais offsets / lag via le backend FastAPI) à brancher plus tard.
  À faire évoluer à chaque milestone (constante `ETAPE`, nouveaux labos).

**02–03/12 — `producer.py` lu en entier (baby steps) :** chaîne `ecouter → envoyer → envelopper → calculer_event_id` ; `event_id` hashé pipes compris
(séparateur = partie du contrat) ; processus vs thread (mesuré : `rdk:main`, `rdk:broker1`… dans **notre** processus) ; `produce()` dépose,
`rdk:broker1` envoie et reçoit, `poll()` traite les réponses (callback + libère la RAM, obligatoire même sans callback) ; `flush(10)` = garder le
processus en vie jusqu'à file vide (10 s max), ne couvre pas `kill -9` ; boucle : 2 `while` (connexion / message), cursor = param Jetstream +
valeur `time_us`, WebSocket = une requête d'ouverture puis push ; `async with` = `try/finally` ; erreurs prévues attrapées sur place, inattendues → planter ;
débit divisé par la vraie durée ; partition choisie par librdkafka (`murmur2(did) % 6`) ; `verifier_topic()` contre l'auto-création.
Site : `producer.html` complété (parties 4 à 6), coloration syntaxique (highlight.js en local, `doc_site/vendor/`). Logging noté en optionnel M6.
Prochaine action : créer le topic, lancer `--duree 30`.

### 04/12 : un Kafka dédié au projet + page « Cheminement »

- Constat : `lab-kafka` contient les topics des labos (`velib`, `velib-commune`, `commandes`, `demo-groupes`).
- **Décision de Yannis (option B)** : un Kafka rien qu'à Bluesky. `bluesky_project/docker-compose.yml` écrit (pas lancé) :
  conteneur `bluesky-kafka`, volume `bluesky_kafka-data`, nouveau `CLUSTER_ID`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`,
  même port `127.0.0.1:9092` (→ `lab-kafka` à arrêter, pas à supprimer), `mem_limit: 1g`.
- Site : page `doc_site/cheminement.html` (cards reliées de haut en bas, une par étape, badge fait / écrit / à faire, modale de détail), ajoutée au menu.
- Prochaine action : Yannis relit le compose, puis `docker stop lab-kafka`, `docker compose up -d`, créer le topic.

### 05/12 : premier lancement — Bluesky est dans Kafka

- `docker stop lab-kafka` (Exited 143 = SIGTERM, arrêt propre), `docker compose up -d` → `bluesky-kafka` (327 Mo / 1 Go).
  Piège : un premier `up` lancé quand 9092 était encore pris a laissé le conteneur **sans réseau** (PORTS vide, `UnknownHostException: kafka`) → `docker compose up -d --force-recreate`.
- Topic créé : `bluesky.jetstream.v1`, 6 partitions, RF 1, `retention.ms=86400000`, `segment.ms=3600000` (WARNING point / underscore sans conséquence : on n'utilise que des points).
- `producer.py --duree 30` : 350–445 évts/s, **12 270 reçus = 12 270 livrés**, 0 erreur, 0 illisible, 0 non envoyé ; partitions de 1 571 à 1 790 (à 10 142 livrés).
  Avertissement `GETPID … Coordinator load in progress: retrying` : Kafka neuf, le coordinateur qui distribue les producerId démarrait encore.
- `kafka-get-offsets` : 1970 + 1922 + 2081 + 2158 + 2010 + 2129 = **12 270** = livrés. Ni perte ni doublon.
- Vus en chemin : Leader / Replicas / ISR, partition offline si ISR vide, plusieurs brokers sur une machine (utile pour apprendre, pas en prod), watermarks et lag.
- Site : page Cheminement (étapes 1 à 8 faites, sorties réelles), architecture : producer + topic brut passés en « construit », `lab-kafka` → `bluesky-kafka` dans les pages.
- Prochaine action : socle de l'app (reste de M1) ou M2 (`consumer.py`), au choix de Yannis.

### 06–07/12 : premier consumer — le dashboard (A1, version terminal)

- `dashboard_consumer.py` : groupe `dashboard`, `enable.auto.commit: False` (jamais de commit : affichage du direct, rien à rattraper),
  `auto.offset.reset` = `latest` (défaut) ou `earliest` (`--depuis-debut`), `close()` dans `finally`.
- `--depuis-debut` : **12 270 lus** = le topic entier ; dernier offset P3 = 2157 (high watermark 2158). Lignes par paquets de partition.
- Labo : 6 consumers du même groupe lancés en parallèle → une partition chacun (rebalance à chaque arrivée/départ ; un 7e resterait inactif).
- Vus en chemin : committed offset (`__consumer_offsets`), groupe ≠ création de consumers, LEO / high watermark / ISR / message fantôme (page Notions §6).
- Site : étape 9 « dashboard » dans Cheminement (consumer.py passe en 10), section 6 Réplication dans Notions.
- Prochaine action : A2 (backend FastAPI + WebSocket) ou M2 (`consumer.py` → SQLite), au choix de Yannis.

### 07/12 : rangement du dossier par rôle

- `m0_exploration/explorer.py` (lit/écrit toujours `bluesky_project/data/` via `../data`), `producer/producer.py`, `consumers/dashboard_consumer.py`,
  `docs/doc.html` + `docs/site/` (ex-`doc_site/`). `docker-compose.yml`, `avancement.md` et `data/` restent à la racine. À venir : `dashboard/` (A2).
- Commandes et pages du site mises à jour (`python bluesky_project/producer/producer.py …`).

### 07–16/12 : A2 — backend du dashboard (`dashboard/api.py`)

- FastAPI + uvicorn, **1 processus, 2 threads** : thread Kafka (`lire_kafka`, `poll` bloquant) et thread principal (boucle asyncio : `diffuseur` + un `connexion` par onglet).
  Pont : `loop.call_soon_threadsafe(file.put_nowait, texte)` vers une `asyncio.Queue` ; arrêt par `threading.Event` dans `lifespan`.
- Relu ligne par ligne (décorateurs, asyncio, `create_task`, `yield`, Event, Queue) ; démos `/tmp/demo_loop.py` (await = 3 s, `time.sleep` = 6 s) et `/tmp/deco.py`.
- Page doc `docs/site/dashboard-api.html` : schéma relié (liens par scénario), ordre d'exécution, carte du fichier, pont, vie d'un onglet, notions Python, extraits de code surlignés.
- **Test 16/12** : `python -m websockets ws://127.0.0.1:8000/ws` reçoit `{"partition", "offset", "event_type", "event_time"}`, par paquets de partition ;
  2 clients reçoivent les **mêmes** messages (6 partitions chacun) avec **1 seul consumer** (contre 1 partition chacun avec 6 consumers) ;
  fermeture → `[ws] onglet fermé`, code 1000 ; Ctrl+C → `onglet fermé (0)`, `Waiting for application shutdown`, `[kafka] consumer fermé`, `Finished server process`.
- Vu en passant : l'ordre `[kafka] abonné` / `startup complete` change d'un lancement à l'autre → preuve des deux threads.
- Prochaine action : page HTML minimale, puis M2.

### 17/12 : A2 — la page web

- `api.py` : route `@app.get("/")` → `FileResponse(static/index.html)` (chemin via `Path(__file__).parent`).
- `dashboard/static/index.html` : `new WebSocket(ws://${location.host}/ws)`, indicateur connecté / déconnecté, compteur, 50 dernières lignes, couleur par partition, `textContent` (pas d'injection HTML).
- Test : `GET / 200` puis `WebSocket /ws [accepted]` ; `favicon.ico 404` (demandé par le navigateur, sans conséquence) ; F5 = `onglet fermé` + `onglet connecté` ;
  2 onglets identiques (`reçus : 7653` chacun) ; Ctrl+C → « ● déconnecté ».
- Page doc : partie 11 « La page web » ; numéros de ligne des extraits recalés sur le nouveau `api.py`.
- **A2 terminé.** React (A3) mis de côté (bonus). Prochaine action : M2.

### 17/12 : rangement — un dossier par consumer group

- `dashboard/` → `consumers/dashboard/` ; `consumers/dashboard_consumer.py` → `consumers/dashboard/test-terminal.py` (A1, version terminal).
  Règle : un dossier par groupe Kafka (`consumers/dashboard/` = groupe `dashboard` ; M2 → `consumers/stockage/`). En tête des deux fichiers :
  « même groupe, ne pas lancer les deux en même temps ».
- Commandes : `python bluesky_project/consumers/dashboard/test-terminal.py` ;
  `uvicorn api:app --app-dir bluesky_project/consumers/dashboard --host 127.0.0.1 --port 8000 --timeout-graceful-shutdown 2`.
- Chemins corrigés dans les docstrings, `dashboard-api.html` (numéros de ligne recalés) et Cheminement. Les entrées plus haut gardent les anciens chemins (historique).

### 17-18/12 : M2 — le consumer de stockage

- `consumers/stockage/consumer.py` : groupe `g_stockage`, `auto.offset.reset=earliest`, `enable.auto.commit=False` ; pour chaque message : `INSERT OR IGNORE` (clé `event_id`) + commit SQLite, PUIS `consumer.commit(message=msg, asynchronous=False)`.
  Options de labo : `--crash-apres N` (meurt avec `os._exit(1)` au N+1e message), `--commit-avant` (mauvais ordre).
- Labo 1 (reprise) : 1er passage = 34 433 lus / insérés (~110 msg/s à cause du commit synchrone), lag 0 sur les 6 partitions ; 2e passage = 0 lu.
  `g_stockage` reste dans `--list` même arrêté (commits stockés dans `__consumer_offsets`), `dashboard` non (jamais de commit).
- Labo 2 (doublon) : crash P0/16273 après l'écriture → commit P0 = 16273 → relu au redémarrage → `ignorés 1` ; 1 ligne pour l'event_id `10b361520e932bb6…` ; base 48 045.
- Labo 3 (perte) : crash P0/18565 après le commit → commit P0 = 18566 → jamais relu, `ignorés 0` ; event_id `f56a94f088da36f2…` absent, trou 18564 → 18566 ; base 62 003 (= +13 959 − 1).
- Doc : Cheminement étape 11 (modale avec les 3 labos), Notions §7e (`__consumer_offsets`, colonnes du `--describe`), §7f (`auto.commit=True`, `asynchronous`), §7g (résultats).
- **M2 terminé.** Prochaine action : M3 (lag).

### 18-19/12 : M3 — le lag, et plusieurs consumers

- **Kafka UI** ajouté au `docker-compose.yml` (`bluesky-kafka-ui`, image `provectuslabs/kafka-ui`, `127.0.0.1:8080`, `mem_limit: 512m`).
  Il a fallu un 2e listener sur le broker : `DOCKER://kafka:29092` (annoncé aux conteneurs) à côté de `PLAINTEXT://localhost:9092` (nos scripts WSL), + `KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT`. Conteneur Kafka recréé, volume et commits conservés.
  Au 1er produce après le redémarrage : « Failed to acquire idempotence PID… Coordinator load in progress: retrying » → réessai automatique, 0 non envoyé.
- Onglet Topic : First Offset = low watermark, Next Offset = log-end. P0 commence à 16 173 : la rétention 24 h a supprimé les messages plus vieux (toujours dans SQLite).
- Lag : consumer arrêté, producer 30 s → Current Offset figé, End offset monte, **Total lag 13 898 = livrés 13 898**. Relance → STABLE, Members 1, ~2 min de rattrapage (~110 msg/s), P0 d'abord (lecture par paquets de partition).
  Consumer ID = `client.id` (`rdkafka`) + id de membre donné par le broker (nouveau à chaque lancement) ; Host `/172.21.0.1` = passerelle du réseau Docker `bluesky_default` (connexion vue par le broker).
- 3 consumers (1 script, 3 processus, même `group.id`) : 3 Consumer ID, P0+P1 / P2+P3 / P4+P5 après rebalance ; ~65 msg/s chacun, **~195 msg/s au total (×1,8, pas ×3)** : SQLite n'a qu'un écrivain à la fois → le goulot passe à la destination (solution : écriture par lots, M5). 0 erreur, 0 doublon, base 87 986 lignes.
- Reporté à A3 (React) : `kill -9` d'un des 3 consumers → rebalance après `session.timeout.ms`.
- **M3 terminé.**

### 25/12 : A3 — l'onglet « Architecture » du dashboard

- Reprise sur le Mac : topic recréé (volume neuf), `.venv` en Python 3.15.
- `consumers/dashboard/live.py` : 2e thread `surveiller()` (toutes les 2 s : `mesurer_broker`, `mesurer_lag`, `compter_lignes`), mesures sans verrou puis rangées sous verrou. Tick enrichi : `broker`, `debits`, `lignes`, `onglets`, `mesure_age`, `lag.consumers`. `lire_kafka()` réessaie si Kafka est éteint au démarrage.
- `consumers/dashboard/ui/` : onglet Architecture (`panneaux/Architecture.tsx`) et règles de couleur (`etatPipeline.ts`). Producer et Jetstream sont **déduits** de l'avancée des offsets ; gris = on ne sait pas.
- Tests sur un Kafka temporaire (port 19092) : `kill -9` de 2 consumers → groupe encore STABLE, lag qui monte, puis EMPTY après expiration de la session ; arrêt / relance du broker → rouge, puis reprise.
- Bug trouvé : après la relance du broker, l'ancien `AdminClient` répond à `list_topics` mais plus aux demandes sur le groupe (`TimeoutError`) → client recréé après chaque échec.
- Doc : `docs/site/live.html` (schéma, threads, chronologie, tick, propriétés de `stats`, modales) recalée sur les 313 lignes.

### 26-30/12 : séance 3 — le connecteur REST

- `connecteurs/base.py` (`BaseConnector` : `extract()`, `to_event()`, `run()`), `bluesky.py` (`searchPosts`, pagination par curseur, date par mot, marge de 1 h), `reseau.py` (reprise sur erreur), 11 tests. Topic `bluesky.veille.v1` (3 partitions). Commit `fe3739e`.

### 31/12 : séance 4 — le connecteur PostgreSQL

- `docker-compose.yml` : service `postgres` (`bluesky-postgres`, `127.0.0.1:5432`, `mem_limit: 256m`) ; table `mentions` dans `postgres/01_mentions.sql`.
- `connecteurs/postgres.py` : même `BaseConnector`, même enveloppe, même topic. Insertion → seule la nouvelle ligne part (avant l'ajout de la marge) ; `DELETE` → 0 message ; soft delete → `mention.supprimee`. Marge de 5 min ajoutée ensuite.
- Dashboard : colonnes, consumer groups et partitions, bouton « Voir les détails », vignette de rebalance, cases PostgreSQL et `postgres.py`. `live.py` lit le champ `source` des nouveaux messages pour savoir quel connecteur a écrit.
- Site : `architecture.html` remise à jour (elle était restée à M1) : étapes M0-M3, S3, S4, lag de `g_stockage`, labos `kill -9`, ajout de consumer et connecteurs. `cheminement.html` : étapes 13 à 15. Notions §5 et §8e.
- Site : nouvelle partie **Anatomie** (`docs/site/anatomie.html`), six machines isométriques animées avec un menu déroulant :
  vue d'ensemble, `producer.py`, topic / lag / rebalance, `consumer.py` et SQLite, connecteurs, `live.py`. **Simulation** pour l'instant.
  Dessin : bibliothèque Anatomy (MIT), copiée dans `docs/site/anatomie/kit.js` ; une figure = un fichier `fig-*.js`.
  Débits repris des mesures (440 msg/s, 110 avec 1 consumer, 195 avec 3) ; les autres nombres de consumers sont estimés.
  Si Yannis valide : brancher les figures sur le tick de `live.py`.

### 31/12 : séance 4 — archivage dans MinIO

- `docker-compose.yml` : service `minio` (`bluesky-minio`, API `127.0.0.1:9002`, page web `127.0.0.1:9001`, `mem_limit: 512m`, `MINIO_PASSWORD` dans `.env`).
- `consumers/archive/archiver.py` : groupe `g_archive`, batch. Lit les nouveaux messages de `bluesky.veille.v1`, dépose un fichier JSON Lines dans `raw/bluesky/veille/date=…/`, puis commite. `--relire AAAA-MM-JJ` relit un jour.
- Premier lancement réel : 688 messages (680 `bluesky-recherche`, 8 `postgres-mentions`), 651 `event_id` différents, lag 0. Testé sur un groupe et un bucket temporaires : crash entre dépôt et commit → doublons, pas de perte ; relance sans nouveauté → pas de fichier ; Kafka injoignable → erreur claire.
- Dashboard, onglet Architecture : cases `archiver.py` et MinIO, liste des fichiers, et contenu lisible au clic (`GET /api/fichier` dans `live.py`). Vue 3D : `archiver.py` et MinIO ajoutés (une plaque = un fichier), sol découpé en cinq colonnes.
- Site : `architecture.html`, `cheminement.html` (étape 16), `notions.html` (§9), `live.html` recalée.
- **Prochaine action :** formats CSV / JSON Lines / Parquet, puis Airflow (séance 5).


### 01/01 : séance 5 — Airflow, couche silver, onglet Veille

- `airflow/` : `Dockerfile` (Airflow 3.4.1 + `confluent-kafka`), DAG `essai` et `veille` : `[bluesky, postgres] >> archiver >> silver`, à 8 h et 20 h (Paris) à partir du 02/01.
- 02/01 : nouveaux essais réglés par tâche. `bluesky` : 3 essais, backoff 2 à 4 min puis 4 à 8 ; `postgres` et `archiver` : 2 essais à 1 min ; `silver` : 1 seul. Dans Airflow 3.4.1, `retry_exponential_backoff` est un multiplicateur : `2.0`, car `True` (version du cours) n'a aucun effet.
- Panne volontaire : PostgreSQL coupé → `postgres` réessaie 1 fois puis échoue, `archiver` en `upstream_failed`, `bluesky` non touchée. Clear de `postgres` + tâches en aval → lancement vert sans relancer `bluesky`.
- `transformation/silver.py` : `raw` → une ligne par post ou mention, en Parquet (843 → 772). Testé depuis le Mac et depuis le conteneur Airflow ; première exécution dans le DAG le 02/01.
- 02/01 : site à jour avec silver et Airflow : `architecture.html` (case silver, bouton du DAG), `cheminement.html` (étapes 17 et 18), `notions.html` (§8f et §10).
- 02/01 : dashboard, onglet Architecture : cases `silver.py` et « MinIO · silver », barre Airflow (bouton « Lancer le DAG », état des 4 tâches). `GET` et `POST /api/dag` dans `live.py`. La Vue 3D n'a pas de case silver.
- 02/01 : `consumers/validation/valider.py` (JSON Schema 4.26.0, `pip install jsonschema`) : 4 niveaux, normalisation, DLQ + quarantaine, `--rejouer`. 18 tests ajoutés (32 au total) ; 0 rejet sur les 1 060 vrais messages ; 5 pièges sur 5 rejetés ; rejeu testé sur des topics temporaires. `g_validation` a démarré à la fin du topic, pour ne pas réarchiver l'ancien. Simplifié ensuite à la demande de Yannis : pas de topic `valide`, `valider.py` dépose lui-même dans `raw` et `archiver.py` est supprimé. Premier lancement dans le DAG : passage automatique du 02/01 à 8 h, 32 lus, 0 rejet.
- 02/01 : logs JSON : `journal.py`, utilisé par `base.py`, `reseau.py`, `valider.py` et `silver.py` ; 3 tests, 45 au total. `bluesky.py` pas encore lancé avec ce module : à vérifier au passage de 20 h.
- 02/01 : alertes (`alertes.py`, callbacks dans le DAG, bandeau) : 5 tests, 42 au total ; panne réelle de PostgreSQL → alerte, Clear → alerte disparue. Seuil de latence corrigé : 9 h / 15 h.
- 02/01 : `consumers/dashboard/metriques.py` et onglet Monitoring (4 tests, 36 au total) ; `Menu.tsx` remplace la barre d'onglets.
- 02/01 : idempotence prouvée (Clear d'un lancement réussi : 0 doublon dans `silver`), résultat dans `README.md`.
- Dashboard : onglet « Veille » (publications par jour, recherche, filtres), pointillés qui tournent autour des cases où des données passent.
