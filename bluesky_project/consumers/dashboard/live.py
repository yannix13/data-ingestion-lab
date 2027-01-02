"""Étape A3 — le backend de l'interface React (dossier ui/). Construit à partir de api.py (A2).

Différence avec api.py : on n'envoie plus chaque message au navigateur (~450/s), on AGRÈGE.
    thread kafka        : poll → met à jour des compteurs en mémoire (sous un verrou)
    thread surveillance : toutes les 2 s, mesure le pipeline (broker, lag de g_stockage, lignes SQLite) et DATE la mesure
    boucle asyncio      : toutes les secondes, prend une photo des compteurs → UN message « tick » JSON → tous les onglets
Pourquoi : un graphique n'a pas besoin de 450 mises à jour par seconde ; le calcul est fait une fois ici, pas dans chaque onglet.

Groupe Kafka « dashboard-live » (≠ « dashboard » de api.py : on peut lancer les deux en même temps). Pas de commit.

Lancer (depuis ~/data-ingestion-lab, .venv activé, bluesky-kafka démarré) :
    uvicorn live:app --app-dir bluesky_project/consumers/dashboard --host 127.0.0.1 --port 8001 --timeout-graceful-shutdown 2
puis l'interface :
    cd bluesky_project/consumers/dashboard/ui && npm run dev      → http://127.0.0.1:5173/
"""
import asyncio
import json
import sqlite3
import threading
import time
from collections import Counter, deque
from contextlib import asynccontextmanager
from pathlib import Path

import boto3
import psycopg2
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import Consumer, KafkaException, TopicPartition, ConsumerGroupTopicPartitions
from confluent_kafka.admin import AdminClient, OffsetSpec
from fastapi import FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect

TOPIC = "bluesky.jetstream.v1"
TOPIC_VEILLE = "bluesky.veille.v1"      # le topic des deux connecteurs (connecteurs/bluesky.py et postgres.py)
GROUPE_SURVEILLE = "g_stockage"         # le groupe dont on affiche le lag (Salle des machines)
GROUPE_VALIDATION = "g_validation"      # le groupe de consumers/validation/valider.py, sur TOPIC_VEILLE
BUCKET = "raw"                          # le bucket MinIO rempli par valider.py
GROUPE = "dashboard-live"               # le groupe de CE script
BOOTSTRAP = "localhost:9092"
BASE = Path(__file__).resolve().parents[2] / "data" / "bluesky.db"   # la base écrite par consumers/stockage/consumer.py
ETAT_CONNECTEURS = BASE.parent / "etat_connecteurs.json"             # la date notée par chaque connecteur (connecteurs/base.py)
FICHIER_ENV = BASE.parents[1] / ".env"                                # POSTGRES_PASSWORD et MINIO_PASSWORD

onglets: set[WebSocket] = set()
arret = threading.Event()


def categorie(event_type: str) -> tuple[str, str]:
    """'app.bsky.feed.like.create' → ('like', 'create'). Les types rares sont regroupés dans 'autre'."""
    if event_type in ("identity", "account"):
        return "compte", "update"
    morceaux = event_type.split(".")
    op = morceaux[-1]
    nom = morceaux[-2] if len(morceaux) >= 2 else event_type
    if event_type.startswith("app.bsky.") and nom in ("like", "repost", "post", "follow", "block"):
        return nom, op
    return "autre", op


class Stats:
    """Les compteurs partagés entre les threads kafka et surveillance (qui écrivent) et la boucle asyncio (qui lit chaque seconde).
    Le verrou empêche de lire un compteur à moitié mis à jour."""

    def __init__(self) -> None:
        self.verrou = threading.Lock()
        self.debut = time.time()
        self.total = 0
        self.fenetre = 0                          # messages depuis le dernier tick
        self.type_fenetre: Counter = Counter()
        self.type_total: Counter = Counter()
        self.op_total: Counter = Counter()
        self.part_fenetre: list[int] = []         # une case par partition, remplies par fixer_partitions()
        self.dernier_offset: list = []
        self.derniers: deque = deque(maxlen=14)   # les derniers événements, pour le panneau Flux
        self.lag: dict = {"groupe": GROUPE_SURVEILLE, "etat": "?", "membres": 0, "partitions": [], "total": None, "consumers": []}
        # Remplis par le thread de surveillance
        self.broker: list = []                    # leader, répliques et ISR de chaque partition
        self.debits: dict = {"ecriture": None, "lecture": None}   # messages/s écrits dans le topic / commités par g_stockage
        self.lignes: int | None = None            # lignes dans SQLite (None = pas de base, ou illisible)
        self.mesure_a: float | None = None        # heure de la dernière mesure Kafka RÉUSSIE
        self.veille: dict | None = None           # le topic des connecteurs (None = topic absent)
        self.mentions: int | None = None          # lignes dans la table mentions (None = PostgreSQL injoignable)
        self.validation: dict | None = None       # le lag de g_validation, son dernier passage, les rejets (None = topic absent)
        self.minio: dict | None = None            # les fichiers du bucket raw (None = MinIO injoignable)
        self.dates: dict = {}                     # la date notée par chaque connecteur

    def fixer_partitions(self, nb: int) -> None:
        """Appelée au démarrage du thread Kafka, une fois le nombre de partitions demandé au broker."""
        with self.verrou:
            self.part_fenetre = [0] * nb
            self.dernier_offset = [None] * nb

    def ajouter(self, p: int, o: int, cat: str, op: str, evt: dict) -> None:
        with self.verrou:
            while p >= len(self.part_fenetre):    # le topic a gagné des partitions depuis le démarrage
                self.part_fenetre.append(0)
                self.dernier_offset.append(None)
            self.total += 1
            self.fenetre += 1
            self.type_fenetre[cat] += 1
            self.type_total[cat] += 1
            self.op_total[op] += 1
            self.part_fenetre[p] += 1
            self.dernier_offset[p] = o
            self.derniers.appendleft(evt)

    def photo(self) -> dict:
        """Appelée chaque seconde : copie l'état, puis remet à zéro les compteurs de fenêtre."""
        with self.verrou:
            tick = {
                "type": "tick",
                "t": time.time(),
                "uptime": round(time.time() - self.debut),
                "total": self.total,
                "msg_s": self.fenetre,
                "par_type_s": dict(self.type_fenetre),
                "par_type_total": dict(self.type_total),
                "par_op_total": dict(self.op_total),
                "par_partition_s": list(self.part_fenetre),
                "dernier_offset": list(self.dernier_offset),
                "derniers": list(self.derniers),
                "lag": self.lag,
                "broker": self.broker,
                "debits": self.debits,
                "lignes": self.lignes,
                "veille": self.veille,
                "dates": self.dates,
                "mentions": self.mentions,
                "validation": self.validation,
                "minio": self.minio,
                # L'âge de la mesure : si Kafka tombe, les valeurs ci-dessus restent figées, mais l'âge augmente.
                "mesure_age": round(time.time() - self.mesure_a, 1) if self.mesure_a else None,
                "onglets": len(onglets),
            }
            self.fenetre = 0
            self.type_fenetre.clear()
            self.part_fenetre = [0] * len(self.part_fenetre)
            return tick


stats = Stats()


def compter_partitions(admin: AdminClient, topic: str = TOPIC) -> int:
    """Le nombre de partitions du topic, lu dans les métadonnées du broker (rien d'écrit en dur)."""
    return len(admin.list_topics(topic, timeout=5).topics[topic].partitions)


def mesurer_broker(admin: AdminClient) -> list:
    """Pour chaque partition : le broker leader (-1 = aucun), les répliques et celles qui sont à jour (ISR).
    Lève une exception si le broker ne répond pas."""
    partitions = admin.list_topics(TOPIC, timeout=3).topics[TOPIC].partitions
    return [{"p": p, "leader": m.leader, "repliques": list(m.replicas), "isr": list(m.isrs)}
            for p, m in sorted(partitions.items())]


def compter_lignes() -> int | None:
    """Le nombre d'événements en base. mode=ro : lecture seule, et ne crée pas le fichier s'il n'existe pas."""
    try:
        base = sqlite3.connect(f"{BASE.as_uri()}?mode=ro", uri=True, timeout=1)
        try:
            return base.execute("SELECT COUNT(*) FROM evenements").fetchone()[0]
        finally:
            base.close()
    except sqlite3.Error:                                 # pas de base, pas de table, ou base verrouillée
        return None


def compter_mentions() -> int | None:
    """Le nombre de lignes de la table mentions (PostgreSQL), ou None si la base ne répond pas."""
    try:
        env = dict(l.strip().split("=", 1) for l in FICHIER_ENV.read_text().splitlines() if "=" in l)
        base = psycopg2.connect(host="127.0.0.1", dbname="veille", user="veille",
                                password=env["POSTGRES_PASSWORD"], connect_timeout=2)
        try:
            with base.cursor() as curseur:
                curseur.execute("SELECT COUNT(*) FROM mentions")
                return curseur.fetchone()[0]
        finally:
            base.close()
    except (OSError, KeyError, psycopg2.Error):           # pas de .env, pas de mot de passe, base arrêtée
        return None


def connecter_minio():
    env = dict(l.strip().split("=", 1) for l in FICHIER_ENV.read_text().splitlines() if "=" in l)
    return boto3.client("s3", endpoint_url="http://127.0.0.1:9002", region_name="us-east-1",
                        aws_access_key_id="veille", aws_secret_access_key=env["MINIO_PASSWORD"],
                        config=Config(connect_timeout=1, read_timeout=2, retries={"total_max_attempts": 1}))


def mesurer_minio() -> dict | None:
    """Les fichiers du bucket raw : combien, quelle taille, et les 8 plus récents. None si MinIO ne répond pas."""
    try:
        fichiers = [o for page in connecter_minio().get_paginator("list_objects_v2").paginate(Bucket=BUCKET) for o in page.get("Contents", [])]
    except ClientError as e:                              # MinIO répond, mais par une erreur
        if e.response["Error"]["Code"] != "NoSuchBucket":
            return None
        fichiers = []                                     # le bucket est créé au premier lancement de valider.py
    except (OSError, KeyError, BotoCoreError):            # pas de .env, pas de mot de passe, MinIO arrêté
        return None
    fichiers.sort(key=lambda o: o["LastModified"], reverse=True)
    return {"fichiers": len(fichiers), "octets": sum(o["Size"] for o in fichiers),
            "derniers": [{"cle": o["Key"], "octets": o["Size"], "a": o["LastModified"].timestamp()} for o in fichiers[:8]], "silver": mesurer_silver()}


def mesurer_lag(admin: AdminClient, topic: str = TOPIC, groupe: str = GROUPE_SURVEILLE) -> dict:
    """Le lag d'un groupe sur un topic, calculé comme `kafka-consumer-groups --describe` :
    LAG = fin de la partition (high watermark) − dernier offset commité par le groupe."""
    tps = [TopicPartition(topic, p) for p in range(compter_partitions(admin, topic))]

    # 1. Les commits du groupe surveillé (lus dans __consumer_offsets)
    reponse = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(groupe, tps)])
    commits = {}
    for tp in reponse[groupe].result(timeout=3).topic_partitions:
        commits[tp.partition] = tp.offset                 # -1001 = aucun commit sur cette partition

    # 2. Le début (low watermark) et la fin (high watermark) de chaque partition
    reponse = admin.list_offsets({tp: OffsetSpec.earliest() for tp in tps}, request_timeout=3)
    debuts = {tp.partition: f.result().offset for tp, f in reponse.items()}
    reponse = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}, request_timeout=3)
    fins = {tp.partition: f.result().offset for tp, f in reponse.items()}

    # 3. L'état du groupe, son nombre de membres, et qui lit quelles partitions
    etat, membres, consumers = "INCONNU", 0, []
    try:
        d = admin.describe_consumer_groups([groupe])[groupe].result(timeout=3)
        etat, membres = d.state.name, len(d.members)      # STABLE, EMPTY, PREPARING_REBALANCING…
        for m in d.members:
            lues = m.assignment.topic_partitions if m.assignment else []
            consumers.append({"id": m.member_id[-6:], "partitions": sorted(tp.partition for tp in lues)})
    except Exception:
        pass

    # 4. Le lag de chaque partition
    parts = []
    for tp in tps:
        p = tp.partition
        commit = commits.get(p)            # None si la partition n'est pas dans la réponse
        if commit is not None and commit < 0:
            commit = None                  # -1001 = jamais commité
        lag = fins[p] - commit if commit is not None else None
        parts.append({"p": p, "commit": commit, "fin": fins[p], "debut": debuts[p], "lag": lag})

    # 5. Le total : la somme des lags connus, ou None si on n'en connaît aucun
    lags_connus = [x["lag"] for x in parts if x["lag"] is not None]
    total = sum(lags_connus) if lags_connus else None
    return {"groupe": groupe, "etat": etat, "membres": membres, "partitions": parts, "total": total,
            "consumers": consumers}


def mesurer_veille(admin: AdminClient) -> list | None:
    """Début et fin de chaque partition du topic de veille, ou None s'il n'existe pas.
    On demande la liste de TOUS les topics : demander un topic absent par son nom pourrait le créer."""
    topic = admin.list_topics(timeout=3).topics.get(TOPIC_VEILLE)
    if topic is None:
        return None
    tps = [TopicPartition(TOPIC_VEILLE, p) for p in sorted(topic.partitions)]
    debuts = admin.list_offsets({tp: OffsetSpec.earliest() for tp in tps}, request_timeout=3)
    fins = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}, request_timeout=3)
    debuts = {tp.partition: f.result().offset for tp, f in debuts.items()}
    fins = {tp.partition: f.result().offset for tp, f in fins.items()}
    return [{"p": tp.partition, "debut": debuts[tp.partition], "fin": fins[tp.partition]} for tp in tps]


def compter_sources(avant: dict, partitions: list) -> dict:
    """Qui a écrit les nouveaux messages ? On les relit et on compte leur champ « source » : {"postgres-mentions": 1}.
    assign() : on choisit nous-mêmes partitions et offsets, donc ni groupe à rejoindre, ni commit, ni rebalance."""
    fins = {x["p"]: x["fin"] for x in partitions}
    debuts = {p: avant.get(p, 0) for p, fin in fins.items() if fin > avant.get(p, 0)}
    reste = sum(fins[p] - debut for p, debut in debuts.items())
    sources: Counter = Counter()
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"{GROUPE}-sources", "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "broker.address.family": "v4"})
    try:
        consumer.assign([TopicPartition(TOPIC_VEILLE, p, debut) for p, debut in debuts.items()])
        limite = time.time() + 3
        while reste > 0 and time.time() < limite:
            for msg in consumer.consume(500, timeout=0.5):
                if msg.error() or msg.offset() >= fins[msg.partition()]:   # arrivé après la mesure : compté la prochaine fois
                    continue
                sources[lire_source(msg.value())] += 1
                reste -= 1
    finally:
        consumer.close()
    return dict(sources)


def lire_dates() -> dict:
    """Les dates notées par les connecteurs : {"bluesky-recherche:kafka": "2026-12-27T20:02:02.350Z"}."""
    try:
        return json.loads(ETAT_CONNECTEURS.read_text())
    except (OSError, json.JSONDecodeError):               # pas encore de fichier, ou en cours d'écriture
        return {}


# ---------------------------------------------------------------- thread surveillance
def surveiller() -> None:
    """Toutes les 2 s : mesure SANS verrou (ça peut durer plusieurs secondes), puis range le résultat SOUS verrou.
    Si Kafka ne répond pas, on ne range rien : les anciennes valeurs restent, et « mesure_age » augmente."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    avant = None                                          # (heure, total écrit, total commité) de la mesure précédente
    veille_avant = None                                   # la fin de chaque partition du topic de veille à la mesure précédente
    dernier_ajout = None                                  # {"n": 38, "a": heure, "sources": {…}} : le dernier passage d'un connecteur
    validation_avant = None                               # (messages lus, messages rejetés) à la mesure précédente
    dernier_tri = None                                    # {"n": 38, "rejets": 2, "a": heure} : le dernier passage de valider.py
    joignable = True
    while not arret.is_set():
        lignes, dates, mentions = compter_lignes(), lire_dates(), compter_mentions()   # à part : lisibles même si Kafka est arrêté
        minio = mesurer_minio()
        with stats.verrou:
            stats.lignes, stats.dates, stats.mentions, stats.minio = lignes, dates, mentions, minio
        try:
            broker = mesurer_broker(admin)
            lag = mesurer_lag(admin)
            # Un débit = de combien les offsets ont avancé depuis la mesure précédente
            maintenant = (time.time(), sum(x["fin"] for x in lag["partitions"]),
                          sum(x["commit"] or 0 for x in lag["partitions"]))
            debits = {"ecriture": None, "lecture": None}
            if avant:
                duree = maintenant[0] - avant[0]
                debits = {"ecriture": max(0, round((maintenant[1] - avant[1]) / duree)),
                          "lecture": max(0, round((maintenant[2] - avant[2]) / duree))}
            avant = maintenant
            # Le topic de veille : le connecteur écrit en une fois puis s'arrête, on garde donc son dernier ajout
            partitions = mesurer_veille(admin)
            veille = validation = None
            if partitions is not None:
                # valider.py : ses commits ont-ils avancé ? Si oui, il vient de passer : combien de messages lus, dont combien rejetés
                validation = mesurer_validation(admin)
                lus, rejets = sum(x["debut"] if x["commit"] is None else x["commit"] for x in validation["lag"]["partitions"]), validation["rejets"]
                if validation_avant is not None and lus > validation_avant[0]:
                    dernier_tri = {"n": lus - validation_avant[0], "rejets": rejets - validation_avant[1], "a": time.time()}
                validation_avant = (lus, rejets)
                validation["dernier"] = dernier_tri
                ajoutes, sources = 0, {}
                if veille_avant is not None:
                    ajoutes = sum(x["fin"] for x in partitions) - sum(veille_avant.values())
                if ajoutes > 0:
                    sources = compter_sources(veille_avant, partitions)
                    dernier_ajout = {"n": ajoutes, "a": time.time(), "sources": sources, "par_source": {**(dernier_ajout or {}).get("par_source", {}), **{s: {"n": n, "a": time.time()} for s, n in sources.items()}}}
                veille_avant = {x["p"]: x["fin"] for x in partitions}
                veille = {"partitions": partitions, "ajoutes": max(0, ajoutes), "sources": sources, "dernier_ajout": dernier_ajout}
            with stats.verrou:
                stats.broker, stats.lag, stats.debits, stats.mesure_a = broker, lag, debits, time.time()
                stats.veille, stats.validation = veille, validation
            if not joignable:
                print("[surveillance] Kafka répond de nouveau")
            joignable = True
        except Exception as e:
            if joignable:                                 # une seule ligne par panne, pas une toutes les 2 s
                print("[surveillance] Kafka ne répond pas :", e)
            joignable = False
            # Client neuf pour la prochaine mesure : après un redémarrage du broker, l'ancien AdminClient
            # répond encore à list_topics, mais les demandes sur le groupe expirent sans fin (observé le 25/12).
            admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        arret.wait(2)                                     # comme sleep(2), mais interrompu tout de suite à l'arrêt


# ---------------------------------------------------------------- thread Kafka
def lire_kafka() -> None:
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUPE,
        "auto.offset.reset": "latest",      # le direct seulement
        "enable.auto.commit": False,
    })
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    while not arret.is_set():
        try:
            stats.fixer_partitions(compter_partitions(admin))
            break
        except Exception as e:                            # Kafka pas encore démarré : on réessaie au lieu de tuer le thread
            print("[kafka] en attente du broker :", e)
            arret.wait(2)
    consumer.subscribe([TOPIC])
    print("[kafka] abonné à", TOPIC)
    try:
        while not arret.is_set():
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            env = json.loads(msg.value())
            cat, op = categorie(env["event_type"])
            payload = env.get("payload", {})
            texte = None
            if cat == "post" and op == "create":
                texte = (payload.get("commit", {}).get("record", {}).get("text") or "")[:160]
            stats.ajouter(msg.partition(), msg.offset(), cat, op, {
                "p": msg.partition(), "o": msg.offset(), "cat": cat, "op": op,
                "type": env["event_type"], "did": (msg.key() or b"").decode()[-8:], "texte": texte,
            })
    finally:
        consumer.close()
        print("[kafka] consumer fermé")


# ---------------------------------------------------------------- boucle asyncio
async def emetteur() -> None:
    """Toutes les secondes : une photo des compteurs → un message à chaque onglet."""
    while True:
        await asyncio.sleep(1)
        texte = json.dumps(stats.photo())
        for ws in list(onglets):
            try:
                await ws.send_text(texte)
            except Exception:
                onglets.discard(ws)


@asynccontextmanager
async def lifespan(app: FastAPI):
    tache = asyncio.create_task(emetteur())
    threads = [threading.Thread(target=lire_kafka, name="kafka", daemon=True),
               threading.Thread(target=surveiller, name="surveillance", daemon=True)]
    for thread in threads:
        thread.start()
    yield
    arret.set()
    for thread in threads:
        thread.join(timeout=5)
    tache.cancel()


app = FastAPI(lifespan=lifespan)


@app.get("/api/fichier")
def apercu(cle: str) -> dict:
    """Un fichier de MinIO en version lisible : ses 100 messages les plus récents, réduits à quelques champs.
    « def » et pas « async def » : FastAPI l'exécute dans un thread, la lecture ne bloque pas les ticks."""
    try:
        contenu = connecter_minio().get_object(Bucket=BUCKET, Key=cle)["Body"].read()
    except ClientError as e:
        raise HTTPException(404 if e.response["Error"]["Code"] in ("NoSuchKey", "NoSuchBucket") else 502, "fichier illisible")
    except (OSError, KeyError, BotoCoreError):
        raise HTTPException(502, "MinIO ne répond pas")
    messages = []
    for ligne in contenu.splitlines():
        m = json.loads(ligne)
        payload = m["payload"]                            # postgres.py : payload.texte ; bluesky.py : payload.post.record.text
        texte = payload.get("texte") or payload.get("post", {}).get("record", {}).get("text") or ""
        messages.append({"date": m["event_time"], "source": m["source"], "type": m["event_type"], "mot": payload.get("mot"), "texte": texte[:300]})
    messages.sort(key=lambda m: m["date"], reverse=True)
    return {"total": len(messages), "messages": messages[:100]}


@app.websocket("/ws")
async def connexion(ws: WebSocket) -> None:
    await ws.accept()
    onglets.add(ws)
    print(f"[ws] onglet connecté ({len(onglets)})")
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        onglets.discard(ws)
        print(f"[ws] onglet fermé ({len(onglets)})")


@app.get("/api/veille")
def veille_propre() -> dict:
    """Les lignes de la couche silver, pour l'onglet Veille. Les mentions supprimées ne sont pas affichées."""
    import io                                             # ici : seul cet onglet en a besoin
    import pyarrow.parquet as pq
    try:
        objet = connecter_minio().get_object(Bucket="silver", Key="veille/messages.parquet")
        table = pq.read_table(io.BytesIO(objet["Body"].read()))
    except ClientError as e:
        raise HTTPException(404 if e.response["Error"]["Code"] in ("NoSuchKey", "NoSuchBucket") else 502, "couche silver illisible")
    except (OSError, KeyError, BotoCoreError):
        raise HTTPException(502, "MinIO ne répond pas")
    lignes = [ligne for ligne in table.to_pylist() if not ligne["supprime"]]
    return {"maj": objet["LastModified"], "lignes": lignes[::-1]}      # les plus récentes d'abord


# ---------------------------------------------------------------- couche silver (appelée par mesurer_minio)
silver_vu: dict = {}                                      # la dernière mesure : on ne relit le fichier que s'il a changé


def mesurer_silver() -> dict | None:
    """Le fichier écrit par silver.py : lignes, taille, heure, et quand on l'a vu changer. None s'il n'existe pas encore."""
    import io
    import pyarrow.parquet as pq
    try:
        s3 = connecter_minio()
        infos = s3.head_object(Bucket="silver", Key="veille/messages.parquet")      # les infos du fichier, sans son contenu
        a = infos["LastModified"].timestamp()
        if silver_vu.get("a") != a:
            contenu = s3.get_object(Bucket="silver", Key="veille/messages.parquet")["Body"].read()
            change_a = time.time() if silver_vu else None                           # None au démarrage : il n'a pas changé sous nos yeux
            silver_vu.update(a=a, octets=len(contenu), lignes=pq.read_metadata(io.BytesIO(contenu)).num_rows, change_a=change_a)
        return dict(silver_vu)
    except (OSError, KeyError, BotoCoreError, ClientError):
        return None


# ---------------------------------------------------------------- Airflow : lancer le DAG veille depuis le dashboard
AIRFLOW = "http://127.0.0.1:8082"
RUNS = "/api/v2/dags/veille/dagRuns"


def appeler_airflow(methode: str, chemin: str, **options) -> dict:
    """Un appel à l'API REST d'Airflow : on échange le mot de passe contre un jeton, puis on fait la demande avec."""
    import requests
    try:
        env = dict(l.strip().split("=", 1) for l in FICHIER_ENV.read_text().splitlines() if "=" in l)
        jeton = requests.post(f"{AIRFLOW}/auth/token", json={"username": "veille", "password": env["AIRFLOW_PASSWORD"]}, timeout=5)
        jeton.raise_for_status()
        reponse = requests.request(methode, AIRFLOW + chemin, timeout=5, **options,
                                   headers={"Authorization": f"Bearer {jeton.json()['access_token']}"})
        reponse.raise_for_status()
        return reponse.json()
    except (OSError, KeyError, ValueError):               # les erreurs de requests sont des OSError
        raise HTTPException(502, "Airflow ne répond pas")


@app.get("/api/dag")
def etat_dag() -> dict:
    """Le dernier lancement du DAG veille et l'état de chaque tâche."""
    runs = appeler_airflow("GET", RUNS, params={"order_by": "-run_after", "limit": 1})["dag_runs"]
    if not runs:
        return {"etat": None, "debut": None, "taches": {}}
    taches = appeler_airflow("GET", f"{RUNS}/{runs[0]['dag_run_id']}/taskInstances")["task_instances"]
    return {"etat": runs[0]["state"], "debut": runs[0]["start_date"], "taches": {t["task_id"]: t["state"] for t in taches}}


@app.post("/api/dag")
def lancer_dag(x_dashboard: str | None = Header(default=None)) -> dict:
    """Le bouton « Lancer le DAG ». L'en-tête X-Dashboard est obligatoire : un autre site ouvert dans le navigateur
    ne peut pas l'ajouter sans notre accord, donc il ne peut pas lancer le DAG à notre place."""
    if x_dashboard is None:
        raise HTTPException(403, "en-tête X-Dashboard manquant")
    if etat_dag()["etat"] in ("queued", "running"):
        raise HTTPException(409, "un lancement est déjà en cours")
    return {"lance": appeler_airflow("POST", RUNS, json={"logical_date": None})["dag_run_id"]}


# ---------------------------------------------------------------- validation (appelée par surveiller)
TOPIC_DLQ = "bluesky.veille.v1.dlq"                       # les messages rejetés, avec le motif


def lire_source(valeur: bytes) -> str:
    """Le champ « source » d'un message, ou « ? » s'il est illisible : un message cassé ne doit pas arrêter la surveillance."""
    try:
        return str(json.loads(valeur).get("source", "?"))
    except (TypeError, ValueError, AttributeError):       # message vide, JSON cassé, ou JSON qui n'est pas un objet
        return "?"


def mesurer_validation(admin: AdminClient) -> dict:
    """Le lag de valider.py, la taille de la DLQ et de la quarantaine."""
    lag = mesurer_lag(admin, TOPIC_VEILLE, GROUPE_VALIDATION)
    tp = TopicPartition(TOPIC_DLQ, 0)                     # la DLQ n'a qu'une partition
    rejets = admin.list_offsets({tp: OffsetSpec.latest()}, request_timeout=3)[tp].result().offset
    try:
        objets = [o for page in connecter_minio().get_paginator("list_objects_v2").paginate(Bucket="quarantine") for o in page.get("Contents", [])]
        quarantaine = {"fichiers": len(objets), "a": max((o["LastModified"].timestamp() for o in objets), default=None)}
    except ClientError as e:                              # le bucket est créé au premier rejet
        quarantaine = {"fichiers": 0, "a": None} if e.response["Error"]["Code"] == "NoSuchBucket" else None
    except (OSError, KeyError, BotoCoreError):
        quarantaine = None
    return {"lag": lag, "rejets": rejets, "quarantaine": quarantaine}


@app.get("/api/rejets")
def derniers_rejets() -> list:
    """Les 20 derniers messages de la DLQ, avec leur motif. assign() : ni groupe, ni commit, on ne fait que regarder."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"{GROUPE}-rejets", "enable.auto.commit": False, "broker.address.family": "v4"})
    try:
        debut, fin = consumer.get_watermark_offsets(TopicPartition(TOPIC_DLQ, 0), timeout=3)
        depart, rejets, limite = max(debut, fin - 20), [], time.time() + 5
        consumer.assign([TopicPartition(TOPIC_DLQ, 0, depart)])
        while depart < fin and len(rejets) < fin - depart and time.time() < limite:
            for msg in consumer.consume(20, timeout=0.5):
                if not msg.error():
                    rejet = json.loads(msg.value())
                    original = rejet["original"] if isinstance(rejet["original"], str) else json.dumps(rejet["original"], ensure_ascii=False)
                    rejets.append({"motif": rejet["error"], "a": rejet["failed_at"], "origine": rejet["origine"], "original": original[:300]})
        return rejets[::-1]
    except KafkaException:
        raise HTTPException(502, "Kafka ne répond pas")
    finally:
        consumer.close()


# ---------------------------------------------------------------- onglet Monitoring
@app.get("/api/metriques")
def metriques() -> dict:
    """Fraîcheur, volume, latence et taux de rejet : les calculs sont dans metriques.py."""
    from metriques import mesurer
    try:
        return mesurer(connecter_minio())
    except (OSError, KeyError, BotoCoreError, ClientError):
        raise HTTPException(502, "MinIO ne répond pas")


@app.get("/api/alertes")
def alertes_en_cours() -> dict:
    """Les alertes en cours, avec quoi faire. Les règles sont dans alertes.py."""
    from alertes import alertes, lire_journal
    try:
        mesures = metriques()
    except HTTPException:                                 # MinIO arrêté : on montre quand même les échecs de tâche
        mesures = None
    return alertes(mesures, lire_journal())


@app.get("/api/logs")
def logs(niveau: str = "", script: str = "", lancement: str = "", texte: str = "") -> dict:
    """Les 200 dernières lignes de data/logs.jsonl qui correspondent aux filtres, la plus récente d'abord."""
    fichier = BASE.parent / "logs.jsonl"                  # écrit par journal.py, utilisé par tous les scripts
    lignes = [json.loads(ligne) for ligne in fichier.read_text().splitlines()] if fichier.exists() else []
    cherche = texte.strip().lower()
    gardees = [l for l in lignes if (not niveau or l["level"] == niveau) and (not script or l["script"] == script)
               and (not lancement or l["lancement"] == lancement) and (not cherche or cherche in json.dumps(l, ensure_ascii=False).lower())]
    return {"total": len(gardees), "scripts": sorted({l["script"] for l in lignes}), "lignes": gardees[:-201:-1]}
