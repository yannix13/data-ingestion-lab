"""Étape A3 — le backend de l'interface React (dossier ui/). Construit à partir de api.py (A2).

Différence avec api.py : on n'envoie plus chaque message au navigateur (~450/s), on AGRÈGE.
    thread Kafka  : poll → met à jour des compteurs en mémoire (sous un verrou) ; toutes les 2 s, mesure le lag de g_stockage
    boucle asyncio: toutes les secondes, prend une photo des compteurs → UN message « tick » JSON → tous les onglets
Pourquoi : un graphique n'a pas besoin de 450 mises à jour par seconde ; le calcul est fait une fois ici, pas dans chaque onglet.

Groupe Kafka « dashboard-live » (≠ « dashboard » de api.py : on peut lancer les deux en même temps). Pas de commit.

Lancer (depuis ~/data-ingestion-lab, .venv activé, bluesky-kafka démarré) :
    uvicorn live:app --app-dir bluesky_project/consumers/dashboard --host 127.0.0.1 --port 8001 --timeout-graceful-shutdown 2
puis l'interface :
    cd bluesky_project/consumers/dashboard/ui && npm run dev      → http://127.0.0.1:5173/
"""
import asyncio
import json
import threading
import time
from collections import Counter, deque
from contextlib import asynccontextmanager

from confluent_kafka import Consumer, TopicPartition, ConsumerGroupTopicPartitions
from confluent_kafka.admin import AdminClient, OffsetSpec
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

TOPIC = "bluesky.jetstream.v1"
GROUPE_SURVEILLE = "g_stockage"         # le groupe dont on affiche le lag (Salle des machines)
BOOTSTRAP = "localhost:9092"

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
    """Les compteurs partagés entre le thread Kafka (qui écrit) et la boucle asyncio (qui lit chaque seconde).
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
        self.lag: dict = {"groupe": GROUPE_SURVEILLE, "etat": "?", "membres": 0, "partitions": [], "total": None}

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
            }
            self.fenetre = 0
            self.type_fenetre.clear()
            self.part_fenetre = [0] * len(self.part_fenetre)
            return tick


stats = Stats()


def compter_partitions(admin: AdminClient) -> int:
    """Le nombre de partitions du topic, lu dans les métadonnées du broker (rien d'écrit en dur)."""
    return len(admin.list_topics(TOPIC, timeout=5).topics[TOPIC].partitions)


def mesurer_lag(admin: AdminClient) -> dict:
    """Le lag de GROUPE_SURVEILLE, calculé comme `kafka-consumer-groups --describe` :
    LAG = fin de la partition (high watermark) − dernier offset commité par le groupe."""
    tps = [TopicPartition(TOPIC, p) for p in range(compter_partitions(admin))]

    # 1. Les commits du groupe surveillé (lus dans __consumer_offsets)
    reponse = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(GROUPE_SURVEILLE, tps)])
    commits = {}
    for tp in reponse[GROUPE_SURVEILLE].result(timeout=3).topic_partitions:
        commits[tp.partition] = tp.offset                 # -1001 = aucun commit sur cette partition

    # 2. Le début (low watermark) et la fin (high watermark) de chaque partition
    reponse = admin.list_offsets({tp: OffsetSpec.earliest() for tp in tps}, request_timeout=3)
    debuts = {tp.partition: f.result().offset for tp, f in reponse.items()}
    reponse = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}, request_timeout=3)
    fins = {tp.partition: f.result().offset for tp, f in reponse.items()}

    # 3. L'état du groupe et son nombre de membres
    etat, membres = "INCONNU", 0
    try:
        d = admin.describe_consumer_groups([GROUPE_SURVEILLE])[GROUPE_SURVEILLE].result(timeout=3)
        etat, membres = d.state.name, len(d.members)      # STABLE, EMPTY, PREPARING_REBALANCING…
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
    return {"groupe": GROUPE_SURVEILLE, "etat": etat, "membres": membres, "partitions": parts, "total": total}


# ---------------------------------------------------------------- thread Kafka
def lire_kafka() -> None:
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "dashboard-live",
        "auto.offset.reset": "latest",      # le direct seulement
        "enable.auto.commit": False,
    })
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    stats.fixer_partitions(compter_partitions(admin))
    consumer.subscribe([TOPIC])
    print("[kafka] abonné à", TOPIC)
    prochain_lag = 0.0
    try:
        while not arret.is_set():
            if time.time() >= prochain_lag:               # toutes les 2 s : la Salle des machines
                try:
                    lag = mesurer_lag(admin)
                    with stats.verrou:
                        stats.lag = lag
                except Exception as e:
                    print("[lag] erreur :", e)
                prochain_lag = time.time() + 2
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
    thread = threading.Thread(target=lire_kafka, name="kafka", daemon=True)
    thread.start()
    yield
    arret.set()
    thread.join(timeout=5)
    tache.cancel()


app = FastAPI(lifespan=lifespan)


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
