"""Étape A2 — le backend du dashboard, version WEB : lit Kafka et pousse chaque événement aux onglets par WebSocket.
⭐ VERSION PÉDAGOGIQUE (A2), gardée pour comprendre le pont thread → asyncio. L'interface React (A3) utilise live.py (même dossier), qui agrège au lieu de tout pousser.
Construit à partir de test-terminal.py (A1, version terminal, même dossier) : même boucle poll, mais au lieu de print()
les messages partent vers le navigateur. ⚠ Même groupe « dashboard » : ne pas lancer les deux en même temps.

Un seul processus, deux threads :
    thread Kafka      : while True: consumer.poll(1.0)  (bloquant → il a son propre thread)
                        chaque message est déposé dans une file asyncio (le « pont »)
    thread principal  : la boucle asyncio de FastAPI
                        - accepte les onglets sur /ws et les range dans `onglets`
                        - une tâche `diffuseur` vide la file et envoie chaque message à tous les onglets

Lancer (depuis ~/data-ingestion-lab, .venv activé, bluesky-kafka démarré) :
    uvicorn api:app --app-dir bluesky_project/consumers/dashboard --host 127.0.0.1 --port 8000 --timeout-graceful-shutdown 2

Avec la page web : ouvrir http://127.0.0.1:8000/ dans le navigateur (route GET / plus bas).

Tester sans page web (client WebSocket en ligne de commande fourni par la librairie websockets) :
    python -m websockets ws://127.0.0.1:8000/ws
Et lancer le producer dans un autre terminal pour que des messages arrivent.

ORDRE D'EXÉCUTION — on n'appelle aucune de nos fonctions nous-mêmes : c'est uvicorn / FastAPI qui le fait.
    1. `uvicorn api:app` démarre UN processus (il naît avec son thread principal) et crée la boucle asyncio.
    2. uvicorn importe ce fichier : Python le lit de haut en bas, UNE fois.
         - imports, TOPIC, `onglets`, `arret` : créés
         - chaque `def` CRÉE une fonction, sans l'exécuter
         - @asynccontextmanager prépare lifespan          (ne l'exécute pas)
         - app = FastAPI(lifespan=lifespan)                (donne lifespan à FastAPI, ne l'exécute pas)
         - @app.websocket("/ws") range connexion sous /ws  (ne l'exécute pas)
    3. Le serveur démarre : FastAPI exécute lifespan() jusqu'au `yield` :
         - crée la file
         - create_task(diffuseur(file)) : diffuseur tourne en tâche de fond dans la boucle asyncio
         - thread.start() : naissance du thread Kafka, qui exécute lire_kafka(loop, file)
    4. Le serveur tourne (lifespan est en pause sur `yield`) :
         - thread Kafka : poll → texte → déposé dans la file
         - diffuseur    : prend le texte dans la file → l'envoie à chaque onglet
         - chaque fois qu'un onglet ouvre /ws : FastAPI appelle connexion(ws)
    5. Ctrl+C : FastAPI reprend lifespan après le `yield` : arret.set(), join, cancel → fin.

RAPPEL — décorateur :
    @deco
    def f(): ...
  revient à écrire `f = deco(f)` juste après le def : `deco` s'exécute tout de suite (à la lecture du fichier),
  il reçoit la fonction f SANS l'appeler (souvent pour la ranger quelque part). f sera appelée plus tard, par
  quelqu'un d'autre. Le décorateur, c'est ce qui suit le @ ; f est une fonction normale (la fonction « décorée »).
"""
import asyncio
import json
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from confluent_kafka import Consumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

TOPIC = "bluesky.jetstream.v1"

# La page web : bluesky_project/consumers/dashboard/static/index.html (chemin calculé depuis ce fichier, pas depuis le dossier où on lance uvicorn).
PAGE = Path(__file__).parent / "static" / "index.html"

# Les onglets connectés. Partagé par tout le processus : c'est pour ça qu'on reste à 1 processus (pas de --workers).
onglets: set[WebSocket] = set()

# `arret` contient un booléen partagé entre les deux threads, à False au départ.
# À l'arrêt du serveur, lifespan() le passera à True (arret.set()) → le thread Kafka sortira de sa boucle.
arret = threading.Event()


# ---------------------------------------------------------------- thread Kafka
def lire_kafka(loop: asyncio.AbstractEventLoop, file: asyncio.Queue) -> None:
    """Appelée par : le thread Kafka, au thread.start() de lifespan (étape 3). C'est la SEULE fonction du thread Kafka.
    Tourne dans le thread Kafka. Même boucle que test-terminal.py (même dossier), mais au lieu de print()
    elle dépose chaque message dans la file de la boucle asyncio."""
    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": "dashboard",            # le même groupe que la version terminal : ne pas lancer les deux en même temps
        "auto.offset.reset": "latest",      # le direct : seulement les messages qui arrivent après le démarrage
        "enable.auto.commit": False,        # pas de commit : un affichage n'a rien à rattraper
    })
    consumer.subscribe([TOPIC])
    print("[kafka] abonné à", TOPIC)
    try:
        while not arret.is_set():
            msg = consumer.poll(1.0)        # bloque CE thread au plus 1 s ; la boucle asyncio, elle, reste libre
            if msg is None:
                continue
            if msg.error():
                print("[kafka] ERREUR", msg.error())
                continue
            enveloppe = json.loads(msg.value())
            # Ce qu'on envoie au navigateur : juste de quoi afficher une ligne (pas le payload complet).
            texte = json.dumps({
                "partition": msg.partition(),
                "offset": msg.offset(),
                "event_type": enveloppe["event_type"],
                "event_time": enveloppe["event_time"],
            })
            # LE PONT. On est dans le thread Kafka : on n'a pas le droit de toucher directement à la file asyncio
            # (elle appartient au thread principal). call_soon_threadsafe demande à la boucle d'exécuter
            # file.put_nowait(texte) elle-même, dès qu'elle a la main.
            loop.call_soon_threadsafe(file.put_nowait, texte)
    finally:
        consumer.close()                    # quitte le groupe tout de suite (pas d'attente de 45 s)
        print("[kafka] consumer fermé")


# ---------------------------------------------------------------- thread principal (asyncio)
async def diffuseur(file: asyncio.Queue) -> None:
    """Appelée par : la boucle asyncio, après le create_task(...) de lifespan (étape 3). Tourne jusqu'à l'arrêt.
    Tâche asyncio : prend les messages dans la file, un par un, et les envoie à chaque onglet.
    Une seule tâche envoie → jamais deux envois en même temps sur le même WebSocket."""
    while True:
        texte = await file.get()            # attend un message SANS bloquer : la boucle sert les onglets en attendant
        for ws in list(onglets):            # list() : copie, car `onglets` peut changer pendant les await
            try:
                await ws.send_text(texte)
            except Exception:               # onglet fermé brutalement entre-temps : on l'oublie
                onglets.discard(ws)


# Décorateur importé de contextlib (bibliothèque standard). Il transforme lifespan en un bloc « avant / après » :
# le code avant `yield` = démarrage du serveur, le code après `yield` = arrêt.
# Appelée par : FastAPI, au démarrage puis à l'arrêt (parce qu'on la lui donne plus bas : FastAPI(lifespan=lifespan)).
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Ce qui se passe au démarrage (avant yield) et à l'arrêt (après yield) du serveur."""
    loop = asyncio.get_running_loop()       # la boucle asyncio du thread principal
    file: asyncio.Queue = asyncio.Queue()   # le pont entre le thread Kafka et la boucle
    tache = asyncio.create_task(diffuseur(file))
    thread = threading.Thread(target=lire_kafka, args=(loop, file), name="kafka", daemon=True)
    thread.start()
    yield                                   # ← le serveur tourne ici
    arret.set()                             # Ctrl+C : on prévient le thread Kafka…
    thread.join(timeout=5)                  # …et on attend qu'il ait fermé son consumer (au plus 5 s)
    tache.cancel()


# L'application. `lifespan` est passée SANS parenthèses : on donne la fonction à FastAPI, qui l'appellera lui-même.
# C'est cet objet `app` que uvicorn cherche quand on tape `uvicorn api:app` (fichier api.py, variable app).
app = FastAPI(lifespan=lifespan)


# Route HTTP classique : GET / renvoie la page. Le navigateur charge la page ici, puis la page ouvre elle-même le WebSocket /ws.
# Même principe que @app.websocket : le décorateur range `page` sous GET /, FastAPI l'appelle à chaque chargement de la page.
@app.get("/")
async def page() -> FileResponse:
    return FileResponse(PAGE)               # envoie le fichier tel quel, avec Content-Type: text/html


# Décorateur fourni par FastAPI : range `connexion` sous la route /ws, SANS l'exécuter.
# Équivaut à app.add_api_websocket_route("/ws", connexion) ; en Express : app.get('/ws', connexion).
# Appelée par : FastAPI, une fois par onglet qui se connecte sur /ws (3 onglets = 3 appels, qui tournent en même temps).
@app.websocket("/ws")
async def connexion(ws: WebSocket) -> None:
    """Appelée une fois par onglet. Reste « vivante » tant que l'onglet est ouvert."""
    await ws.accept()                       # le « 101 Switching Protocols »
    onglets.add(ws)
    print(f"[ws] onglet connecté ({len(onglets)} ouvert(s))")
    try:
        while True:
            await ws.receive_text()         # attend que l'onglet parle ou se ferme (on n'utilise pas encore ce qu'il dit)
    except WebSocketDisconnect:
        pass
    finally:
        onglets.discard(ws)
        print(f"[ws] onglet fermé ({len(onglets)} ouvert(s))")
