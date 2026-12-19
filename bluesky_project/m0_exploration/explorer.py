"""M0 — Explorer l'API Bluesky Jetstream AVANT d'écrire le producer.

But : regarder les vraies données pour choisir, preuves à l'appui :
  - la clé de partition (did ? collection ?),
  - les champs à garder dans le payload,
  - la formule de l'event_id,
  - les champs utiles aux panneaux de l'app (langues, hashtags, post liké).

Trois commandes, à lancer dans l'ordre (depuis ~/data-ingestion-lab, .venv activé) :
    python bluesky_project/m0_exploration/explorer.py capture 30   # ① enregistre 30 s de flux brut dans data/capture.jsonl
    python bluesky_project/m0_exploration/explorer.py analyser     # ② inventaire de la capture (rien n'est envoyé sur le réseau)
    python bluesky_project/m0_exploration/explorer.py cursor       # ③ se reconnecte « dans le passé » avec le paramètre cursor

Rien ici ne touche à Kafka : c'est uniquement de l'observation de la source.
Les textes des posts ne sont jamais affichés : on montre la STRUCTURE (noms de champs + types), pas le contenu.
"""
import asyncio
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime

import websockets

URL = "wss://jetstream2.us-east.bsky.network/subscribe"   # serveur public Jetstream, sans clé d'API
DOSSIER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")   # bluesky_project/data/
CAPTURE = os.path.join(DOSSIER, "capture.jsonl")           # une ligne = un événement JSON brut


# ─────────────────────────────── ① CAPTURE ───────────────────────────────
async def capturer(secondes):
    """Ouvre le WebSocket et écrit chaque message reçu, tel quel, dans capture.jsonl."""
    os.makedirs(DOSSIER, exist_ok=True)
    n = 0
    # Le serveur POUSSE les événements dès qu'on est connecté : on n'a rien à demander (pattern push).
    # `async with` pour le WebSocket (asynchrone), `with` classique pour le fichier : les deux ne se mélangent pas sur une ligne.
    async with websockets.connect(URL, user_agent_header="kafka-learning-lab/0.1") as ws:
        with open(CAPTURE, "w") as f:
            debut = time.time()
            while time.time() - debut < secondes:
                brut = await ws.recv()        # attend le prochain message poussé par le serveur (texte JSON)
                f.write(brut + "\n")          # on stocke le brut, sans rien transformer : l'analyse se fera après
                n += 1
                if n % 2000 == 0:
                    print(f"  … {n} événements reçus")
    print(f"Capture terminée : {n} événements en {secondes} s → {n / secondes:.0f}/s")
    print(f"Fichier : {CAPTURE}")


# ─────────────────────────────── ② ANALYSE ───────────────────────────────
def lire_capture():
    with open(CAPTURE) as f:
        return [json.loads(ligne) for ligne in f]


def structure(obj, prefixe=""):
    """Transforme un événement en liste de chemins de champs avec leur type.
    Ex. {"commit": {"record": {"text": "..."}}} → ["commit.record.text : str"]
    → on voit la forme des données sans afficher leur contenu."""
    chemins = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            chemins += structure(v, f"{prefixe}{k}.")
    elif isinstance(obj, list):
        chemins.append(f"{prefixe[:-1]} : list[{len(obj)}]")
        if obj:                                   # on regarde la forme du 1er élément seulement
            chemins += structure(obj[0], f"{prefixe[:-1]}[0].")
    else:
        chemins.append(f"{prefixe[:-1]} : {type(obj).__name__}")
    return chemins


def titre(t):
    print(f"\n{'═' * 70}\n {t}\n{'═' * 70}")


def analyser():
    evts = lire_capture()
    duree = (evts[-1]["time_us"] - evts[0]["time_us"]) / 1_000_000   # time_us = microsecondes depuis 1970
    commits = [e for e in evts if e["kind"] == "commit"]

    titre("1. VOLUME")
    print(f"{len(evts)} événements sur {duree:.1f} s (horloge Bluesky) → {len(evts) / duree:.0f} événements/s")

    titre("2. LES TROIS SORTES D'ÉVÉNEMENTS (champ kind)")
    for k, n in Counter(e["kind"] for e in evts).most_common():
        print(f"  {k:<10} {n:>6}  ({n / len(evts):.1%})")

    titre("3. COMMITS : collection × opération")
    paires = Counter((c["commit"]["collection"], c["commit"]["operation"]) for c in commits)
    for (col, op), n in paires.most_common(15):
        print(f"  {col:<32} {op:<7} {n:>6}  ({n / len(commits):.1%})")

    titre("4. STRUCTURE D'UN EXEMPLE DE CHAQUE SORTE (champs et types, pas les valeurs)")
    vus = set()
    for e in evts:
        sorte = e["kind"] if e["kind"] != "commit" else f"commit / {e['commit']['collection']} / {e['commit']['operation']}"
        if sorte in vus or not any(s in sorte for s in ("identity", "account", "feed.post", "feed.like")):
            continue
        vus.add(sorte)
        print(f"\n  ▶ {sorte}")
        for chemin in structure(e):
            print(f"      {chemin}")

    titre("5. CHAMPS TOUJOURS PRÉSENTS / OPTIONNELS (posts créés)")
    posts = [c for c in commits if c["commit"]["collection"] == "app.bsky.feed.post" and c["commit"]["operation"] == "create"]
    presence = Counter()
    for p in posts:
        presence.update({ch.split(" : ")[0] for ch in structure(p)})   # set : un champ compté 1 fois par post
    for champ, n in sorted(presence.items(), key=lambda x: -x[1])[:25]:
        print(f"  {n / len(posts):>6.1%}  {champ}")

    titre("6. CHOIX DE LA CLÉ : combien de comptes (did) distincts ?")
    dids = Counter(e["did"] for e in evts)
    print(f"  {len(dids)} comptes distincts pour {len(evts)} événements")
    print("  Les 5 comptes les plus actifs (part du trafic total) :")
    for did, n in dids.most_common(5):
        print(f"    {did[:28]}…  {n:>5}  ({n / len(evts):.2%})")
    print("  → si aucun compte ne pèse lourd, did répartit bien la charge sur les partitions.")
    print("  Comparaison, clé = collection :")
    cols = Counter(c["commit"]["collection"] for c in commits)
    col, n = cols.most_common(1)[0]
    print(f"    {col} = {n / len(commits):.1%} des commits → une seule partition prendrait tout ça (hot partition)")

    titre("7. UNICITÉ : (did, collection, rkey, time_us) identifie-t-il un événement ?")
    cles = Counter((e["did"], e.get("commit", {}).get("collection"), e.get("commit", {}).get("rkey"), e["time_us"]) for e in evts)
    doublons = sum(1 for n in cles.values() if n > 1)
    print(f"  {len(cles)} combinaisons distinctes pour {len(evts)} événements → {doublons} collision(s)")
    print("  time_us seul :", "unique" if len(set(e["time_us"] for e in evts)) == len(evts) else "PAS unique (plusieurs évts à la même microseconde)")

    titre("8. POUR L'APP : langues, hashtags, posts likés")
    langs = Counter(l for p in posts for l in p["commit"]["record"].get("langs", []))
    print("  Langues des posts :", ", ".join(f"{l} {n}" for l, n in langs.most_common(8)))
    tags = Counter(
        f["tag"].lower()
        for p in posts
        for facet in p["commit"]["record"].get("facets", [])
        for f in facet.get("features", [])
        if f.get("$type") == "app.bsky.richtext.facet#tag"
    )
    print(f"  Hashtags : {sum(tags.values())} au total ; top :", ", ".join(f"#{t} {n}" for t, n in tags.most_common(8)))
    likes = [c for c in commits if c["commit"]["collection"] == "app.bsky.feed.like" and c["commit"]["operation"] == "create"]
    likes_par_post = Counter(l["commit"]["record"]["subject"]["uri"] for l in likes)
    print(f"  Likes : {len(likes)} likes sur {len(likes_par_post)} posts différents ; "
          f"le post le plus liké en {duree:.0f} s en a reçu {likes_par_post.most_common(1)[0][1]}")

    titre("9. HORLOGES : délai entre l'action sur Bluesky et la réception")
    delais = []
    for p in posts:
        try:   # createdAt est écrit par l'appli de l'utilisateur : format parfois exotique → on ignore ceux qui ne se lisent pas
            cree = datetime.fromisoformat(p["commit"]["record"]["createdAt"].replace("Z", "+00:00")).timestamp()
        except (KeyError, ValueError):
            continue
        delais.append(p["time_us"] / 1e6 - cree)   # secondes entre « posté » et « vu par Jetstream »
    delais.sort()
    if delais:
        print(f"  createdAt (horloge de l'appli de l'utilisateur) vs time_us (horloge Jetstream), sur {len(delais)} posts :")
        print(f"    médiane {delais[len(delais) // 2]:.1f} s · min {delais[0]:.1f} s · max {delais[-1]:.1f} s")
        print("  → un écart négatif = horloge du téléphone en avance : on ne peut pas faire confiance à createdAt seul.")


# ─────────────────────────────── ③ CURSOR ───────────────────────────────
async def tester_cursor():
    """Se reconnecte en demandant les événements à partir d'un instant passé (cursor = un time_us).
    Si on retrouve les événements de la capture, le cursor joue le même rôle qu'un offset Kafka : reprendre où on en était."""
    evts = lire_capture()
    repere = evts[len(evts) // 2]                       # un événement au milieu de la capture
    cursor = repere["time_us"]
    attendus = {(e["did"], e["time_us"]) for e in evts if e["time_us"] >= cursor}
    print(f"Reconnexion avec cursor={cursor} (≈ il y a {time.time() - cursor / 1e6:.0f} s)")
    retrouves, n = 0, 0
    async with websockets.connect(f"{URL}?cursor={cursor}", user_agent_header="kafka-learning-lab/0.1") as ws:
        while n < 500:
            e = json.loads(await ws.recv())
            n += 1
            retrouves += (e["did"], e["time_us"]) in attendus
    print(f"Sur les 500 premiers événements rejoués : {retrouves} étaient déjà dans la capture.")
    print("→ proche de 500 : le serveur a bien rejoué le passé depuis cet instant.")


if __name__ == "__main__":
    commande = sys.argv[1] if len(sys.argv) > 1 else ""
    if commande == "capture":
        asyncio.run(capturer(int(sys.argv[2]) if len(sys.argv) > 2 else 30))
    elif commande == "analyser":
        analyser()
    elif commande == "cursor":
        asyncio.run(tester_cursor())
    else:
        print(__doc__)
