# Side quests — comprendre la « couche basse » (processus, threads, sockets, async)

Noté le 07/12/2026, pendant A2 (dashboard FastAPI + WebSocket du projet Bluesky).
Point de départ : en dev web PHP/JS, on ne se confronte jamais aux processus, aux threads ni à la boucle d'événements :
le serveur (Apache, PHP-FPM, Express) le fait à notre place. Le principe : **construire soi-même ce que les frameworks cachent, puis le faire casser.**
Du plus formateur au plus annexe.

## ① Un serveur HTTP à la main, en 4 versions (le plus formateur)

En Python avec le module `socket` (`bind`, `listen`, `accept`, `recv`, `send`), ~50 lignes par version :

1. **Synchrone** : une route `/lent` qui fait `sleep(5)`. Ouvrir 2 onglets → le 2e attend le 1er.
2. **Un thread par connexion** : réglé. Puis lancer 2 000 connexions et regarder la mémoire.
3. **Un processus par connexion** (`fork`) : le modèle d'Apache prefork / PHP.
4. **asyncio** : un seul fil, des milliers de connexions. Remplacer `await asyncio.sleep` par `time.sleep` → tout gèle
   (exactement le problème du `poll()` bloquant dans FastAPI, A2).

Observer chaque version avec `htop`, `ps -eLf` (threads), `ss -tn` (connexions ouvertes).
Pour voir les appels système sous Python : `strace -f -e trace=network,process python serveur.py`.

Python ou C ? Le module `socket` de Python est une fine couche sur les mêmes appels système que le C (mêmes noms).
Faire d'abord les 4 versions en Python (on se concentre sur les concepts), regarder les appels avec `strace`,
puis éventuellement une 5e version en C avec `epoll` (ce qu'utilisent nginx, Node et asyncio sous Linux).

## ② Observer de vrais serveurs sur le VPS

`ps -ef --forest` : l'arbre des processus de nginx, des conteneurs, d'uvicorn. Combien de processus, combien de threads
(`ps -eLf`, colonne NLWP), qui est le parent de qui. Une heure, très parlant.

## ③ Une mini file de tâches avec `multiprocessing`

Un processus distribue des tâches, 4 workers les exécutent. Tuer un worker au milieu d'une tâche : que devient-elle ?
C'est le principe de Celery (bonus B3).

## ④ Un mini « Kafka » en fichier

Un fichier en ajout seul (append-only), un écrivain, deux lecteurs qui retiennent chacun leur offset.
On y retrouve offsets, rétention, lag (lien direct avec le cours).

## Lectures (gratuites, en ligne)

- *Operating Systems: Three Easy Pieces* : chapitres processus, threads, concurrence.
- *Beej's Guide to Network Programming* : les sockets (en C).
