# kafka_jeux : avancement

Une mini-app de révision Kafka : des QCM et des mini-jeux. Pas de serveur : ouvrir `index.html` dans un navigateur.

| Fichier | Rôle |
|---|---|
| `index.html` | Accueil (catégories, scores, modes) + moteur des QCM |
| `questions.js` | Toutes les questions (format expliqué en tête de fichier) |
| `style.css` | Style commun : look « cahier de jeux » coloré depuis le 01/12 (polices Nunito + Baloo 2) |
| `commun.js` | Outils des jeux : mémoire du navigateur, défis |
| `jeu_*.html` | Les 5 mini-jeux |

## 29/11/2026 : QCM faits

- **14 QCM, 147 questions**, en 4 catégories :
  - **globaux** n°1 à 3 : examens blancs sur les thèmes garantis ;
  - **ciblés** n°1 à 6 : partitions, producer, consumer, garanties, groupes et lag, architecture ;
  - **labos** n°1 et 2 : vrais logs, trouver le bug ;
  - **bonus** n°1 à 3 : disque, réplication, enveloppe et DLQ.
- **Modes** : entraînement (correction après chaque question) ou examen (correction à la fin).
  Il y a aussi « Mes erreurs », qui contient les questions ratées (une question réussie en sort), et « 20 questions au hasard ».
- **Choix mélangés** à chaque partie. **Un clic = réponse validée** (depuis le 01/12) : correction immédiate en entraînement, question suivante en examen. Les questions à plusieurs bonnes réponses (cases à cocher) gardent le bouton « Valider ». Au clavier : A–E pour répondre.
- **Mémoire** : le navigateur garde le meilleur score par QCM, les questions ratées et les questions vues (`localStorage`).
- **Testé** dans Chromium headless : une partie en entraînement, une en examen, le meilleur score enregistré, « Mes erreurs », l'affichage mobile.

## 29/11/2026 (suite) : fond blanc + les 5 mini-jeux

Pas de backend : chaque jeu est une simulation qui calcule tout dans le navigateur (aucune donnée à partager ni à stocker côté serveur).

| Jeu | Ce qu'on manipule | Défis |
|---|---|---|
| `jeu_crash.html` | ordre traiter / commit, INSERT ou UPSERT, `kill -9` à n'importe quelle étape | 5 |
| `jeu_acks.html` | 3 brokers, `acks`, `min.insync.replicas`, élection unclean, arrêt / redémarrage de brokers | 5 |
| `jeu_groupes.html` | temps réel : ajouter, `close()` ou `kill -9` des consumers, partitions, range / roundrobin, lag ; défi de prédiction | 5 |
| `jeu_partitions.html` | vrai murmur2 (vérifié sur les tests de Kafka) et CRC32, répartition de 1 200 relevés, passage de 3 à 6, énigmes | 5 |
| `jeu_listeners.html` | où tourne le client, bootstrap, adresses annoncées (compose du cours / TP1) ; 8 scénarios à prédire | 8 |

L'accueil affiche le nombre de défis réussis par jeu. Testé dans Chromium headless : 38 vérifications (résultats attendus de chaque scénario et validation des défis).

## Idées pour la suite

- Un « mode réel » optionnel : un petit backend (FastAPI) qui parle au vrai `lab-kafka` pour comparer la simulation et la réalité.
- Ajouter des QCM sur les séances 3 à 7 (connecteurs, Airflow, monitoring, validation).

## 01/12/2026 : en ligne sur claude.ai

- Publiée (privée) : https://claude.ai/artifact/VXZBLakB6EcZJ9aenyf4qX
- Pour publier, on fait une copie où `index.html` n'a plus `<!DOCTYPE>`, `<html>`, `<head>` ni `<body>` : claude.ai ajoute lui-même cette enveloppe. Les autres fichiers sont envoyés tels quels.
- `confirm()` est bloqué sur claude.ai, donc les boutons « Quitter » et « Tout effacer » demandent maintenant un 2e clic pour confirmer.
- Les scores sont gardés **par navigateur** : ceux du PC et ceux du téléphone ne se partagent pas.
