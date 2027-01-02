# Journal d'apprentissage infra — VPS yannis-devweb.cloud

## 11 novembre 2026

### Panne nginx-gateway (site down 12 jours)

**Ce qui s'est passé**
Le conteneur `nginx-gateway` était en `Exited (128)` depuis le 30 octobre.
Cause : certbot (renouvellement SSL) tourne en mode **standalone** — il ouvre son propre serveur sur le port 80.
Problème : nginx occupe déjà le port 80. Deux process ne peuvent pas écouter sur le même port → conflit → nginx ne redémarre pas.

**Ce qu'on a appris**
- Exit code 128 sur Docker = erreur réseau (port déjà pris)
- `docker inspect <conteneur>` donne la raison exacte de l'échec
- `restart: unless-stopped` ne suffit pas si le port est toujours occupé au moment du retry
- Certbot a deux modes : **standalone** (prend le port 80, incompatible avec nginx) et **webroot** (dépose un fichier, nginx reste UP)
- Les certificats Let's Encrypt expirent tous les 90 jours, certbot renouvelle quand il reste < 30 jours

---

### Déconnexions SSH fréquentes

**Ce qui s'est passé**
La connexion SSH coupait après ~1 minute d'inactivité.
Cause probable : OVH (ou la box) a un timeout NAT court (~60s). Quand le terminal est inactif, la session TCP est coupée côté réseau sans que SSH le sache.

**Ce qu'on a appris**
- SSH keepalive = des petits "je suis encore là ?" envoyés régulièrement pour garder la connexion vivante
- `ClientAliveInterval` (côté serveur) et `ServerAliveInterval` (côté client Mac) doivent être **inférieurs** au timeout NAT du réseau
- 120s n'était pas assez court → on est passé à 30s
- Le fichier de config SSH client est `~/.ssh/config` sur le Mac
- `sudo systemctl reload ssh` applique les changements sans couper les sessions en cours

**Config appliquée**
- Serveur (`/etc/ssh/sshd_config`) : `ClientAliveInterval 30`, `ClientAliveCountMax 40`
- Client Mac (`~/.ssh/config`) : `ServerAliveInterval 30`, `ServerAliveCountMax 40`
- Résultat : timeout à 20 min d'inactivité, keepalive toutes les 30s

---

### Sécurité SSH

**Ce qu'on a découvert**
- 132 894 tentatives de brute force sur le port 22, bloquées par fail2ban
- `authorized_keys` contient 2 clés SSH (perso + github-actions)
- L'auth par mot de passe est encore active (risque potentiel)

**Ce qu'on a appris**
- fail2ban bannit automatiquement les IP qui échouent trop souvent
- Changer le port SSH (ex. 2222) réduit le bruit mais nécessite de s'en souvenir
- Désactiver `PasswordAuthentication` = seules les clés SSH fonctionnent (plus sûr)
- Avant de désactiver les mots de passe, toujours vérifier que la clé est bien dans `authorized_keys`

---

## 13 novembre 2026

### Étape 1 complète — nginx-gateway relancé + certbot webroot

**Ce qu'on a fait**

1. Relancé `nginx-gateway` avec `docker-compose up -d` (tous les autres conteneurs étaient déjà UP)
2. Passé certbot en mode **webroot** pour les deux certificats

**Leçons importantes**

- `docker-compose restart` ne recharge pas les nouveaux volumes ajoutés dans le docker-compose.yml → il faut `docker-compose up -d` pour recréer le conteneur
- Un `return 301` placé directement dans un bloc `server {}` nginx intercepte TOUTES les requêtes, même les `location` qu'on ajoute en dessous. Il faut le mettre dans un `location / {}` pour que les autres locations soient prioritaires
- Les volumes Docker : le conteneur accède en temps réel aux fichiers du VPS, pas une copie au démarrage
- Il existait des hooks certbot dans `/etc/letsencrypt/renewal-hooks/pre/` et `post/` qui arrêtaient nginx avant chaque renouvellement (mode standalone). Ils ont été supprimés car incompatibles avec webroot

**Modifications apportées**

`/home/ubuntu/nginx-gateway/nginx.conf` — les deux blocs HTTP (port 80) ont été modifiés :
```nginx
server {
    listen 80;
    server_name yannis-devweb.cloud www.yannis-devweb.cloud;

    location /.well-known/acme-challenge/ {
        root /var/www/certbot;
    }

    location / {
        return 301 https://$host$request_uri;
    }
}
```
(idem pour requestformat.fr)

`/home/ubuntu/nginx-gateway/docker-compose.yml` — volume ajouté :
```yaml
- /var/www/certbot:/var/www/certbot:ro
```

`/etc/letsencrypt/renewal/yannis-devweb.cloud.conf` et `requestformat.fr.conf` :
```
authenticator = webroot
webroot_path = /var/www/certbot
```

Hooks supprimés :
- `/etc/letsencrypt/renewal-hooks/pre/stop-nginx-gateway.sh`
- `/etc/letsencrypt/renewal-hooks/post/start-nginx-gateway.sh`

Hook mis à jour `/etc/letsencrypt/renewal-hooks/deploy/fix-nginx-permissions.sh` :
```bash
#!/bin/bash
chmod 755 /etc/letsencrypt/live /etc/letsencrypt/archive
docker exec nginx-gateway nginx -s reload
```

Dossier créé sur le VPS : `/var/www/certbot`

**Validation**
`sudo certbot renew --dry-run` → les deux certificats passent avec succès.

---

---

## 14 novembre 2026

### Certbot tournait deux fois en parallèle

**Ce qu'on a découvert**
Certbot était lancé par deux mécanismes simultanément :
- Un **systemd timer** (installé automatiquement par Ubuntu avec certbot) → fonctionnait correctement
- Une **root crontab** (ajoutée manuellement, probablement en suivant un tuto) → **cassée** depuis des semaines

La crontab generait des erreurs `Unable to find deploy-hook command cd` dans `/var/log/certbot-renew.log` en boucle.
Cause : `cd` est une commande du shell, pas un binaire exécutable. Le deploy-hook `--deploy-hook "cd /home/... && docker-compose restart"` ne fonctionnait pas.

**Ce qu'on a appris**

**Crontab vs systemd timer — deux technologies pour la même chose :**
- **Crontab** : l'ancien système (Unix, années 70). Un fichier texte qui dit "lance cette commande à telle heure". Logs redirigés manuellement.
- **Systemd timer** : le système moderne. Géré par systemd (le chef d'orchestre du serveur). Logs automatiquement dans `journalctl`. Ubuntu installe un timer certbot par défaut.

| | Crontab | Systemd timer |
|---|---|---|
| Config | Fichier texte simple | Service systemd |
| Logs | Redirigés manuellement | Automatiquement dans journalctl |
| Sur ce VPS | Ajouté manuellement, cassé | Installé par Ubuntu, fonctionnel |

**Commandes utiles :**
```bash
sudo crontab -l              # voir la crontab de root
systemctl status certbot.timer   # état du timer systemd
journalctl -u certbot        # logs du timer certbot
```

**Ce qu'on a fait**
1. Supprimé la ligne certbot de la root crontab : `sudo crontab -l | grep -v certbot | sudo crontab -`
2. Vidé le fichier de log pollué : `sudo truncate -s 0 /var/log/certbot-renew.log`
3. Vérifié que le systemd timer est actif (`active (waiting)`, prochain déclenchement automatique)

**Règle retenue** : un seul mécanisme suffit. Ne jamais doubler un timer systemd avec une crontab manuelle.

---

### Étape 2 — Logs Docker centralisés + rotation

**Ce qu'on a découvert**
Les logs Docker grossissent indéfiniment par défaut. Chaque requête HTTP (y compris les bots) écrit une ligne. `hello-gateway` avait accumulé **56 Mo** depuis son lancement.

**Ce qu'on a appris**

- Docker stocke les logs dans `/var/lib/docker/containers/<id>/<id>-json.log`
- Par défaut : **aucune rotation**, le fichier grossit jusqu'à remplir le disque
- Les bots scannent en permanence toutes les adresses IP publiques (robots.txt, .env, WordPress…) → logs constants même si le site ne reçoit aucun vrai visiteur
- La rotation se configure globalement dans `/etc/docker/daemon.json`
- Elle ne s'applique qu'aux **nouveaux** conteneurs — les existants doivent être recréés avec `docker-compose up -d --force-recreate`

**Ce qu'on a fait**

1. Créé `/etc/docker/daemon.json` :
```json
{
  "log-driver": "json-file",
  "log-opts": {
    "max-size": "10m",
    "max-file": "3"
  }
}
```
→ Max 10 Mo par fichier, 3 fichiers conservés = 30 Mo max par conteneur

2. `sudo systemctl restart docker` → tous les conteneurs ont redémarré automatiquement (grâce à `restart: unless-stopped`)

3. Tronqué le log de hello-gateway : `sudo truncate -s 0 <fichier>`

4. Recréé hello-gateway : `docker-compose up -d --force-recreate gateway` pour qu'il hérite de la rotation

**Vérification**
```bash
docker inspect hello-gateway --format='{{index .HostConfig.LogConfig.Config "max-size"}}'
# → 10m ✓
```

**Commandes utiles :**
```bash
# Taille de tous les logs Docker
docker ps --format "{{.Names}}" | while read name; do
  id=$(docker inspect --format='{{.Id}}' "$name")
  size=$(sudo du -sh /var/lib/docker/containers/$id/${id}-json.log 2>/dev/null | cut -f1)
  echo "$size  $name"
done | sort -rh

# Logs d'un conteneur en temps réel
docker logs <conteneur> --tail 20 --follow

# Vérifier la config log d'un conteneur
docker inspect <conteneur> --format='{{.HostConfig.LogConfig}}'
```

---

## 15 novembre 2026

### Nouveau projet : pipeline ETL movie-analytics → Airflow

**Contexte**
Démarrage d'un projet d'apprentissage data engineering + system engineering : déployer le pipeline TMDB
(`github.com/yannix13/movie-analytics-pipeline`) sur le VPS, puis le faire évoluer progressivement
vers un système orchestré et distribué. Feuille de route détaillée : `Infra_learning/infra_roadmap.md`.

Repo cloné dans `/home/ubuntu/movie-pipeline/` (partie Hugging Face publish ignorée).

---

### Concepts data appris

**Orchestrateur (Airflow, Dagster, Prefect)**
Les data engineers ne codent pas d'UI maison pour suivre leurs pipelines : l'orchestrateur la fournit
(graphe des tâches, historique des runs, logs, retries, planning). Les dashboards maison servent à
visualiser les **données**, pas l'exécution.

**Airflow = chef d'orchestre, pas musicien**
Il décide quoi lancer, quand, dans quel ordre, et réessaie en cas d'échec. Le calcul lourd est
généralement délégué ailleurs (Spark, Snowflake, dbt).

| Executor | Principe | Usage |
|---|---|---|
| LocalExecutor | Tâches = process sur la machine du scheduler | Petites équipes, 1 serveur |
| CeleryExecutor | File Redis + N workers qui piochent dedans | Équipes moyennes/grandes |
| KubernetesExecutor | 1 tâche = 1 pod éphémère | Très courant en entreprise |

On distribue Airflow pour le **nombre** de tâches, pas pour leur poids.

**Spark** : moteur de calcul distribué. Découpe les données en partitions, chaque machine du cluster
traite un morceau en parallèle. Code proche de pandas/SQL. Utile quand les données ne tiennent plus
sur une machine.

**Snowflake / BigQuery / Redshift** : data warehouses cloud. On y fait du SQL directement, le service
distribue la requête tout seul. Stockage en colonnes (comme Parquet), optimisé pour l'analyse sur des
milliards de lignes — contrairement à PostgreSQL, optimisé pour les petites lectures/écritures d'une app.

**k3s** : un vrai Kubernetes certifié CNCF, en version légère (1 binaire, ~500 Mo RAM, SQLite au lieu
d'etcd, ingress Traefik inclus). Mêmes `kubectl`, YAML et Helm qu'un cluster d'entreprise.
⚠️ Traefik veut les ports 80/443 → conflit avec nginx-gateway à gérer à l'étape k3s.

---

### RAM : comment Linux la partage entre les conteneurs

**Ce qu'on a appris**
- Un conteneur **ne réserve pas** de RAM (contrairement à une VM) : c'est un process Linux isolé qui
  utilise ce dont il a besoin à l'instant T. Le partage "just in time" est fait par le noyau.
- Toutes les apps Docker du VPS réunies ≈ 240 Mo. Les gros consommateurs sont hors Docker :
  code-server / VS Code (node ~950 Mo), Claude, journald.
- `buff/cache` dans `free -h` = cache disque que Linux libère dès qu'une app en a besoin.
  La bonne colonne à regarder est **available**.
- Quand la RAM est pleine et sans swap → l'**OOM killer** (Out Of Memory) tue un process, potentiellement
  une app importante.
- Garde-fous dans un `docker-compose.yml` :
  ```yaml
  mem_limit: 1g          # plafond dur
  mem_reservation: 256m  # minimum que le noyau évite de reprendre
  ```
- **Scale-to-zero** : éteindre une app inutilisée et la rallumer à la première requête (au prix d'un
  *cold start*). Outils : Sablier (Docker + proxy), systemd socket activation, KEDA/Knative (Kubernetes),
  Lambda/Cloud Run (cloud).

---

### MySQL hôte arrêté (vestige)

**Ce qu'on a découvert**
Un MySQL tournait directement sur Ubuntu (`mysql.service`, hors Docker) et consommait ~284 Mo.
- N'écoutait pas sur 3306, seulement sur `127.0.0.1:33060` → inaccessible aux conteneurs
- Aucune connexion active, aucune app ne le référence
- L'historique ne contient qu'une table de test `posts` → vestige d'un tuto

**Ce qu'on a fait** (réversible, pas de désinstallation)
```bash
sudo systemctl stop mysql
sudo systemctl disable mysql
```
Pour le relancer si besoin : `sudo systemctl enable --now mysql`
**À faire fin novembre** : si rien n'a cassé → désinstaller.

---

### Swap de 2 Go ajouté

**Ce qu'on a appris**
- Le swap n'est **pas** propre à Docker : c'est une fonction du **noyau Linux**, valable pour toute la
  machine (donc aussi pour les conteneurs).
- C'est une partie du disque (ici le disque virtuel OVH `/dev/sda1`) utilisée comme RAM de secours :
  le noyau y déplace les pages mémoire les moins utilisées (ex. une app qui dort la nuit).
- Analogie : RAM = le bureau, swap = le carton sous le bureau.
- C'est un **amortisseur de pics**, pas de la RAM en plus : le disque est ~1000× plus lent. Un serveur
  qui swappe en permanence manque vraiment de RAM.
- `swapon` seul ne survit pas au reboot → il faut une ligne dans `/etc/fstab`.
- `swappiness` (0-100, défaut 60) règle la tendance à swapper. Sur un serveur on la baisse souvent à 10.
  Non modifiée pour l'instant.

**Ce qu'on a fait**
```bash
sudo fallocate -l 2G /swapfile   # réserve le fichier
sudo chmod 600 /swapfile         # root uniquement (contient des bouts de RAM)
sudo mkswap /swapfile            # formate en swap
sudo swapon /swapfile            # active
sudo cp /etc/fstab /etc/fstab.bak-2026-11-15
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
sudo systemctl daemon-reload
sudo findmnt --verify            # vérifie la syntaxe de fstab
```

**Vérification**
```bash
swapon --show   # /swapfile file 2G
free -h         # ligne Swap: 2.0Gi
```

---

## 5 décembre 2026

### Compose lancé pendant un conflit de port → conteneur sans réseau

Contexte : `bluesky-kafka` (nouveau compose, `127.0.0.1:9092`) lancé alors que `lab-kafka` tenait encore le port 9092.

| Étape | Ce qui se passe |
|---|---|
| `docker compose up -d` | volume + réseau créés, conteneur créé ; le démarrage échoue (`port is already allocated`) ; Docker **débranche le réseau** pour annuler ; le conteneur reste `Created` |
| `docker stop lab-kafka` puis `up -d` | compose voit un conteneur existant et le **démarre tel quel**, sans le rebrancher |
| Symptômes | `docker ps` : colonne PORTS vide ; `docker inspect … .NetworkSettings.Networks` = `{}` ; logs `java.net.UnknownHostException: kafka` en boucle (le nom de service n'est résolu que par le DNS du réseau compose) |
| Solution | `docker compose up -d --force-recreate` : conteneur neuf, bien branché ; le volume n'est pas touché |

Autres points :
- `Exited (143)` = 128 + 15 (SIGTERM) : arrêt propre par `docker stop`. `137` = 128 + 9 (SIGKILL) : tué au bout du délai.
- Un `docker ps` coupé au copier-coller peut faire croire qu'un conteneur est arrêté : vérifier avec `docker ps -a --filter name=…`.
- Ordre à respecter : libérer le port **avant** le premier `up`.

---

## Roadmap

- [x] Étape 1 : Remettre nginx-gateway debout + corriger certbot (webroot)
- [x] Nettoyage : supprimer la crontab certbot cassée (doublait le systemd timer)
- [x] Étape 2 : Logs centralisés — rotation Docker configurée, hello-gateway 56M → 0
- [x] Étape 3 : Alerting email/SMS si le site tombe (UptimeRobot)
- [x] Étape 4 : Healthcheck Docker sur nginx-gateway

---

## Reprendre ici — session suivante

**Où on en est (15 nov 2026)**
Roadmap "remise en état" ci-dessus terminée.
Nouveau chantier : pipeline movie-analytics → voir `Infra_learning/infra_roadmap.md`.
Prérequis faits (swap + MySQL coupé), repo cloné. Prochaine étape : Étape 1 — conteneuriser.

**Plan étape 3 — Alerting UptimeRobot :**
- Créer un compte gratuit sur uptimerobot.com
- Ajouter un monitor HTTP sur `https://yannis-devweb.cloud`
- Configurer les notifications email
- Résultat : alerte en < 5 minutes si le site tombe

**Plan étape 4 — Healthcheck Docker :**
- Ajouter un `healthcheck` dans `/home/ubuntu/nginx-gateway/docker-compose.yml`
- Docker vérifie toutes les X secondes que nginx répond bien
- Si unhealthy → Docker tente de redémarrer automatiquement

## 18/12/2026 — Kafka UI dans le compose Bluesky : le piège des listeners (encore)

- Un client Kafka fait 2 connexions : il demande d'abord les métadonnées, puis il se reconnecte à l'adresse **annoncée** (`advertised.listeners`).
- `bluesky-kafka` n'annonçait que `localhost:9092` → depuis le conteneur Kafka UI, `localhost` = Kafka UI lui-même → échec.
- Solution : un listener par « côté » : `PLAINTEXT://localhost:9092` (WSL) + `DOCKER://kafka:29092` (conteneurs du réseau compose), et `KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT` (obligatoire dès 2 listeners clients).
- Changer l'environnement d'un service = `docker compose up -d` **recrée** le conteneur ; les données survivent car elles sont dans le volume nommé (`bluesky_kafka-data`).
- Vu par le broker, un client WSL arrive de `172.21.0.1` = la passerelle du réseau Docker (le port publié est relayé par Docker).
- Nouveau conteneur nommé `bluesky-kafka-ui` pour ne pas toucher au `kafka-ui` du TP (arrêté). `127.0.0.1:8080`, `mem_limit: 512m`.

## 24/12/2026 — Proxy Zscaler (réseau Thales) : certificats et filtrage par catégorie

- Dans WSL, tout le HTTPS passe par `HTTPS_PROXY=proxy-fr-croissy.gemalto.com:8080` (curl, `websockets` ≥ 15, requests… lisent la variable).
- Le proxy **déchiffre** certains sites pour les inspecter : il présente un certificat « Zscaler » signé par `thales-ianng-ssl` ← `Thales Devices Level 2 CA V4` ← `Thales Devices CA V4` ← `Thales Root CA V3`. Sans ces autorités, curl/Python échouent avec `unable to get local issuer certificate`.
- Correctif : export des 3 certificats depuis le magasin Windows (PowerShell, `RawData` en base64 → PEM), copie dans `/usr/local/share/ca-certificates/`, `sudo update-ca-certificates`. Jamais `verify=False`.
- Mais le certificat n'est que la 1re barrière : ensuite Zscaler applique sa **politique** → `403 Forbidden`, « Not allowed to browse Social Networking category » pour `public.api.bsky.app`, `api.bsky.app`, `bsky.social`. Jetstream (`*.bsky.network`) n'est ni déchiffré ni bloqué.
- Conséquence : l'API REST Bluesky (connecteur `searchPosts`) se travaille depuis un autre réseau (maison) ou depuis le VPS. On ne contourne pas une politique d'entreprise.
- Diagnostic utile : `curl -sv URL` (lignes `CONNECT`, `issuer:`), `openssl s_client -proxy hôte:port -connect site:443 -showcerts`, et lire l'en-tête `Server: Zscaler` d'une réponse 403.

## 31/12/2026 — PostgreSQL dans le compose Bluesky

- Les fichiers `.sql` de `/docker-entrypoint-initdb.d` ne sont exécutés qu'au **premier démarrage, quand le volume est vide**. Modifier le fichier ensuite ne change pas la table existante : il a fallu un `ALTER TABLE mentions ADD COLUMN deleted_at` à la main. En projet réel, c'est le rôle des migrations.
- Même règle pour `POSTGRES_PASSWORD` : le changer dans `.env` après coup ne change pas le mot de passe déjà enregistré dans la base.
- `docker compose` lit tout seul le `.env` placé à côté du `docker-compose.yml`. `${POSTGRES_PASSWORD:?message}` arrête la commande avec un message clair si la variable manque.
- `docker compose up -d postgres` démarre seulement ce service : Kafka n'a pas été redémarré.
- `127.0.0.1:5432`, `mem_limit: 256m` ; environ 72 Mo utilisés au repos.

## 31/12/2026 — MinIO dans le compose Bluesky

- `minio/minio` n'est plus téléchargeable sur Docker Hub (accès refusé le 31/12). On utilise l'image du 07/09/2025 déjà présente sur le Mac, avec `pull_policy: never`. Ne pas la supprimer. **À prévoir pour le VPS ou une autre machine :** une autre image compatible S3.
- Le port 9000 du Mac est pris par `php-fpm`. On publie donc `127.0.0.1:9002:9000` : à gauche le port du Mac, à droite celui du conteneur. MinIO ne change rien de son côté.
- Deux ports : l'API S3 (9002, pour Python) et la page web (9001, pour le navigateur).
- Les fichiers sont dans le volume `bluesky_minio-data`, dans un format interne à MinIO : on y accède par l'API ou la page web, pas en ouvrant le volume.
- `mem_limit: 512m` ; environ 92 Mo utilisés au démarrage.

## 01/01/2027 — Airflow dans le compose : nos scripts tournent dans un conteneur

- Un conteneur n'a ni le `.venv` ni les fichiers du Mac. Il a fallu lui donner les bibliothèques (`airflow/Dockerfile` : image officielle + `confluent-kafka`) et les scripts (`.:/opt/bluesky:ro`).
- Dans un conteneur, `localhost` = ce conteneur. On joint les autres par leur nom de service et leur port **interne** : `kafka:29092`, `postgres:5432`, `minio:9000`. Les scripts lisent ces adresses dans des variables d'environnement, avec les adresses du Mac par défaut.
- Les mots de passe sont lus dans `.env` à la **création** du conteneur. Modifier `.env` ensuite crée un décalage (`SignatureDoesNotMatch` avec MinIO) ; `docker compose up -d <service>` recrée le conteneur. MinIO exige 8 caractères minimum, et PostgreSQL garde le mot de passe de sa création.
- Deux tâches en parallèle écrivaient dans le même `etat_connecteurs.json` : verrou de fichier (`fcntl.flock`) ajouté dans `base.py`.
- `mem_limit: 3g` ; environ 1,1 Go utilisés au repos.
