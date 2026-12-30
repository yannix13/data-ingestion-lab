# Connecteur Bluesky : recherche de posts → Kafka

- **Source :** les posts publics de Bluesky qui contiennent un mot donné.
- **Endpoint :** `GET https://bsky.social/xrpc/app.bsky.feed.searchPosts`, pagination par curseur ; jeton obtenu par `com.atproto.server.createSession` (10 connexions par 24 h).
- **Format :** un message JSON par post dans le topic `bluesky.veille.v1`, clé = `did` de l'auteur. Enveloppe : `event_id` (`mot|uri`), `event_type`, `event_time`, `source`, `version`, `payload` (post brut).
- **Variables d'environnement**, dans `bluesky_project/.env` (non versionné) : `BSKY_HANDLE`, `BSKY_APP_PASSWORD` (mot de passe d'application).
- **Prérequis :** `pip install requests confluent-kafka`, Kafka sur `localhost:9092`, topic créé (3 partitions).
- **Premier lancement**, avec une date de départ en UTC : `python bluesky_project/connecteurs/bluesky.py kafka 2026-12-27T00:00:00Z`
- **Lancements suivants**, seulement les nouveaux posts : `python bluesky_project/connecteurs/bluesky.py kafka`
- **Reprise :** la dernière date est notée dans `bluesky_project/data/etat_connecteurs.json`, une fois tous les messages confirmés par Kafka. Livraison *at-least-once* : des doublons sont possibles, à écarter avec `event_id`.
- **Erreurs :** 5 essais au maximum sur 408, 429, 500, 502, 503, 504 et coupure réseau lors de la recherche (backoff exponentiel, `Retry-After` respecté).
- **Tests :** `pip install pytest`, puis `python -m pytest bluesky_project`
