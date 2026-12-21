# Détails par protocole

Dans les exemples, `broodswarm` désigne `uv run <dossier-du-skill>/scripts/broodswarm.py`.

## HTTP / HTTPS

```
broodswarm "https://api.preprod.exemple.fr/orders" -u 50 -d 60 --ramp-up 10 --data-file commande.json -H "Authorization: Bearer <jeton>" --authorized
broodswarm "http://localhost:8080/users/{{int:1:5000}}" -u 20 -d 30
```

- Méthode : `GET` par défaut, `POST` dès qu'une charge utile est fournie ; `-m PUT` pour forcer.
- Succès = statut < 400. Pour être plus strict : `--expect-status 200,201` ou `--expect-status 2xx`. `--expect TEXTE` exige en plus que la réponse contienne ce texte (utile quand une API renvoie 200 avec une erreur dans le corps).
- Les redirections ne sont pas suivies : un 301/302 compte comme succès, vise directement l'URL finale.
- Les connexions sont réutilisées (keep-alive), comme le ferait un vrai client.
- `--insecure` désactive la vérification du certificat (certificats auto-signés de test).
- Demande le jeton d'authentification à l'utilisateur ; ne le recopie pas dans ta réponse. Sa valeur est masquée (`***`) dans le rapport, le JSON et `--dry-run`.

## WebSocket

```
broodswarm ws://localhost:9000/chat -u 100 -d 30 --data-file message.json
broodswarm ws://localhost:9000/feed -u 50 -d 30 --data "ping {{seq}}" --no-read
```

- Chaque utilisateur virtuel garde une connexion ouverte ; une « requête » = un message envoyé puis le prochain message reçu. Cela convient aux serveurs de type question/réponse.
- `--no-read` : envoyer sans attendre de réponse (mesure le débit d'émission, pas la latence du serveur).
- Sans `--data` : le test mesure seulement l'attente du prochain message poussé par le serveur.
- Après une erreur, la connexion est rouverte à la requête suivante.

## gRPC

Le pilote gRPC a besoin de paquets supplémentaires :

```
uv run --with grpcio --with grpcio-tools <dossier-du-skill>/scripts/broodswarm.py grpc://localhost:50051/shop.OrderService/CreateOrder --proto shop.proto --data-file commande.json -u 20 -d 30
```

- Cible : `grpc://hote:port/package.Service/Methode` (`grpcs://` pour TLS). Appels unaires uniquement ; pas de streaming.
- Avec `--proto fichier.proto`, la charge utile est un gabarit JSON converti en message protobuf à chaque requête. Les imports du `.proto` sont cherchés dans le même dossier.
- Sans `--proto`, passe le message déjà encodé avec `--data-hex`, ou rien du tout pour un message vide (ex. `grpc://hote:port/grpc.health.v1.Health/Check`).
- `--insecure` n'existe pas en `grpcs://` (gRPC vérifie toujours le certificat) ; pour un serveur de test sans TLS, utilise `grpc://`.
- `-H "cle: valeur"` ajoute des métadonnées. Les erreurs sont regroupées par code (`gRPC UNAVAILABLE`, `gRPC DEADLINE_EXCEEDED`…).

## TCP brut / TLS

```
broodswarm tcp://127.0.0.1:6379 -u 20 -d 15 --data "PING\r\n" --expect PONG
broodswarm tcp://127.0.0.1:9100 -u 50 -d 20 --data-hex "0a0b{{hex:8}}ff"
broodswarm tcp://127.0.0.1:9100 -u 50 -d 20 --reconnect
```

- Une « requête » = envoyer la charge utile puis attendre les premiers octets de réponse (un seul `read`, 64 ko max). Pour un protocole dont les réponses arrivent en plusieurs morceaux, la latence mesurée est celle du premier morceau.
- `--data` accepte les échappements `\r \n \t \0 \xNN` ; `--data-hex` sert aux trames binaires (les gabarits y fonctionnent : `{{hex:8}}` produit 4 octets aléatoires).
- `--no-read` : ne pas attendre de réponse. `--reconnect` : nouvelle connexion à chaque requête ; sans charge utile, cela mesure uniquement le temps d'établissement de connexion.
- `tls://` enveloppe la connexion dans TLS.

## UDP

```
broodswarm udp://127.0.0.1:5353 -u 10 -d 15 -r 500 --data-hex "{{hex:4}}01000001000000000000076578616d706c6503636f6d0000010001"
broodswarm udp://127.0.0.1:8125 -u 5 -d 10 -r 1000 --data "app.requetes:{{int:1:50}}|c" --no-read
```

- Une « requête » = un datagramme envoyé, un datagramme attendu en retour. Un datagramme perdu apparaît comme `timeout` : baisse `--timeout` (ex. `--timeout 1`) pour ne pas bloquer les utilisateurs dix secondes à chaque perte.
- `--no-read` pour les protocoles sans réponse (statsd, syslog). Dans ce mode `-r` est obligatoire : sans réponse à attendre, rien d'autre ne freine l'émission, et le script refuse de démarrer sans plafond.
- Une ligne `Stalled` dans le résumé indique des utilisateurs restés bloqués sur un datagramme sans réponse jusqu'à la fin du test : ces pertes ne figurent pas dans le taux d'échec, baisse `--timeout` pour les voir.
- L'adresse source n'est jamais falsifiée ; le trafic part de la machine qui lance le test.

## Forme de la charge

- `-u` fixe la concurrence : chaque utilisateur enchaîne ses requêtes sans pause, donc le débit dépend de la vitesse de la cible (modèle « boucle fermée »).
- `-r` plafonne le débit total : utile pour tester un palier précis (« tient-on 200 req/s ? »). Si la cible ne suit pas, le débit réel sera inférieur au plafond ; c'est un résultat en soi.
- `--think S` ajoute une pause entre deux requêtes d'un utilisateur, pour imiter un humain.
- `--ramp-up S` démarre les utilisateurs progressivement : le graphique de débit montre alors à partir de quel niveau la latence décroche.
- Pour chercher le point de rupture, enchaîne plusieurs tests courts en doublant `-u` et compare les p95.
- Limites : 2 000 utilisateurs et 3 600 s par exécution. `--ramp-up` ne peut pas dépasser la durée.
- Les erreurs de gabarit (`{{int:a:b}}`, champ inconnu, hexadécimal invalide, JSON qui ne correspond pas au `.proto`) sont détectées avant tout envoi, avec le code de sortie 2.

## Intégration continue

`--max-error-rate 1 --max-p95 300 --no-report --json resultat.json` : le code de sortie 1 fait échouer le pipeline si plus de 1 % d'échecs ou si le p95 dépasse 300 ms ; le JSON contient les mêmes données que le rapport, plus `summary.generator` (retard du générateur, `saturated`) et `summary.stalled_at_end`. Le code 1 est aussi renvoyé quand aucune requête n'a réussi.
