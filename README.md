# broodswarm

Un skill Claude pour lancer un test de charge en une commande, sans écrire de scénario.

- **Protocoles** : HTTP/HTTPS, WebSocket, gRPC unaire, TCP/TLS brut, UDP. Le schéma de l'URL choisit le protocole.
- **Données synthétiques** : l'URL, les en-têtes et le corps sont des gabarits (`{{uuid}}`, `{{int:1:9}}`, `{{email}}`…), régénérés à chaque requête.
- **Résultats** : résumé chiffré, rapport HTML autonome (débit, latences p50/p95/p99, erreurs, clair et sombre), export JSON, seuils avec code de sortie pour l'intégration continue.

## Installation

Cloner ce dépôt dans `~/.claude/skills/` (ou dans `.claude/skills/` d'un projet) :

```bash
git clone https://github.com/artenl/broodswarm ~/.claude/skills/broodswarm
```

Le script se lance avec [uv](https://docs.astral.sh/uv/), qui installe ses dépendances tout seul :

```bash
uv run scripts/broodswarm.py http://localhost:8080/api/orders -u 50 -d 30 --data-file commande.json
```

Sans `uv` : `pip install aiohttp websockets` (et `grpcio grpcio-tools` pour gRPC), puis `python scripts/broodswarm.py ...`. Python 3.9 ou plus récent.

Pour essayer sans service à tester :

```bash
uv run scripts/mock_target.py --port 8800 --delay-ms 20 --error-rate 0.02
```

## Garde-fous

Un test de charge lancé contre un système tiers sans accord est une attaque par déni de service. L'outil est conçu pour tester ses propres services :

- `localhost` et les adresses privées sont acceptés ; toute autre cible est refusée sans `--authorized`, qui atteste que vous en êtes propriétaire ou avez l'accord explicite de son propriétaire.
- L'hôte et le port ne peuvent pas contenir de gabarit, les redirections HTTP ne sont pas suivies et l'adresse source n'est jamais falsifiée.
- Limites par exécution : 2 000 utilisateurs, 3 600 s ; un plafond de débit est obligatoire en UDP sans réponse.
- Les jetons et mots de passe (en-têtes sensibles, identifiants dans l'URL) sont masqués dans le rapport, le JSON et `--dry-run`.

## Ce que les chiffres veulent dire

- Boucle fermée : chaque utilisateur attend la réponse avant d'envoyer la suivante. Quand la cible ralentit, le débit baisse avec elle.
- Le générateur tourne dans un seul processus et signale quand il est lui-même saturé ; dans ce cas les latences sont surestimées.
- Les requêtes encore en cours à la fin du test ne sont pas comptées.

## Contenu

| Fichier | Rôle |
|---|---|
| `SKILL.md` | instructions suivies par Claude |
| `references/protocols.md` | détails et exemples par protocole |
| `scripts/broodswarm.py` | le générateur de charge |
| `scripts/mock_target.py` | cible locale d'entraînement |
| `assets/report_template.html` | gabarit du rapport |
