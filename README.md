<p align="center">
  <img src="crates/kafkaui/assets/logo.png" width="96" alt="KafkaUI">
</p>

<h1 align="center">KafkaUI</h1>

<p align="center">
  Client Kafka de bureau rapide, écrit en Rust avec <a href="https://gpui-kit.com">GPUI Kit</a> et une interface Material Design 3.<br>
  Un seul exécutable Windows autonome, une base SQLite à côté, des mises à jour automatiques.
</p>

---

<p align="center">
  <img src="docs/screenshots/connexion.jpg" width="49%" alt="Connexion">
  <img src="docs/screenshots/reglages.jpg" width="49%" alt="Réglages">
</p>

## Fonctionnalités

| Domaine | Ce que fait KafkaUI |
|---|---|
| Connexion | Bootstrap servers (plusieurs brokers), connexions récentes renommables, reconnexion au démarrage, infos cluster |
| Topics | Liste triable et filtrable, stats (messages, partitions, réplication), topics internes, création, vidage, suppression |
| Messages | Derniers N par topic ou tous topics, **live tail**, table virtualisée, colonnes redimensionnables, filtres par colonne, détail JSON coloré, export JSON |
| Recherche | Texte ou regex, clé / valeur / en-têtes, partition, plage de dates, pagination vers les messages plus anciens |
| Producer | Éditeur JSON (validation, formatage), clé, partition, en-têtes, répétition, historique, **préchargement d'un message `.proto`** avec autocomplétion des enums |
| Templates | Raccourcis d'envoi en un clic, cartes de surveillance (valeur JSON, min/max/moyenne, sparkline), propriétés suggérées depuis les `.proto` |
| Schémas | Dossier de fichiers `.proto` partagé par toutes les pages, liste des messages, détail des champs, exemple JSON |
| Réglages | Thème M3 (couleur source, clair/sombre/système), vidage de topics en masse, serveur MCP, mises à jour |
| IA | Serveur **MCP** intégré (HTTP + jeton) pour VS Code, Claude, MCP Inspector |

## Installation

Téléchargez `KafkaUI-vX.Y.Z-windows-x64.exe` depuis les [releases](https://github.com/loicdelaunay/KafkaUIv2/releases)
et lancez-le. Aucun runtime n'est nécessaire. Au premier lancement l'application crée `kafkaui.db` (réglages,
connexions, templates…) et `kafkaui.log` dans le même dossier (ou dans `%LOCALAPPDATA%\KafkaUI` si le dossier
n'est pas accessible en écriture).

Les nouvelles versions sont détectées automatiquement : une notification apparaît en haut à droite avec le
changelog, et un clic installe la mise à jour puis redémarre l'application. Derrière un proxy d'entreprise ou un
antivirus qui inspecte le HTTPS, voir **Réglages › Mises à jour › Options réseau avancées** (certificats du
système, fichier de certificats, proxy, ou en dernier recours « Ignorer les erreurs de certificat »).

## Raccourcis

| Raccourci | Action |
|---|---|
| `Ctrl+1` … `Ctrl+7` | Connexion, Topics, Messages, Recherche, Producer, Templates, Schémas |
| `Ctrl+,` | Réglages |
| `Ctrl+Maj+L` | Basculer thème clair / sombre |
| `Ctrl+Entrée` | Envoyer (Producer) |
| `Ctrl+Espace` | Autocomplétion des valeurs d'enum (éditeur JSON avec schéma .proto) |

## Serveur MCP

Activé par défaut sur `http://127.0.0.1:4318/mcp` (réglable dans **Réglages › Serveur MCP**), protégé par un jeton
Bearer. Exemple de configuration VS Code (`.vscode/mcp.json`) — le bouton « Copier la config client » la génère :

```json
{
  "servers": {
    "kafkaui": {
      "type": "http",
      "url": "http://127.0.0.1:4318/mcp",
      "headers": { "Authorization": "Bearer <jeton>" }
    }
  }
}
```

Outils : `list_topics`, `get_topic_info`, `search_messages`, `get_message`, `tail_messages`, `produce_message`
(uniquement si l'écriture est autorisée).

## Développement

Prérequis : Windows, Visual Studio 2022+ (outils C++ et SDK Windows), Rust (la version est fixée par
`rust-toolchain.toml`).

```powershell
cargo run -p kafkaui                         # lance l'application (debug)
cargo run -p kafkaui -- --page producer      # ouvre directement une page
cargo test -p kafkaui-core                   # tests unitaires du cœur
cargo build --release -p kafkaui             # exe autonome dans target/release/kafkaui.exe
```

Données de démo (topics JSON / texte / binaire, `--live` pour un flux continu) et schémas `.proto` d'exemple
dans `examples/proto` pour le Producer :

```powershell
cargo run -p kafkaui-core --example seed -- localhost:9092 --live
```

Tests d'intégration contre un vrai broker (exécutés en CI avec Kafka 4.1) :

```powershell
$env:KAFKA_BOOTSTRAP = "localhost:9092"; cargo test -p kafkaui-core --test kafka_integration
```

### Architecture

```
crates/
  kafkaui-core/   Client Kafka natif (kafka-protocol), recherche, live tail, parser .proto,
                  JSON path, SQLite (rusqlite bundled), serveur MCP (tiny_http), auto-updater
  kafkaui/        Application GPUI : thème Material 3 (material-colors), composants M3,
                  pages (connexion, topics, messages, recherche, producer, templates, réglages)
```

### Branches et releases

- `develop` : branche de travail, la CI y lance les tests (dont l'intégration Kafka) et le build Windows.
- `main` : chaque push publie une release GitHub `vX.Y.Z` (version de `Cargo.toml`) avec l'exe et ses notes,
  extraites de `CHANGELOG.md`. L'auto-updater des applications installées s'appuie sur ces releases.

## Crédits

Icônes [Lucide](https://lucide.dev) (ISC) via GPUI Kit · Couleurs dynamiques [Material Color Utilities](https://github.com/material-foundation/material-color-utilities)
via `material-colors` · Protocole Kafka via `kafka-protocol`.

## Licence

MIT
