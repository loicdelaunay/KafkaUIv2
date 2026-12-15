# CLAUDE.md — KafkaUI v2

Client Kafka de bureau en Rust : GPUI Kit (`gpui-kit` 1.x, GPUI 0.3) + Material Design 3. Réécriture du POC
.NET MAUI/Blazor (`C:\Users\le_ma\Downloads\KafkaUI`) : toute fonctionnalité du POC doit rester présente.

## Workflow Git (à respecter)

- On travaille et on pousse sur **`develop`** par défaut (« push » = push sur develop).
- « **push sur main** » = publier une release :
  1. choisir la nouvelle version (semver) et la mettre dans `[workspace.package] version` de `Cargo.toml` ;
  2. renommer `## [Unreleased]` en `## [X.Y.Z] - date` en tête de `CHANGELOG.md` (c'est le changelog affiché par
     l'auto-updater) ; noter chaque changement visible dans `[Unreleased]` au fil de l'eau ;
  3. commit sur `develop`, push `develop`, puis fast-forward de `main` sur `develop` et push `main`.
  Le workflow `.github/workflows/release.yml` construit l'exe et crée la release `vX.Y.Z`. Si le tag existe déjà,
  rien n'est publié : il faut incrémenter la version.

## Commandes

- `cargo run -p kafkaui [-- --page topics|messages|search|producer|templates|schemas|settings]`
- `cargo test -p kafkaui-core` (unitaires) ; intégration avec `KAFKA_BOOTSTRAP=localhost:9092`.
- `cargo fmt --all` et `cargo clippy --workspace -- -D warnings` doivent passer (vérifiés en CI).
- `cargo build --release -p kafkaui` → `target/release/kafkaui.exe` autonome (CRT statique via `.cargo/config.toml`).
- Icône/logo : `python tools/gen_icons.py`.
- Démo : `cargo run -p kafkaui-core --example seed -- localhost:9092 --live` (données), `--demo-update` (debug :
  affiche la carte de mise à jour avec une fausse release), schémas d'exemple dans `examples/proto`.
- Kafka local sous Windows : supprimer un topic peut arrêter le broker (bug Windows de Kafka, AccessDenied au
  renommage) ; ce n'est pas un défaut de l'app — la suppression est couverte par la CI Linux.
- Tests UI : les clics GPUI ne sont pas exposés à l'accessibilité ; un clic « téléporté » sans mouvement de souris
  préalable peut être ignoré (survol pas encore enregistré).

## Structure

- `crates/kafkaui-core` : tout ce qui n'est pas UI (testable sans GPUI). Client Kafka natif basé sur
  `kafka-protocol` (`kafka/`: conn, client, fetch par plages, tail, search), `proto.rs`, `jsonpath.rs`,
  `format.rs`, `storage.rs` (SQLite à côté de l'exe), `mcp.rs`, `updater.rs` (releases GitHub ; `NetworkSettings` : certificats système/Mozilla/fichier,
  proxy, vérification désactivable — réglés dans Réglages › Mises à jour).
- `crates/kafkaui` : `theme.rs` (schéma M3 dynamique + projection sur le thème gpui-component), `ui/` (composants
  M3, champ texte, combo, table de messages, dialogues), `pages/`, `shell.rs` (rail, barre de titre, snackbars,
  carte de mise à jour, pile de dialogues), `state.rs` (état global), `schemas.rs` (schémas `.proto` partagés :
  `SchemaStore` global, dialogue de choix d'un message avec exemple, chip, autocomplétion des enums).

## Conventions

- Interface et messages en français. Composants visuels : ceux de `ui/m3.rs` (pas les boutons gpui-component).
- Appels Kafka bloquants : toujours via `state::spawn_blocking` (jamais sur le thread UI).
- Les versions de protocole Kafka sont plafonnées (Fetch ≤ 12, Produce ≤ 11, Metadata ≤ 12) pour rester sur les
  noms de topics (pas les topic IDs).
