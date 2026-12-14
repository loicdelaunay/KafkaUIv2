# Changelog

Toutes les évolutions notables de KafkaUI. Le format suit [Keep a Changelog](https://keepachangelog.com/fr/1.1.0/)
et le projet respecte le [versionnage sémantique](https://semver.org/lang/fr/).
La section de chaque version sert de notes de release (et de changelog affiché par l'auto-updater).

## [Unreleased]

## [1.0.1] - 2026-12-14

### Corrections
- La carte « Quoi de neuf » s'affiche de façon fiable après une mise à jour : les notes de version sont
  mémorisées avant l'installation (plus besoin du réseau au redémarrage), avec nouvelles tentatives sinon.

## [1.0.0] - 2026-12-14

Réécriture complète de KafkaUI en Rust (GPUI / GPUI Kit) avec une interface Material Design 3.

### Nouveautés
- **Exécutable autonome** : un seul `kafkaui.exe` (CRT statique, aucune DLL ni runtime à installer) et une base SQLite `kafkaui.db` à côté.
- **Material Design 3** : thème clair/sombre/système, couleurs dynamiques générées depuis une couleur source au choix, rail de navigation, cartes, chips, switches, snackbars, dialogues.
- **Client Kafka natif** (protocole Kafka sans librdkafka) : lectures groupées par leader et en parallèle, compatible Kafka 4.
- **Connexion** : connexions récentes nommées, reconnexion automatique au démarrage, infos cluster (brokers, contrôleur).
- **Topics** : statistiques (brokers, partitions, messages), tri, filtres nom/partitions/réplication, topics internes, création et suppression de topic, vidage.
- **Détail d'un topic** : messages (derniers N + live automatique) et onglet partitions (leader, réplicas, ISR, offsets, premier/dernier message).
- **Messages** : vue tous topics en live, table virtualisée haute performance, colonnes redimensionnables/masquables mémorisées, filtres par colonne, panneau de détail avec éditeur JSON coloré, en-têtes, copie et export JSON, « Renvoyer » vers le Producer.
- **Recherche** : texte ou regex dans valeur/clé/en-têtes, plage de dates, partition, multi-topics, pagination « messages plus anciens ».
- **Producer** : éditeur JSON (coloration, validation, formatage), clé, partition, en-têtes, répétition avec délai, historique d'envoi, Ctrl+Entrée.
- **Schémas .proto** : chargement récursif d'un dossier, génération du template JSON (camelCase/PascalCase/nom .proto), autocomplétion des valeurs d'enum dans l'éditeur.
- **Templates** : raccourcis d'envoi en un clic et tableau de bord de surveillance (valeur JSON, min/max/moyenne, sparkline, rafraîchissement auto).
- **Serveur MCP** intégré (HTTP, jeton Bearer) : `list_topics`, `get_topic_info`, `search_messages`, `get_message`, `tail_messages`, `produce_message` (optionnel).
- **Mises à jour automatiques** depuis les releases GitHub avec notification en haut à droite et changelog, téléchargement vérifié (SHA-256) et redémarrage.
- Multi-fenêtres (« Ouvrir dans une nouvelle fenêtre »), raccourcis clavier `Ctrl+1…6`, `Ctrl+,`, `Ctrl+Maj+L`.
