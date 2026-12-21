# Changelog

Toutes les évolutions notables de KafkaUI. Le format suit [Keep a Changelog](https://keepachangelog.com/fr/1.1.0/)
et le projet respecte le [versionnage sémantique](https://semver.org/lang/fr/).
La section de chaque version sert de notes de release (et de changelog affiché par l'auto-updater).

## [Unreleased]

## [1.2.1] - 2026-12-21

### Corrections
- « Vider » depuis l'onglet Partitions d'un topic ne ferme plus l'application.
- Un message n'est plus publié en double quand le broker répond lentement : un envoi qui a pu aboutir n'est
  plus renvoyé automatiquement (le message d'erreur invite à vérifier le topic), et l'attente ne peut plus
  durer plusieurs minutes.
- Live tail : plus de boucle de requêtes après la suppression d'un topic, une partition hors ligne ou un
  redémarrage du broker ; le topic introuvable est signalé et sa recréation est suivie depuis le début. La
  page d'un topic supprimé est fermée (son live tail s'arrête). Aucun message n'est plus perdu quand
  l'interface est occupée.
- « Offset hors plage » (rétention, purge, topic recréé) : le live tail et la recherche reprennent aux vraies
  bornes de la partition ; la recherche ne saute plus de messages en silence et signale les partitions
  illisibles.
- Une clé de message va sur la même partition qu'avec le client Java ; l'envoi sans clé évite les partitions
  hors ligne.
- « Derniers N » et la date du dernier message fonctionnent sur les topics transactionnels.
- Le réglage « Nombre max de lignes » s'applique en quittant le champ (ou Entrée) au lieu de couper les
  tables à chaque chiffre tapé.
- L'envoi répété du Producer s'arrête proprement (avec un message) si le JSON devient invalide ou si la
  connexion est perdue.
- Une erreur interne est désormais écrite dans `kafkaui.log`, signalée au démarrage suivant si l'application
  s'est fermée, et ne laisse plus de bouton bloqué.
- Création et suppression de topics sur les clusters ZooKeeper (envoyées au contrôleur) ; message clair si
  l'adresse est un port TLS ou HTTP.

### Performances
- L'animation « live » ne redessine plus toute la fenêtre à chaque image : les pages sont mises en cache.
- Détail d'un message : plus de copie ni de validation du JSON à chaque affichage, affichage limité à 256 Ko
  (la copie reste complète).
- Liste des topics triée et filtrée une seule fois par changement ; filtres de colonnes sans allocation, appliqués
  après la frappe.
- Moins de requêtes : un envoi ou un vidage ne met à jour que le topic concerné, les surveillances des
  Templates ne lisent Kafka que lorsqu'elles sont affichées, la recherche et la lecture d'un message ne
  téléchargent plus 1 Mo par partition, une partition hors ligne ne ralentit plus chaque rafraîchissement.
- « Charger » ne lit pas plus de messages que la table ne peut en garder.

## [1.2.0] - 2026-12-15

### Nouveautés
- **Options réseau avancées des mises à jour** (Réglages › Mises à jour) : certificats de confiance (système
  Windows, Mozilla intégrés, ou fichier PEM/DER de l'autorité d'un proxy d'entreprise), proxy HTTPS (sinon
  `HTTPS_PROXY` ou proxy de Windows), option « Ignorer les erreurs de certificat » (avec confirmation) et bouton
  « Tester la connexion ».

### Corrections
- Mises à jour derrière un proxy ou un antivirus qui inspecte le HTTPS : les certificats du système sont utilisés
  par défaut, ce qui supprime l'erreur « invalid peer certificate » quand son autorité est installée sur le PC ;
  sinon le message indique où régler les certificats.
- Un clic sur un interrupteur ne déclenche plus son action deux fois.

## [1.1.0] - 2026-12-15

### Nouveautés
- **Onglet Schémas** (`Ctrl+7`) : le dossier des fichiers `.proto` et le format des clés JSON se choisissent
  désormais à un seul endroit et servent à toutes les pages. L'onglet liste les messages (recherche), détaille
  leurs champs (numéro, type, repeated/map/oneof, valeurs d'enum, navigation vers les messages imbriqués) et
  affiche un exemple JSON à copier ou à envoyer directement avec le Producer.
- **Producer** : le message à précharger est une chip à droite de « Message » ; un clic ouvre un dialogue de
  choix avec l'exemple JSON du message sélectionné (double-clic pour précharger directement).
- **Templates** : les raccourcis peuvent être préchargés depuis un message `.proto` (avec autocomplétion des
  enums dans l'éditeur, `Ctrl+Espace`) et les surveillances proposent les propriétés JSON du message du topic
  (chemins complets avec leur type, ex. `lines[0].qty`).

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
