# predictive-maintenance-data-pipeline

Pipeline de données de **maintenance prédictive** orchestré avec **Apache Airflow 3**, sur le jeu de données **AI4I 2020** (10 000 relevés de machines, 339 pannes). Le projet couvre deux parties :

- **Data Engineering** : ingestion Batch et API, validation, quarantaine, couches Bronze / Silver / Gold dans SQLite.
- **DataOps** : streaming simulé, retry / timeout / checkpoint, backfill et reprocessing, SLA et audit, alertes par e-mail (n8n + Mailpit), tableaux de bord (Metabase), tests (pytest).

Ce README explique **comment tout lancer** puis **ce que contient chaque dossier et chaque service**.

---

## Travailler avec Git

La branche `dataops` contient la version de référence de la partie DataOps. Pour la garder intacte :

- **Chaque personne travaille sur sa propre branche**, créée à partir de `dataops` :

  ```bash
  git switch -c cyber-<prenom> origin/dataops
  git push -u origin cyber-<prenom>
  ```

- **Ne poussez jamais directement sur `dataops`.** Poussez uniquement votre branche.
- Pour récupérer plus tard les changements de `dataops` dans votre branche :

  ```bash
  git fetch
  git merge origin/dataops
  ```

- Pour faire intégrer votre travail dans `dataops`, ouvrez une **Pull Request** sur GitHub : elle sera relue avant la fusion.
- Deux personnes sur deux branches différentes peuvent fusionner la branche de l'autre (`git merge origin/cyber-<autre>`) ou passer par une Pull Request.

---

## 1. Démarrage rapide

### Prérequis

- Docker (Docker Desktop sous Windows / macOS, Docker Engine + Compose v2 sous Linux)
- Git
- Environ 6 Go de RAM libres pour Docker et quelques minutes de patience au premier lancement

Aucun Python local n'est nécessaire pour lancer le projet.

### Étapes

```bash
git clone https://github.com/AYAAFFAKI/predictive-maintenance-data-pipeline.git
cd predictive-maintenance-data-pipeline
git switch -c <votre-branche> origin/dataops
```

Ne travaillez **pas** directement sur `dataops` : créez votre propre branche (voir [Travailler avec Git](#travailler-avec-git)).

**1. Créer le fichier `.env`**

```bash
cp .env.example .env          # PowerShell : Copy-Item .env.example .env
```

**2. Générer une clé Fernet** (chiffrement des secrets d'Airflow). Cette commande n'utilise que Docker :

```bash
docker run --rm --entrypoint python python:3.12-slim -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Copiez la valeur affichée (44 caractères) dans `.env`, sur la ligne `FERNET_KEY=` (sans espace ni guillemets).

**3. Sous Linux uniquement** : mettez dans `.env` votre identifiant utilisateur, afin qu'Airflow puisse écrire dans `data/` et `logs/` :

```bash
echo "AIRFLOW_UID=$(id -u)"     # reportez la valeur dans .env
```

**4. Lancer**

```bash
docker compose up -d
```

Le premier lancement prend **environ 6 à 8 minutes** (téléchargement des images, initialisation d'Airflow, puis exécution complète du DAG `pipeline_projet`). Le terminal reste bloqué sur `up -d` tant que tout n'est pas prêt : c'est normal.

**5. Vérifier**

```bash
docker compose ps -a
```

Résultat attendu :

| Service | État attendu |
|---|---|
| `airflow-init`, `airflow-bootstrap`, `n8n-init`, `metabase-init` | `Exited (0)` (ce sont des tâches ponctuelles) |
| tous les autres | `Up ... (healthy)` |

Si un service `*-init` ou `airflow-bootstrap` est en `Exited (1)`, voir la section [Dépannage](#9-dépannage).

---

## 2. Accès aux interfaces

| Service | URL | Identifiants |
|---|---|---|
| **Airflow** | <http://localhost:8081> | `airflow` / `airflow` |
| **Metabase** | <http://localhost:3000> | `admin@example.com` / `Admin12345` |
| **Mailpit** (boîte mail de test) | <http://localhost:8025> | aucun |
| **n8n** | <http://localhost:5678> | voir la note ci-dessous |
| mock-api (API simulée) | <http://localhost:5000> | aucun |

Notes :

- Les comptes Airflow et Metabase sont **factices et destinés à la démonstration**. Ne les réutilisez pas ailleurs. Les valeurs Airflow et Metabase sont modifiables dans `.env`.
- Le port d'Airflow se règle avec `AIRFLOW_PORT` dans `.env` (8081 par défaut dans `.env.example`).
- n8n, Metabase, Mailpit et mock-api sont publiés sur `127.0.0.1` uniquement (non exposés au réseau). Airflow est publié sur toutes les interfaces : sur une machine partagée, restreignez-le si besoin.
- n8n tourne en HTTP local avec `N8N_SECURE_COOKIE: 'false'` (sinon la connexion échoue hors HTTPS). C'est un choix de démonstration, pas de production.
- À la première visite, n8n peut vous demander de créer un compte local : les deux workflows et le credential SMTP sont déjà importés et publiés.

---

## 3. Ce qui se passe au premier `docker compose up -d`

Le projet est conçu pour **ne demander aucune action manuelle** après le `up`. Voici l'ordre :

```
postgres + redis ─► airflow-init (migrations, compte admin)
                       └─► apiserver, scheduler, dag-processor, worker, triggerer
mock-api, mailpit
n8n ─► n8n-init (importe le credential SMTP et les 2 workflows, puis les publie)
metabase ─► (healthy)
airflow-apiserver + scheduler + dag-processor (healthy)
       └─► airflow-bootstrap (active et lance pipeline_projet, attend sa réussite)
              └─► metabase-init (crée le compte admin, la base, 14 questions, 3 tableaux de bord)
```

Points importants :

- **`airflow-bootstrap`** est nécessaire parce que `data/db/projet.db` **n'est pas dans Git** : la base SQLite est créée par le premier run de `pipeline_projet`, qui crée aussi toutes les tables (Bronze, Silver, Gold, audit).
- **`metabase-init`** attend la fin de `airflow-bootstrap` : Metabase ne peut pas déclarer une base SQLite dont le fichier n'existe pas encore.
- **`n8n-init`** réessaie jusqu'à 5 fois : n8n et son initialiseur partagent le même fichier SQLite et le premier essai peut échouer avec `database is locked`. Le message d'erreur dans les logs, suivi d'une nouvelle tentative réussie, est normal.
- Tous les `*-init` sont **idempotents** : les relancer ne crée aucun doublon.
- Dans Airflow, les DAGs sont créés **en pause** (`DAGS_ARE_PAUSED_AT_CREATION: 'true'`). Seul `pipeline_projet` est activé automatiquement par `airflow-bootstrap`. Les autres doivent être activés (`unpause`) à la main.

Après ce premier lancement, les tableaux de bord affichent **peu de données** (un seul run dans `pipeline_runs`). C'est normal ; voir la section 5 pour en générer davantage.

---

## 4. Les services Docker

| Service | Rôle |
|---|---|
| `postgres` | Base interne d'Airflow (métadonnées). **Pas** la base métier. |
| `redis` | Broker du CeleryExecutor. |
| `airflow-init` | Migrations, création du compte admin. S'arrête après. |
| `airflow-apiserver` | Interface web et API d'Airflow. |
| `airflow-scheduler` | Planifie les DAGs. |
| `airflow-dag-processor` | Lit et analyse les fichiers de `dags/`. |
| `airflow-worker` | Exécute les tâches (Celery). |
| `airflow-triggerer` | Gère les tâches différées. |
| `airflow-bootstrap` | Premier remplissage : lance `pipeline_projet` et attend sa fin. |
| `mock-api` | Serveur HTTP Python qui simule une API paginée (3 pages JSON). Construit depuis `mock_api/`. |
| `n8n` | Automatisation : reçoit des webhooks d'Airflow et envoie des e-mails. |
| `n8n-init` | Importe le credential SMTP et les 2 workflows, puis les publie. |
| `mailpit` | Serveur SMTP de test + boîte de réception web : aucun e-mail ne quitte la machine. |
| `metabase` | Tableaux de bord, en **lecture seule** sur `projet.db`. |
| `metabase-init` | Configure Metabase automatiquement via son API. |
| `flower` (optionnel) | Supervision de Celery, activé avec `--profile flower`. |

Les images n8n, Mailpit et Metabase sont **épinglées** à des versions précises pour que tout le monde obtienne le même comportement.

---

## 5. Les DAGs Airflow

Six DAGs, dans `dags/` :

| DAG | Déclenchement | Rôle |
|---|---|---|
| `pipeline_projet` | manuel (lancé une fois par `airflow-bootstrap`) | **Pipeline principal.** Dépose les sources en Landing, attend les fichiers (Sensor), archive en Bronze (Dynamic Task Mapping), ingère l'API, valide chaque fichier contre un contrat de données, route les fichiers invalides en **quarantaine** (Branching), charge Silver en SQLite de façon incrémentale (UPSERT + watermark), charge le référentiel des machines, produit les tables Gold, notifie les alertes machine à n8n. Dure environ 2 minutes. |
| `api_streaming` | toutes les minutes, **créé en pause** | Streaming simulé : micro-lots de relevés, checkpoint, retry exponentiel, timeout, SLA et audit. |
| `gestion_incidents` | manuel | Panne volontaire en plein streaming, puis **reprise depuis le checkpoint** (aucun lot perdu ni dupliqué). Mettre `api_streaming` en pause pendant la démonstration. |
| `backfill_reprocess` | manuel, avec formulaire | 4 scénarios : `backfill_dates`, `backfill_manquants`, `reprocess_categorie`, `reprocess_fichier`. |
| `planification_stats` | `@hourly`, **créé en pause** | Rattrape automatiquement les jours Silver absents du Gold. |
| `etl_elt_decouplage` | manuel | Démonstration ETL contre ELT sur une base séparée (`demo_etl_elt.db`). Ne modifie jamais `projet.db`. |

### Commandes utiles

```bash
# Vérifier qu'aucun DAG n'est cassé
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list

# Lancer un DAG
docker compose exec airflow-scheduler airflow dags unpause api_streaming
docker compose exec airflow-scheduler airflow dags trigger pipeline_projet

# Voir l'état des runs
docker compose exec airflow-scheduler airflow dags list-runs pipeline_projet
```

Pour `backfill_reprocess` et `gestion_incidents`, utilisez le bouton **Trigger** de l'interface Airflow : il affiche le formulaire de paramètres.

Pour **enrichir les tableaux de bord**, lancez plusieurs fois `pipeline_projet`, `backfill_reprocess` ou activez `api_streaming` quelques minutes, puis actualisez Metabase.

---

## 6. Les données : Bronze, Silver, Gold

```
data/source/  ─► data/landing/ ─► data/bronze/ ─► validation ─┬─► data/db/projet.db (Silver) ─► Gold
data/api/ (via mock-api) ───────► data/bronze/                └─► data/quarantine/ (fichiers rejetés + .erreurs.txt)
```

| Dossier | Contenu |
|---|---|
| `data/source/` | Entrées : `ai4i2020.csv` et fichiers de test volontairement défectueux (`vide.csv`, `mauvais.csv`, `schema_drift.csv`, `types_invalides.csv`, `valeurs_manquantes.csv`, `casse.json`) qui alimentent la quarantaine ; `referentiel_machines.db` (référentiel SQL des machines). |
| `data/api/` | Les 3 pages JSON servies par `mock-api`. |
| `data/landing/`, `data/bronze/`, `data/staging/`, `data/stream/`, `data/silver/`, `data/gold/`, `data/quarantine/`, `data/output/` | Générés à l'exécution (ignorés par Git). `output/` contient les rapports JSON (bilans qualité, Gold, incidents). |
| `data/db/projet.db` | **Base métier SQLite**, créée au premier run. |
| `data/db/demo_etl_elt.db` | Base de la démonstration ETL / ELT. |

### Tables principales de `projet.db`

| Couche | Tables |
|---|---|
| Bronze / Silver | `bronze_lectures`, `silver_lectures`, `silver_machines`, `etat_pipeline`, `registre_fichiers_charges` |
| **Gold** | `gold_sante_par_type`, `gold_stats_journalieres`, `gold_alertes` (états ACTIVE / RESOLUE), `gold_qualite` |
| DataOps | `pipeline_runs` (audit : une ligne par run), `checkpoint_stream`, `alertes_envoyees` |

Le contrat détaillé de la couche Gold (colonnes, unités, cycle de vie des alertes) est dans `docs/contrat_interface_gold_dataops.md`.

### Consulter la base

```bash
docker compose exec airflow-scheduler python -c "import sqlite3; c=sqlite3.connect('/opt/airflow/data/db/projet.db'); print(c.execute('select count(*) from silver_lectures').fetchone())"
```

---

## 7. Alertes par e-mail (n8n + Mailpit)

Airflow envoie des webhooks à n8n, qui transforme le message en e-mail envoyé à Mailpit.

| Workflow n8n | Webhook (réseau Docker) | Déclenché quand |
|---|---|---|
| **Alerte pipeline** | `POST http://n8n:5678/webhook/alerte-pipeline` | une tâche d'un DAG échoue (règle `ONE_FAILED`) |
| **Alerte machine** | `POST http://n8n:5678/webhook/alerte-machine` | de nouvelles alertes `ACTIVE` apparaissent dans `gold_alertes` |

- Les e-mails arrivent dans Mailpit (<http://localhost:8025>), expéditeur `airflow@local.test`, destinataire `equipe@local.test`.
- **Alerte machine** : le tout premier passage sert de référence silencieuse (aucun e-mail pour les alertes existantes), pour éviter un envoi massif. Seules les alertes **nouvelles** déclenchent ensuite un e-mail, sans doublon (table `alertes_envoyees`).
- Si n8n est arrêté, l'envoi est journalisé et la tâche continue : une alerte ne fait jamais échouer le pipeline.
- Les URL se surchargent avec `N8N_WEBHOOK_URL_ALERTE` et `N8N_WEBHOOK_URL_ALERTE_MACHINE` dans `.env` ; une valeur vide désactive l'envoi.

**Tester l'envoi à la main** :

```bash
curl -X POST http://localhost:5678/webhook/alerte-pipeline \
  -H "Content-Type: application/json" \
  -d '{"titre":"Test","message":"Essai vers Mailpit"}'
```

Puis ouvrez <http://localhost:8025>. Sous PowerShell, utilisez `Invoke-RestMethod` avec le même corps JSON.

Les workflows sont stockés dans `n8n/` (`alerte-pipeline.json`, `alerte-machine.json`, `credentials.json` pour le SMTP de Mailpit).

---

## 8. Tableaux de bord (Metabase)

`metabase-init` crée automatiquement **trois collections**, chacune avec son tableau de bord et ses questions SQL :

| Collection / tableau de bord | Contenu |
|---|---|
| **Sante du pipeline** | runs par statut, résumé par DAG, derniers runs en échec ou hors SLA, runs par jour |
| **Surveillance des machines** | alertes actives, alertes par atelier et par type de risque, top 10 des machines, taux de risque par type de produit, tendances quotidienne et mensuelle |
| **Qualite des donnees** | taux de conformité du dernier run, erreurs de quarantaine par type, évolution des runs de qualité |

La source de vérité est dans le dépôt : `metabase/cards/card-40.json` à `card-53.json` (une question SQL par fichier) et `metabase/dashboards.json` (placement des cartes). `metabase/setup_metabase.py` (bibliothèque standard Python uniquement) lit ces fichiers et appelle l'API de Metabase.

Metabase accède à `projet.db` en **lecture seule** (volume monté `:ro`). Pour ajouter une question, créez un fichier `card-N.json` et déclarez-le dans `dashboards.json`, puis relancez `docker compose run --rm metabase-init` : les éléments déjà présents sont reconnus et ignorés.

---

## 9. Dépannage

```bash
docker compose ps -a                            # état de tous les services
docker compose logs airflow-bootstrap           # le premier run a-t-il réussi ?
docker compose logs metabase-init
docker compose logs n8n-init
docker compose logs airflow-worker --tail 50
```

| Symptôme | Cause probable |
|---|---|
| `FERNET_KEY` manquant ou invalide, Airflow ne démarre pas | La clé n'est pas dans `.env` (étape 2). |
| `metabase-init` : `projet.db (No such file or directory)` | `pipeline_projet` n'a pas abouti. Lisez `docker compose logs airflow-bootstrap`, corrigez, puis `docker compose run --rm metabase-init`. |
| `n8n-init` affiche `SQLITE_BUSY: database is locked` puis `tentative 1 echouee` | Normal : il réessaie tout seul. Il doit finir en `Exited (0)`. |
| `airflow-bootstrap` en `Exited (1)` | Soit `pipeline_projet` a échoué, soit le délai (20 min) est dépassé. Voir ses logs et le DAG dans Airflow. |
| Erreurs de permissions sur `data/` ou `logs/` (Linux) | `AIRFLOW_UID` ne correspond pas à votre `id -u` (étape 3). |
| Port déjà utilisé (3000, 5000, 5678, 8025, 8081) | Un autre programme occupe le port ; arrêtez-le ou changez `AIRFLOW_PORT` pour Airflow. |

**Arrêter** (les données sont conservées) :

```bash
docker compose stop
docker compose start        # reprendre
```

**Tout réinitialiser** (supprime les volumes Airflow, n8n et Metabase) :

```bash
docker compose down -v
rm data/db/projet.db        # PowerShell : Remove-Item data\db\projet.db
docker compose up -d
```

> `docker compose down -v` détruit les tableaux de bord et les workflows modifiés à la main dans Metabase et n8n. Ne l'utilisez que si vous voulez repartir de zéro.

---

## 10. Tests

Les tests unitaires (pytest) sont dans `tests/` et portent sur la logique DataOps : streaming et résilience, incidents, backfill, observabilité et SLA, alertes machine. Ils s'exécutent **sur le poste**, pas dans Docker :

```bash
pip install pytest
pytest
```

Pour vérifier que tous les DAGs se chargent sans erreur ni cycle :

```bash
docker compose exec -T airflow-worker python /opt/airflow/scripts/verifier_dagbag.py
```

(code de sortie 0 si tout est correct, utilisable en CI.)

---

## 11. Arborescence

```
.
├── docker-compose.yaml        Tous les services
├── .env.example               Modèle de configuration (copier vers .env)
├── config/
│   ├── contrat_donnees.json   Contrat de validation des fichiers
│   ├── regles_metier.json     Seuils des règles de risque
│   └── airflow.cfg
├── dags/                      Les 6 DAGs (voir section 5)
├── scripts/                   Logique métier appelée par les DAGs (montée en lecture seule)
│   ├── ingestion_*.py         Batch, API, SQL
│   ├── validation_donnees.py  Contrat de données
│   ├── quarantaine.py         Rejet des fichiers invalides
│   ├── transformation_silver.py, chargement_incremental.py, detection_anomalies.py
│   ├── production_gold.py     Tables Gold et exports CSV
│   ├── base_donnees.py        Schéma SQLite (Bronze, Silver, Gold)
│   ├── dataops_lib.py, streaming_lib.py, incident_lib.py, backfill_lib.py
│   ├── observabilite_lib.py, observabilite_airflow.py   Audit, SLA, alertes
│   └── generation_*.py        Génération des jeux de test
├── mock_api/                  Serveur de l'API simulée (Dockerfile + server.py)
├── n8n/                       Workflows et credential SMTP importés automatiquement
├── metabase/                  Questions, tableaux de bord et script d'initialisation
├── tests/                     Tests pytest
├── docs/                      Contrat Gold ↔ DataOps, documentation ETL / ELT
└── data/                      Sources, zones de traitement et base SQLite
```

---

## 12. Limites connues

- **SQLite** n'accepte qu'un seul écrivain à la fois ; PostgreSQL serait préférable en production.
- L'API et le streaming sont **simulés**. Les e-mails vont dans Mailpit, jamais vers l'extérieur.
- Le jeu de données n'a pas de colonne de temps : `date_mesure` est **générée** à partir de `UDI`.
- Le backfill est fait par des scénarios SQL maison, pas par la commande native `airflow backfill`.
- La configuration est celle d'un **environnement de démonstration** : comptes factices, cookies n8n non sécurisés, Airflow sans HTTPS. Ne pas l'utiliser en production.
- Le lancement automatique a été validé **sous Windows (Docker Desktop)**. Sous Linux, il n'a **pas** été testé : les points à surveiller sont `AIRFLOW_UID` et les permissions de `data/` et `logs/`. Merci de signaler tout problème.

## Source des données

AI4I 2020 Predictive Maintenance Dataset (UCI Machine Learning Repository).