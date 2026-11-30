# predictive-maintenance-data-pipeline

Pipeline de données orchestré avec **Apache Airflow 3** sur le jeu de données **AI4I 2020 Predictive Maintenance**. Projet « fil rouge » : il se complète à chaque séance du cours, chaque étape étant livrée sous forme d'un DAG indépendant.

## Objectifs

- Accepter plusieurs formats de fichiers (CSV, JSON, fichier plat)
- Traiter les données en batch et en streaming simulé (micro-lots)
- Découpler les étapes et définir des contrats entre les tâches
- Rester idempotent (UPSERT, pas de doublons) et survivre aux pannes (retry, timeout, checkpoint)
- Comparer ETL et ELT
- Ingérer une API (simulée) et une base SQL
- Planifier, journaliser, rejouer des données (2 scénarios de backfill et 2 de reprocessing, tous sélectifs)

## Jeu de données

`ai4i2020.csv` : 10 000 enregistrements, 14 colonnes (identifiants, type de produit L/M/H, températures, vitesse de rotation, couple, usure de l'outil, panne machine et 5 types de pannes : TWF, HDF, PWF, OSF, RNF).

- Le fichier commence par un BOM : lecture en `utf-8-sig`.
- Clé de l'UPSERT : `UDI`.
- Le fichier ne contient pas de colonne de temps : une colonne `date_mesure` est ajoutée à l'étape `transform` (voir « Limites »).

## Architecture

```
Docker Desktop
├── Airflow 3 : scheduler, worker (CeleryExecutor)
├── Redis (broker) + PostgreSQL (base interne d'Airflow)
├── mock-api (serveur HTTP Python qui simule une API paginée)
└── Volume partagé ./data  ->  /opt/airflow/data
```

Les tâches ne s'échangent que des fichiers et des tables SQL (découplage). Le code n'utilise que les modules standard de Python (`csv`, `json`, `sqlite3`, `urllib`) : aucune dépendance à ajouter dans l'image Docker.

## Arborescence

```
airflow-docker/
├── docker-compose.yaml
├── .env
├── dags/
│   ├── pipeline_projet.py
│   ├── etl_elt_decouplage.py
│   ├── api_streaming.py
│   ├── gestion_incidents.py
│   └── backfill_reprocess.py     (2 DAGs : backfill_reprocess et planification_stats)
├── mock_api/
│   └── server.py
├── logs/  plugins/  config/
└── data/
    ├── source/       fichiers d'entrée (ai4i2020.csv, fichiers de test)
    ├── api/          pages JSON servies par mock-api
    ├── landing/      zone commune des sources (contrat)
    ├── staging/      copies normalisées
    ├── stream/       micro-lots du streaming
    ├── quarantine/   fichiers rejetés + .erreurs.txt
    ├── output/       rapports JSON
    └── db/           projet.db (SQLite)
```

## Les DAGs

| Étape | DAG | Contenu |
|---|---|---|
| 1 | `pipeline_projet` | Pipeline générique : sensor, détection de format, contrat, branching, transform, UPSERT, quarantaine, rapport |
| 2 | `etl_elt_decouplage` | Deux sources dans `landing`, puis traitement ETL et ELT comparés |
| 3 | `api_streaming` | Ingestion d'une API paginée et streaming simulé par micro-lots |
| 4 | `gestion_incidents` | Retry, timeout, panne et reprise sur checkpoint |
| 5 | `backfill_reprocess` | 2 scénarios de backfill et 2 de reprocessing (sélectifs, via requête SQL) |
| 5 | `planification_stats` | Planification `@hourly`, créé en pause |

## Prérequis

- Docker Desktop (Windows, macOS ou Linux)
- Git

## Démarrage

```bash
git clone https://github.com/<utilisateur>/predictive-maintenance-data-pipeline.git
cd predictive-maintenance-data-pipeline

docker compose up airflow-init
docker compose up -d
```

Interface Airflow : <http://localhost:8080>

Vérifier qu'aucun DAG n'est cassé :

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list
```

Déclencher un DAG en ligne de commande :

```bash
docker compose exec airflow-scheduler airflow dags trigger pipeline_projet
docker compose exec airflow-scheduler airflow dags unpause planification_stats
```

Pour `backfill_reprocess`, utiliser le bouton Trigger de l'interface : il affiche le formulaire de paramètres (scénario, dates, type).

## Vérifier les résultats

Compter les lignes chargées (attendu : 10 000, et le nombre reste identique si on relance le DAG) :

```bash
docker compose exec airflow-scheduler python -c "import sqlite3; c=sqlite3.connect('/opt/airflow/data/db/projet.db'); print(c.execute('select count(*) from ai4i2020').fetchone())"
```

Voir les rapports et la quarantaine :

```bash
docker compose exec airflow-scheduler cat /opt/airflow/data/output/rapport.json
docker compose exec airflow-scheduler ls /opt/airflow/data/quarantine
```

En cas de problème :

```bash
docker compose logs airflow-worker --tail 50
```

Arrêter proprement (les données sont conservées) :

```bash
docker compose stop
```

## Concepts du cours appliqués

Sensor, Branching, Trigger Rules (`ONE_FAILED`, `NONE_FAILED_MIN_ONE_SUCCESS`, `ALL_DONE`), Dynamic Task Mapping, contrats entre tâches, idempotence (UPSERT), retry et timeout, checkpoint, scheduling, backfill et reprocessing.

## Limites

- SQLite n'accepte qu'un seul écrivain à la fois ; PostgreSQL serait préférable en production.
- L'API et le streaming sont simulés ; les alertes s'écrivent dans les logs, sans e-mail.
- Le jeu de données n'a pas de colonne de temps : `date_mesure` est générée à partir de `UDI` et ne provient pas des données d'origine.
- Le backfill est réalisé par des scénarios SQL maison, pas par la commande native `airflow backfill`.

## Source des données

AI4I 2020 Predictive Maintenance Dataset (UCI Machine Learning Repository).