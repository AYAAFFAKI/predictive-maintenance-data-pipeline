# Contrat d'interface Couche Gold ↔ DataOps (Metabase / n8n)

Ce document décrit les tables SQLite et exports CSV de la couche **Gold** produits par le pipeline Data Engineering afin qu'ils soient directement exploitables par la partie DataOps (tableaux de bord Metabase et workflows de notification n8n).

---

## 1. Emplacement de la base et des exports

- **Base SQLite métier** : `data/db/projet.db` (distincte de PostgreSQL réservé aux métadonnées Airflow).
- **Dossier des exports CSV Gold** : `data/gold/`
- **Bilan JSON de synthèse Gold** : `data/output/bilan_gold.json`

---

## 2. Tables SQLite Gold (`data/db/projet.db`)

### 2.1 `gold_sante_par_type`
Agrégations par variante de produit (`L`, `M`, `H` — et non type de machine industrielle).

- **Clé primaire** : `type_produit` (`TEXT` : `'L'`, `'M'`, `'H'`)
- **Colonnes principales** :
  - `nb_releves` (`INTEGER`) : nombre total de relevés de la variante.
  - `nb_releves_normaux` (`INTEGER`) : relevés avec `statut_sante = 'NORMAL'`.
  - `nb_releves_a_surveiller` (`INTEGER`) : relevés avec `statut_sante = 'A_SURVEILLER'`.
  - `taux_releves_a_risque_pct` (`REAL`) : `100.0 * nb_releves_a_surveiller / nb_releves` (en `%`).
  - `nb_risques_thermiques`, `nb_risques_puissance`, `nb_risques_surcharge`, `nb_risques_usure` (`INTEGER`).
  - `nb_pannes_historiques` (`INTEGER`) : somme des `panne_machine = 1` historiques.
  - `temperature_air_moyenne_k`, `temperature_process_moyenne_k` (`REAL`, en Kelvin `K`).
  - `vitesse_rotation_moyenne_rpm` (`REAL`, en `rpm`).
  - `couple_moyen_nm` (`REAL`, en `Nm`).
  - `puissance_moyenne_w` (`REAL`, en Watts `W`).
  - `usure_moyenne_min` (`REAL`, en minutes `min`).
  - `date_actualisation` (`TEXT`, horodatage UTC ISO-8601).

### 2.2 `gold_alertes`
Situations industrielles à surveiller issues des règles métier (`risque_global = 1`), destinées à la supervision et à l'exploitation n8n (sans calcul de probabilité ni prédiction ML).

- **Clé primaire** : `alerte_id` (`TEXT`, identifiant déterministe stable `'ALT-' || printf('%06d', udi)`, ex. `ALT-000049`).
- **Contrainte d'unicité** : `UNIQUE (udi)` (une seule alerte logique par `udi`, même si plusieurs risques se cumulent).
- **Cycle de vie (`etat_alerte`)** :
  - `'ACTIVE'` : le relevé présente au moins un risque selon `config/regles_metier.json`.
  - `'RESOLUE'` : conservée dans l'historique si une correction ultérieure du relevé annule les risques (`date_creation_alerte` préservée, `date_actualisation` mise à jour).
- **Colonnes** : `alerte_id`, `udi`, `machine_id`, `nom_machine`, `atelier`, `emplacement`, `date_mesure` (`YYYY-MM-DD HH:MM:SS`), `type_produit`, `risque_thermique`, `risque_puissance`, `risque_surcharge`, `risque_usure`, `nombre_risques` (`0..4`), `motifs_risque` (liste séparée par `; ` ou `AUCUN`), `statut_sante` (`NORMAL` / `A_SURVEILLER`), `version_regles`, `date_creation_alerte`, `date_actualisation`, `etat_alerte`.

### 2.3 `gold_stats_journalieres`
Agrégations journalières calculées à partir des mesures industrielles (`DATE(date_mesure)`).

- **Clé primaire** : `date_jour` (`TEXT`, format `YYYY-MM-DD`).
- **Colonnes** : `date_jour`, `nb_releves`, `nb_machines_distinctes`, `nb_releves_normaux`, `nb_releves_a_surveiller`, `taux_releves_a_risque_pct` (`%`), `nb_pannes_historiques`, `nb_risques_thermiques`, `nb_risques_puissance`, `nb_risques_surcharge`, `nb_risques_usure`, `temperature_air_moyenne_k` (`K`), `temperature_process_moyenne_k` (`K`), `ecart_temperature_moyen_k` (`K`), `puissance_moyenne_w` (`W`), `puissance_min_w` (`W`), `puissance_max_w` (`W`), `couple_moyen_nm` (`Nm`), `usure_moyenne_min` (`min`), `date_actualisation` (UTC ISO-8601).

### 2.4 `gold_qualite`
Historique de conformité des fichiers et statistiques de chargement incrémental par exécution (distinct de la table technique DataOps `pipeline_runs`).

- **Clé primaire** : `run_id` (`TEXT`, identifiant du DAG run Airflow).
- **Colonnes** : `run_id`, `date_execution`, `version_contrat`, `nb_fichiers_analyses`, `nb_fichiers_valides`, `nb_fichiers_invalides`, `taux_conformite_fichiers_pct` (taux sur les fichiers reçus, incluant les fichiers de test invalides, distinct de la qualité des mesures), `nb_releves_acceptes`, `nb_udi_uniques`, `nb_doublons`, `nb_fichiers_quarantaine`, `nb_erreurs_schema_drift`, `nb_erreurs_syntaxe_json`, `nb_erreurs_type`, `nb_erreurs_valeurs_manquantes`, `nb_erreurs_fichier_vide`, `nb_releves_inseres`, `nb_releves_mis_a_jour`, `nb_releves_arrives_en_retard`.

---

## 3. Format des exports CSV (`data/gold/`)

Tous les fichiers sont encodés en **UTF-8**, séparateur virgule (`,`), en-tête sur la 1ʳᵉ ligne, écrits de manière atomique et triés de façon déterministe :

| Fichier | Table source | Ordre de tri |
|---|---|---|
| `data/gold/sante_par_type.csv` | `gold_sante_par_type` | `type_produit ASC` |
| `data/gold/alertes.csv` | `gold_alertes` | `udi ASC` |
| `data/gold/stats_journalieres.csv` | `gold_stats_journalieres` | `date_jour ASC` |
| `data/gold/qualite.csv` | `gold_qualite` | `date_execution ASC, run_id ASC` |
