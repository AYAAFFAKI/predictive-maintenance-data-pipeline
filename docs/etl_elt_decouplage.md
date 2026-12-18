# Démonstration ETL, ELT et Découplage des Traitements

Ce document présente le DAG de démonstration `etl_elt_decouplage` ([dags/etl_elt_decouplage.py](../dags/etl_elt_decouplage.py)), conçu pour illustrer concrètement les approches **ETL** et **ELT** ainsi que le **découplage entre ingestion et consommation** sur la base dédiée `data/db/demo_etl_elt.db`.

> Le pipeline principal (`pipeline_projet.py`) et la base métier `data/db/projet.db` conservent intégralement leur architecture et leurs données sans aucune modification.

---

## 1. Découplage par manifeste persistant et empreintes SHA-256

1. Au lieu de relancer les connecteurs sources (`data/source/` ou API REST) pour chaque traitement, la tâche `preparer_entree_commune` lit l'interface persistante `data/staging/manifeste_valides.json`.
2. Elle vérifie strictement :
   - la version du contrat (`1.0.0`),
   - les préfixes Bronze autorisés (`data/bronze/batch/`, `data/bronze/api/`),
   - l'existence physique et l'empreinte **SHA-256** de chacune des 6 archives conformes,
   - les statuts de validation et le nombre exact de relevés (`10 000`).
3. Elle produit un **instantané immuable** par run (`instantane_manifeste.json`) accompagné de sa propre empreinte SHA-256, garantissant que **ETL** et **ELT** consomment exactement les mêmes données d'entrée sans dépendre des sources initiales et sans transiter les 10 000 lignes dans XCom.

---

## 2. Fonctionnement comparé des deux approches

### 2.1 Approche ETL (`scripts/pipeline_etl.py`)
Ordre réel : **Extract → Transform (Python) → Load (`etl_lectures`)**

1. **Extract (`extraire_etl`)** : lit les 6 archives Bronze depuis l'instantané validé et dépose `etl_extrait.json`.
2. **Transform (`transformer_etl`)** : normalise les colonnes, convertit les types, vérifie les identifiants/dates et l'unicité des UDI, puis calcule en Python `ecart_temperature_k`, `puissance_w`, `charge_usure` et les 4 risques métier via `detection_anomalies.py` **avant** tout accès à SQLite.
3. **Load (`charger_etl`)** : insère/met à jour par UPSERT paramétré (`ON CONFLICT(udi) DO UPDATE`) les données déjà transformées dans `etl_lectures`.

### 2.2 Approche ELT (`scripts/pipeline_elt.py`)
Ordre réel : **Extract → Load brut (`elt_brut`) → Transform SQL (`elt_lectures`)**

1. **Extract (`extraire_elt`)** : lit les mêmes 6 archives Bronze de manière indépendante (sans réutiliser les artefacts ETL) en conservant les valeurs brutes texte (`elt_extrait.json`).
2. **Load brut (`charger_brut_elt`)** : charge directement les relevés bruts non enrichis dans `elt_brut`, **sans aucun calcul métier ni conversion de risque en Python**.
3. **Transform SQL (`transformer_elt_sql`)** : exécute dans SQLite une requête CTE `INSERT INTO elt_lectures (...) WITH base_normalisee AS (... TRIM, CAST, REPLACE ...), variables_metier AS (...), evaluation_risques AS (... CASE WHEN ...), synthese_finale AS (...) SELECT ... ON CONFLICT(udi) DO UPDATE ...`, avec `math.pi` et les seuils issus de `config/regles_metier.json` passés en paramètres SQL liés (`?`).

---

## 3. Graphe du DAG `etl_elt_decouplage`

```text
debut
  → preparer_entree_commune
  → extraire_etl → transformer_etl → charger_etl
  → extraire_elt → charger_brut_elt → transformer_elt_sql
  → comparer_resultats → exporter_bilan → fin
```

Les tâches sont enchaînées séquentiellement afin d'éviter toute contention d'écriture simultanée sur `demo_etl_elt.db`, tout en conservant une indépendance fonctionnelle stricte entre ETL et ELT.

---

## 4. Résultats, tolérance et limites

- Les deux approches produisent exactement `10 000` relevés uniques, `20` machines, `8 992` `NORMAL`, `1 008` `A_SURVEILLER` (`115` thermiques, `95` puissance, `98` surcharge, `801` usure), `339` pannes historiques et `0` différence métier (`CONFORME_IDENTIQUE`).
- Les comparaisons flottantes (`temperature_air_k`, `puissance_w`, etc.) appliquent une tolérance documentée `1e-9` (double précision IEEE 754) ; tous les indicateurs binaires, statuts, dates et UDI exigent une égalité exacte.
- **Limites observées** : la mesure porte sur `10 000` lignes dans un moteur mono-fichier SQLite soumis au cache OS et à la virtualisation Docker Desktop/WSL2. Ces durées illustrent le comportement local du démonstrateur et ne permettent pas de conclure à la supériorité universelle d'une approche sur des entrepôts distribués à très grand volume.
