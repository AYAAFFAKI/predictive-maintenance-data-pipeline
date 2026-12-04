"""
Phase 4 - Étape 1 : Gestion de la base de données métier SQLite (data/db/projet.db).

Ce module utilise uniquement la bibliothèque standard `sqlite3` pour ouvrir/fermer
les connexions, initialiser les tables `bronze_lectures` et `silver_lectures` avec
leurs contraintes SQL, exécuter des requêtes paramétrées et contrôler le contenu
des tables.

Note : cette base métier SQLite est totalement distincte de PostgreSQL, qui reste
réservé aux métadonnées internes d'Apache Airflow.
"""

import sqlite3
from pathlib import Path


# ==============================================================================
# 1. Configuration par défaut
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_BD_DEFAUT = RACINE_PROJET / "data" / "db" / "projet.db"


# ==============================================================================
# 2. Connexion et initialisation des tables
# ==============================================================================
def ouvrir_connexion(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> sqlite3.Connection:
    """Ouvre une connexion SQLite avec row_factory et clés étrangères activées."""
    chemin_bd = Path(chemin_bd)
    chemin_bd.parent.mkdir(parents=True, exist_ok=True)
    connexion = sqlite3.connect(str(chemin_bd), timeout=30.0)
    connexion.row_factory = sqlite3.Row
    connexion.execute("PRAGMA foreign_keys = ON;")
    return connexion


def fermer_connexion(connexion: sqlite3.Connection | None) -> None:
    """Ferme proprement une connexion SQLite si elle est ouverte."""
    if connexion is not None:
        connexion.close()


def creer_tables(connexion: sqlite3.Connection) -> None:
    """
    Crée les tables `bronze_lectures` et `silver_lectures` dans une transaction.

    La structure est prévue pour rester compatible avec les futures tables
    `silver_machines` et `etat_pipeline` sans les créer dans ce bloc.
    """
    sql_bronze = """
    CREATE TABLE IF NOT EXISTS bronze_lectures (
        udi INTEGER PRIMARY KEY CHECK (udi >= 1),
        product_id TEXT NOT NULL,
        type_produit TEXT NOT NULL CHECK (type_produit IN ('L', 'M', 'H')),
        air_temperature_k REAL NOT NULL CHECK (air_temperature_k > 0.0),
        process_temperature_k REAL NOT NULL CHECK (process_temperature_k > 0.0),
        rotational_speed_rpm INTEGER NOT NULL CHECK (rotational_speed_rpm >= 0),
        torque_nm REAL NOT NULL CHECK (torque_nm >= 0.0),
        tool_wear_min INTEGER NOT NULL CHECK (tool_wear_min >= 0),
        machine_failure INTEGER NOT NULL CHECK (machine_failure IN (0, 1)),
        twf INTEGER NOT NULL CHECK (twf IN (0, 1)),
        hdf INTEGER NOT NULL CHECK (hdf IN (0, 1)),
        pwf INTEGER NOT NULL CHECK (pwf IN (0, 1)),
        osf INTEGER NOT NULL CHECK (osf IN (0, 1)),
        rnf INTEGER NOT NULL CHECK (rnf IN (0, 1)),
        machine_id TEXT NOT NULL,
        date_mesure TEXT NOT NULL,
        source_donnee TEXT NOT NULL,
        fichier_source TEXT NOT NULL,
        sha256_source TEXT NOT NULL,
        date_chargement TEXT NOT NULL,
        version_contrat TEXT NOT NULL
    );
    """

    sql_silver = """
    CREATE TABLE IF NOT EXISTS silver_lectures (
        udi INTEGER PRIMARY KEY CHECK (udi >= 1),
        product_id TEXT NOT NULL,
        type_produit TEXT NOT NULL CHECK (type_produit IN ('L', 'M', 'H')),
        temperature_air_k REAL NOT NULL CHECK (temperature_air_k > 0.0),
        temperature_process_k REAL NOT NULL CHECK (temperature_process_k > 0.0),
        vitesse_rotation_rpm INTEGER NOT NULL CHECK (vitesse_rotation_rpm >= 0),
        couple_nm REAL NOT NULL CHECK (couple_nm >= 0.0),
        usure_outil_min INTEGER NOT NULL CHECK (usure_outil_min >= 0),
        panne_machine INTEGER NOT NULL CHECK (panne_machine IN (0, 1)),
        twf INTEGER NOT NULL CHECK (twf IN (0, 1)),
        hdf INTEGER NOT NULL CHECK (hdf IN (0, 1)),
        pwf INTEGER NOT NULL CHECK (pwf IN (0, 1)),
        osf INTEGER NOT NULL CHECK (osf IN (0, 1)),
        rnf INTEGER NOT NULL CHECK (rnf IN (0, 1)),
        machine_id TEXT NOT NULL,
        date_mesure TEXT NOT NULL,
        source_donnee TEXT NOT NULL,
        fichier_source TEXT NOT NULL,
        sha256_source TEXT NOT NULL,
        date_chargement TEXT NOT NULL,
        version_contrat TEXT NOT NULL
    );
    """

    sql_index_machine = """
    CREATE INDEX IF NOT EXISTS idx_silver_machine_id
    ON silver_lectures (machine_id);
    """

    sql_index_date = """
    CREATE INDEX IF NOT EXISTS idx_silver_date_mesure
    ON silver_lectures (date_mesure);
    """

    with connexion:
        connexion.execute(sql_bronze)
        connexion.execute(sql_silver)
        connexion.execute(sql_index_machine)
        connexion.execute(sql_index_date)


def creer_table_silver_machines(connexion: sqlite3.Connection) -> None:
    """Crée la table `silver_machines` (clé primaire `machine_id`) si absente."""
    sql_machines = """
    CREATE TABLE IF NOT EXISTS silver_machines (
        machine_id TEXT PRIMARY KEY,
        nom_machine TEXT NOT NULL,
        atelier TEXT NOT NULL,
        emplacement TEXT NOT NULL,
        date_mise_service TEXT NOT NULL,
        source_donnee TEXT NOT NULL,
        fichier_source TEXT NOT NULL,
        sha256_source TEXT NOT NULL,
        date_chargement TEXT NOT NULL
    );
    """
    with connexion:
        connexion.execute(sql_machines)


def migrer_schema_silver_anomalies(connexion: sqlite3.Connection) -> list[str]:
    """
    Migration non destructive de `silver_lectures` via ALTER TABLE ADD COLUMN
    pour ajouter les variables métier et indicateurs de risque sans perdre les
    données ou dates de chargement existantes.
    """
    colonnes_existantes = {
        ligne["name"]
        for ligne in connexion.execute("PRAGMA table_info(silver_lectures)").fetchall()
    }

    nouvelles_colonnes = [
        ("ecart_temperature_k", "REAL"),
        ("puissance_w", "REAL"),
        ("charge_usure", "REAL"),
        ("risque_thermique", "INTEGER CHECK (risque_thermique IN (0, 1))"),
        ("risque_puissance", "INTEGER CHECK (risque_puissance IN (0, 1))"),
        ("risque_surcharge", "INTEGER CHECK (risque_surcharge IN (0, 1))"),
        ("risque_usure", "INTEGER CHECK (risque_usure IN (0, 1))"),
        ("nombre_risques", "INTEGER CHECK (nombre_risques >= 0)"),
        ("risque_global", "INTEGER CHECK (risque_global IN (0, 1))"),
        ("statut_sante", "TEXT CHECK (statut_sante IN ('NORMAL', 'A_SURVEILLER'))"),
        ("motifs_risque", "TEXT"),
        ("version_regles", "TEXT"),
    ]

    ajoutees = []
    with connexion:
        for nom_col, definition in nouvelles_colonnes:
            if nom_col not in colonnes_existantes:
                connexion.execute(
                    f"ALTER TABLE silver_lectures ADD COLUMN {nom_col} {definition}"
                )
                ajoutees.append(nom_col)
    return ajoutees


def creer_vue_silver_enrichie(connexion: sqlite3.Connection) -> None:
    """
    Crée (ou met à jour la définition de) la vue SQL `v_silver_lectures_enrichies`
    par LEFT JOIN sur `machine_id` entre `silver_lectures` et `silver_machines`.
    """
    creer_table_silver_machines(connexion)
    migrer_schema_silver_anomalies(connexion)

    sql_vue = """
    CREATE VIEW IF NOT EXISTS v_silver_lectures_enrichies AS
    SELECT
        l.udi,
        l.product_id,
        l.type_produit,
        l.temperature_air_k,
        l.temperature_process_k,
        l.vitesse_rotation_rpm,
        l.couple_nm,
        l.usure_outil_min,
        l.panne_machine,
        l.twf,
        l.hdf,
        l.pwf,
        l.osf,
        l.rnf,
        l.machine_id,
        l.date_mesure,
        l.source_donnee,
        l.fichier_source,
        l.sha256_source,
        l.date_chargement,
        l.version_contrat,
        l.ecart_temperature_k,
        l.puissance_w,
        l.charge_usure,
        l.risque_thermique,
        l.risque_puissance,
        l.risque_surcharge,
        l.risque_usure,
        l.nombre_risques,
        l.risque_global,
        l.statut_sante,
        l.motifs_risque,
        l.version_regles,
        m.nom_machine,
        m.atelier,
        m.emplacement,
        m.date_mise_service,
        CASE WHEN m.machine_id IS NOT NULL THEN 1 ELSE 0 END AS machine_referencee
    FROM silver_lectures AS l
    LEFT JOIN silver_machines AS m
        ON l.machine_id = m.machine_id;
    """
    with connexion:
        connexion.execute(sql_vue)


def _colonnes_table(connexion: sqlite3.Connection, nom_table: str) -> set[str]:
    """Retourne l'ensemble des noms de colonnes actuels d'une table SQLite."""
    return {
        ligne["name"]
        for ligne in connexion.execute(f"PRAGMA table_info({nom_table})").fetchall()
    }


def migrer_schema_bloc6(connexion: sqlite3.Connection) -> dict[str, list[str]]:
    """
    Migration non destructive du Bloc 6 via ALTER TABLE ADD COLUMN :
    ajoute `date_mise_a_jour` et `empreinte_contenu` sur `bronze_lectures`,
    `silver_lectures` et `silver_machines`, ainsi que l'index composite
    `(date_mesure, udi)` pour le calcul rapide du Watermark.
    """
    tables_cibles = ("bronze_lectures", "silver_lectures", "silver_machines")
    colonnes_bloc6 = (
        ("date_mise_a_jour", "TEXT"),
        ("empreinte_contenu", "TEXT"),
    )
    ajouts: dict[str, list[str]] = {t: [] for t in tables_cibles}

    with connexion:
        for table in tables_cibles:
            existantes = _colonnes_table(connexion, table)
            for nom_col, definition in colonnes_bloc6:
                if nom_col not in existantes:
                    connexion.execute(
                        f"ALTER TABLE {table} ADD COLUMN {nom_col} {definition}"
                    )
                    ajouts[table].append(nom_col)
        connexion.execute(
            "CREATE INDEX IF NOT EXISTS idx_silver_date_udi "
            "ON silver_lectures (date_mesure, udi);"
        )
    return ajouts


def creer_tables_etat_incremental(connexion: sqlite3.Connection) -> None:
    """
    Crée les tables techniques persistantes `etat_pipeline` (Watermark) et
    `registre_fichiers_charges` (historique des fichiers chargés avec succès).
    """
    sql_etat = """
    CREATE TABLE IF NOT EXISTS etat_pipeline (
        flux_id TEXT PRIMARY KEY,
        watermark_date_mesure TEXT NOT NULL,
        watermark_udi INTEGER NOT NULL CHECK (watermark_udi >= 0),
        dernier_run_id TEXT,
        derniere_date_maj_etat TEXT NOT NULL,
        nb_total_releves INTEGER NOT NULL CHECK (nb_total_releves >= 0),
        nb_fichiers_valides_cumul INTEGER NOT NULL CHECK (nb_fichiers_valides_cumul >= 0),
        statut_dernier_traitement TEXT NOT NULL,
        version_contrat TEXT NOT NULL,
        version_regles_metier TEXT NOT NULL
    );
    """

    sql_registre = """
    CREATE TABLE IF NOT EXISTS registre_fichiers_charges (
        id_registre INTEGER PRIMARY KEY AUTOINCREMENT,
        flux_id TEXT NOT NULL,
        nom_fichier TEXT NOT NULL,
        chemin_bronze TEXT NOT NULL,
        source_donnee TEXT NOT NULL,
        sha256_fichier TEXT NOT NULL,
        version_contrat TEXT NOT NULL,
        nb_releves INTEGER NOT NULL CHECK (nb_releves >= 0),
        statut_chargement TEXT NOT NULL,
        date_chargement TEXT NOT NULL,
        dernier_run_id TEXT,
        UNIQUE (flux_id, chemin_bronze, sha256_fichier)
    );
    """

    sql_idx_registre = """
    CREATE INDEX IF NOT EXISTS idx_registre_flux_fichier
    ON registre_fichiers_charges (flux_id, nom_fichier);
    """

    with connexion:
        connexion.execute(sql_etat)
        connexion.execute(sql_registre)
        connexion.execute(sql_idx_registre)


def creer_tables_gold(connexion: sqlite3.Connection) -> None:
    """
    Crée les quatre tables de la couche Gold si elles n'existent pas encore :
      - gold_sante_par_type
      - gold_alertes
      - gold_stats_journalieres
      - gold_qualite
    """
    sql_sante_type = """
    CREATE TABLE IF NOT EXISTS gold_sante_par_type (
        type_produit TEXT PRIMARY KEY CHECK (type_produit IN ('L', 'M', 'H')),
        nb_releves INTEGER NOT NULL CHECK (nb_releves >= 0),
        nb_releves_normaux INTEGER NOT NULL CHECK (nb_releves_normaux >= 0),
        nb_releves_a_surveiller INTEGER NOT NULL CHECK (nb_releves_a_surveiller >= 0),
        taux_releves_a_risque_pct REAL NOT NULL,
        nb_risques_thermiques INTEGER NOT NULL CHECK (nb_risques_thermiques >= 0),
        nb_risques_puissance INTEGER NOT NULL CHECK (nb_risques_puissance >= 0),
        nb_risques_surcharge INTEGER NOT NULL CHECK (nb_risques_surcharge >= 0),
        nb_risques_usure INTEGER NOT NULL CHECK (nb_risques_usure >= 0),
        nb_pannes_historiques INTEGER NOT NULL CHECK (nb_pannes_historiques >= 0),
        temperature_air_moyenne_k REAL NOT NULL,
        temperature_process_moyenne_k REAL NOT NULL,
        vitesse_rotation_moyenne_rpm REAL NOT NULL,
        couple_moyen_nm REAL NOT NULL,
        puissance_moyenne_w REAL NOT NULL,
        usure_moyenne_min REAL NOT NULL,
        date_actualisation TEXT NOT NULL
    );
    """

    sql_alertes = """
    CREATE TABLE IF NOT EXISTS gold_alertes (
        alerte_id TEXT PRIMARY KEY,
        udi INTEGER NOT NULL UNIQUE CHECK (udi >= 1),
        machine_id TEXT NOT NULL,
        nom_machine TEXT,
        atelier TEXT,
        emplacement TEXT,
        date_mesure TEXT NOT NULL,
        type_produit TEXT NOT NULL CHECK (type_produit IN ('L', 'M', 'H')),
        risque_thermique INTEGER NOT NULL CHECK (risque_thermique IN (0, 1)),
        risque_puissance INTEGER NOT NULL CHECK (risque_puissance IN (0, 1)),
        risque_surcharge INTEGER NOT NULL CHECK (risque_surcharge IN (0, 1)),
        risque_usure INTEGER NOT NULL CHECK (risque_usure IN (0, 1)),
        nombre_risques INTEGER NOT NULL CHECK (nombre_risques >= 0),
        motifs_risque TEXT NOT NULL,
        statut_sante TEXT NOT NULL CHECK (statut_sante IN ('NORMAL', 'A_SURVEILLER')),
        version_regles TEXT NOT NULL,
        date_creation_alerte TEXT NOT NULL,
        date_actualisation TEXT NOT NULL,
        etat_alerte TEXT NOT NULL CHECK (etat_alerte IN ('ACTIVE', 'RESOLUE'))
    );
    """

    sql_idx_alertes = """
    CREATE INDEX IF NOT EXISTS idx_gold_alertes_etat_date
    ON gold_alertes (etat_alerte, date_mesure);
    """

    sql_stats_jour = """
    CREATE TABLE IF NOT EXISTS gold_stats_journalieres (
        date_jour TEXT PRIMARY KEY,
        nb_releves INTEGER NOT NULL CHECK (nb_releves >= 0),
        nb_machines_distinctes INTEGER NOT NULL CHECK (nb_machines_distinctes >= 0),
        nb_releves_normaux INTEGER NOT NULL CHECK (nb_releves_normaux >= 0),
        nb_releves_a_surveiller INTEGER NOT NULL CHECK (nb_releves_a_surveiller >= 0),
        taux_releves_a_risque_pct REAL NOT NULL,
        nb_pannes_historiques INTEGER NOT NULL CHECK (nb_pannes_historiques >= 0),
        nb_risques_thermiques INTEGER NOT NULL CHECK (nb_risques_thermiques >= 0),
        nb_risques_puissance INTEGER NOT NULL CHECK (nb_risques_puissance >= 0),
        nb_risques_surcharge INTEGER NOT NULL CHECK (nb_risques_surcharge >= 0),
        nb_risques_usure INTEGER NOT NULL CHECK (nb_risques_usure >= 0),
        temperature_air_moyenne_k REAL NOT NULL,
        temperature_process_moyenne_k REAL NOT NULL,
        ecart_temperature_moyen_k REAL NOT NULL,
        puissance_moyenne_w REAL NOT NULL,
        puissance_min_w REAL NOT NULL,
        puissance_max_w REAL NOT NULL,
        couple_moyen_nm REAL NOT NULL,
        usure_moyenne_min REAL NOT NULL,
        date_actualisation TEXT NOT NULL
    );
    """

    sql_qualite = """
    CREATE TABLE IF NOT EXISTS gold_qualite (
        run_id TEXT PRIMARY KEY,
        date_execution TEXT NOT NULL,
        version_contrat TEXT NOT NULL,
        nb_fichiers_analyses INTEGER NOT NULL CHECK (nb_fichiers_analyses >= 0),
        nb_fichiers_valides INTEGER NOT NULL CHECK (nb_fichiers_valides >= 0),
        nb_fichiers_invalides INTEGER NOT NULL CHECK (nb_fichiers_invalides >= 0),
        taux_conformite_fichiers_pct REAL NOT NULL,
        nb_releves_acceptes INTEGER NOT NULL CHECK (nb_releves_acceptes >= 0),
        nb_udi_uniques INTEGER NOT NULL CHECK (nb_udi_uniques >= 0),
        nb_doublons INTEGER NOT NULL CHECK (nb_doublons >= 0),
        nb_fichiers_quarantaine INTEGER NOT NULL CHECK (nb_fichiers_quarantaine >= 0),
        nb_erreurs_schema_drift INTEGER NOT NULL CHECK (nb_erreurs_schema_drift >= 0),
        nb_erreurs_syntaxe_json INTEGER NOT NULL CHECK (nb_erreurs_syntaxe_json >= 0),
        nb_erreurs_type INTEGER NOT NULL CHECK (nb_erreurs_type >= 0),
        nb_erreurs_valeurs_manquantes INTEGER NOT NULL CHECK (nb_erreurs_valeurs_manquantes >= 0),
        nb_erreurs_fichier_vide INTEGER NOT NULL CHECK (nb_erreurs_fichier_vide >= 0),
        nb_releves_inseres INTEGER NOT NULL CHECK (nb_releves_inseres >= 0),
        nb_releves_mis_a_jour INTEGER NOT NULL CHECK (nb_releves_mis_a_jour >= 0),
        nb_releves_arrives_en_retard INTEGER NOT NULL CHECK (nb_releves_arrives_en_retard >= 0)
    );
    """

    with connexion:
        connexion.execute(sql_sante_type)
        connexion.execute(sql_alertes)
        connexion.execute(sql_idx_alertes)
        connexion.execute(sql_stats_jour)
        connexion.execute(sql_qualite)


def initialiser_base(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> Path:
    """Initialise la base SQLite et applique les migrations non destructives."""
    chemin_bd = Path(chemin_bd)
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_tables(connexion)
        creer_table_silver_machines(connexion)
        migrer_schema_silver_anomalies(connexion)
        migrer_schema_bloc6(connexion)
        creer_tables_etat_incremental(connexion)
        creer_tables_gold(connexion)
    finally:
        fermer_connexion(connexion)
    return chemin_bd


def executer_sql(
    connexion: sqlite3.Connection,
    requete: str,
    parametres: tuple | list = (),
    fetch: bool = False,
) -> list[sqlite3.Row] | None:
    """Exécute une requête SQL paramétrée et retourne les lignes si demandé."""
    curseur = connexion.execute(requete, parametres)
    if fetch:
        return curseur.fetchall()
    return None


def verifier_contenu_tables(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> dict:
    """Interroge SQLite pour produire les statistiques réelles des tables Bronze et Silver."""
    chemin_bd = Path(chemin_bd)
    if not chemin_bd.is_file():
        raise FileNotFoundError(f"Base SQLite introuvable : {chemin_bd}")

    connexion = ouvrir_connexion(chemin_bd)
    try:
        nb_bronze = connexion.execute("SELECT COUNT(*) FROM bronze_lectures").fetchone()[0]
        nb_silver = connexion.execute("SELECT COUNT(*) FROM silver_lectures").fetchone()[0]
        nb_udi_uniques = connexion.execute(
            "SELECT COUNT(DISTINCT udi) FROM silver_lectures"
        ).fetchone()[0]
        nb_machines = connexion.execute(
            "SELECT COUNT(DISTINCT machine_id) FROM silver_lectures"
        ).fetchone()[0]
        nb_pannes = connexion.execute(
            "SELECT COALESCE(SUM(CASE WHEN panne_machine = 1 THEN 1 ELSE 0 END), 0) "
            "FROM silver_lectures"
        ).fetchone()[0]

        repartition_machines = {
            ligne["machine_id"]: ligne["nb"]
            for ligne in connexion.execute(
                "SELECT machine_id, COUNT(*) AS nb "
                "FROM silver_lectures GROUP BY machine_id ORDER BY machine_id"
            ).fetchall()
        }
        repartition_sources = {
            ligne["source_donnee"]: ligne["nb"]
            for ligne in connexion.execute(
                "SELECT source_donnee, COUNT(*) AS nb "
                "FROM silver_lectures GROUP BY source_donnee ORDER BY source_donnee"
            ).fetchall()
        }
        fichiers_charges = [
            ligne["fichier_source"]
            for ligne in connexion.execute(
                "SELECT DISTINCT fichier_source FROM silver_lectures ORDER BY fichier_source"
            ).fetchall()
        ]
    finally:
        fermer_connexion(connexion)

    return {
        "nb_bronze_lectures": int(nb_bronze),
        "nb_silver_lectures": int(nb_silver),
        "nb_udi_uniques": int(nb_udi_uniques),
        "nb_machines_distinctes": int(nb_machines),
        "nb_pannes_machine": int(nb_pannes),
        "repartition_machines": repartition_machines,
        "repartition_sources": repartition_sources,
        "fichiers_charges": fichiers_charges,
    }
