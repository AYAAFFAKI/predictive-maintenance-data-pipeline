"""
Phase 5 - Bloc 8 : Socle commun ETL / ELT et gestion de l'instantané persistant.

Ce module gère uniquement la base de démonstration `data/db/demo_etl_elt.db` et
l'interface de découplage fondée sur `data/staging/manifeste_valides.json`.
Il ne modifie jamais `data/db/projet.db` ni les données Bronze/Silver/Gold.
"""

import json
import os
import re
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.ingestion_batch import calculer_sha256
    from scripts.transformation_silver import charger_et_verifier_manifeste
    from scripts.validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )
except ModuleNotFoundError:
    from ingestion_batch import calculer_sha256
    from transformation_silver import charger_et_verifier_manifeste
    from validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )


# ==============================================================================
# 1. Configuration par défaut (isolée de projet.db)
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_MANIFESTE_VALIDE_DEFAUT = (
    RACINE_PROJET / "data" / "staging" / "manifeste_valides.json"
)
CHEMIN_DEMO_BD_DEFAUT = RACINE_PROJET / "data" / "db" / "demo_etl_elt.db"
DOSSIER_STAGING_DEMO_DEFAUT = RACINE_PROJET / "data" / "staging" / "demo_etl_elt"

COLONNES_LECTURES_METIER = (
    "udi",
    "product_id",
    "type_produit",
    "temperature_air_k",
    "temperature_process_k",
    "vitesse_rotation_rpm",
    "couple_nm",
    "usure_outil_min",
    "panne_machine",
    "twf",
    "hdf",
    "pwf",
    "osf",
    "rnf",
    "machine_id",
    "date_mesure",
)

COLONNES_LECTURES_PROVENANCE = (
    "source_donnee",
    "fichier_source",
    "sha256_source",
    "date_chargement",
    "version_contrat",
    "date_mise_a_jour",
    "empreinte_contenu",
)

COLONNES_LECTURES_RISQUES = (
    "ecart_temperature_k",
    "puissance_w",
    "charge_usure",
    "risque_thermique",
    "risque_puissance",
    "risque_surcharge",
    "risque_usure",
    "nombre_risques",
    "risque_global",
    "statut_sante",
    "motifs_risque",
    "version_regles",
)

COLONNES_CIBLE_DEMO = (
    COLONNES_LECTURES_METIER + COLONNES_LECTURES_PROVENANCE + COLONNES_LECTURES_RISQUES
)

COLONNES_BRUT_ELT = (
    "udi_brut",
    "product_id_brut",
    "type_produit_brut",
    "temperature_air_k_brut",
    "temperature_process_k_brut",
    "vitesse_rotation_rpm_brut",
    "couple_nm_brut",
    "usure_outil_min_brut",
    "panne_machine_brut",
    "twf_brut",
    "hdf_brut",
    "pwf_brut",
    "osf_brut",
    "rnf_brut",
    "machine_id_brut",
    "date_mesure_brut",
    "source_donnee",
    "fichier_source",
    "sha256_source",
    "version_contrat",
    "ligne_num",
    "date_chargement",
)


# ==============================================================================
# 2. Connexion et schéma de démonstration demo_etl_elt.db
# ==============================================================================
def ouvrir_connexion_demo(
    chemin_demo_bd: Path | str = CHEMIN_DEMO_BD_DEFAUT,
) -> sqlite3.Connection:
    """Ouvre une connexion SQLite dédiée exclusivement à `demo_etl_elt.db`."""
    chemin_demo_bd = Path(chemin_demo_bd)
    chemin_demo_bd.parent.mkdir(parents=True, exist_ok=True)
    connexion = sqlite3.connect(str(chemin_demo_bd), timeout=30.0)
    connexion.row_factory = sqlite3.Row
    return connexion


def _sql_table_cible_lectures(nom_table: str) -> str:
    """Construit le DDL comparable des tables finales `etl_lectures` / `elt_lectures`."""
    return f"""
    CREATE TABLE IF NOT EXISTS {nom_table} (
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
        version_contrat TEXT NOT NULL,
        date_mise_a_jour TEXT,
        empreinte_contenu TEXT NOT NULL,
        ecart_temperature_k REAL NOT NULL,
        puissance_w REAL NOT NULL,
        charge_usure REAL NOT NULL,
        risque_thermique INTEGER NOT NULL CHECK (risque_thermique IN (0, 1)),
        risque_puissance INTEGER NOT NULL CHECK (risque_puissance IN (0, 1)),
        risque_surcharge INTEGER NOT NULL CHECK (risque_surcharge IN (0, 1)),
        risque_usure INTEGER NOT NULL CHECK (risque_usure IN (0, 1)),
        nombre_risques INTEGER NOT NULL CHECK (nombre_risques >= 0),
        risque_global INTEGER NOT NULL CHECK (risque_global IN (0, 1)),
        statut_sante TEXT NOT NULL CHECK (statut_sante IN ('NORMAL', 'A_SURVEILLER')),
        motifs_risque TEXT NOT NULL,
        version_regles TEXT NOT NULL
    );
    """


def initialiser_tables_demo(
    chemin_demo_bd: Path | str = CHEMIN_DEMO_BD_DEFAUT,
) -> Path:
    """Crée les trois tables de démonstration (`etl_lectures`, `elt_brut`, `elt_lectures`)."""
    chemin_demo_bd = Path(chemin_demo_bd)
    connexion = ouvrir_connexion_demo(chemin_demo_bd)
    try:
        sql_elt_brut = """
        CREATE TABLE IF NOT EXISTS elt_brut (
            id_brut INTEGER PRIMARY KEY AUTOINCREMENT,
            udi_brut TEXT NOT NULL,
            product_id_brut TEXT NOT NULL,
            type_produit_brut TEXT NOT NULL,
            temperature_air_k_brut TEXT NOT NULL,
            temperature_process_k_brut TEXT NOT NULL,
            vitesse_rotation_rpm_brut TEXT NOT NULL,
            couple_nm_brut TEXT NOT NULL,
            usure_outil_min_brut TEXT NOT NULL,
            panne_machine_brut TEXT NOT NULL,
            twf_brut TEXT NOT NULL,
            hdf_brut TEXT NOT NULL,
            pwf_brut TEXT NOT NULL,
            osf_brut TEXT NOT NULL,
            rnf_brut TEXT NOT NULL,
            machine_id_brut TEXT NOT NULL,
            date_mesure_brut TEXT NOT NULL,
            source_donnee TEXT NOT NULL,
            fichier_source TEXT NOT NULL,
            sha256_source TEXT NOT NULL,
            version_contrat TEXT NOT NULL,
            ligne_num INTEGER NOT NULL,
            date_chargement TEXT NOT NULL,
            UNIQUE (sha256_source, ligne_num)
        );
        """
        with connexion:
            connexion.execute(_sql_table_cible_lectures("etl_lectures"))
            connexion.execute(sql_elt_brut)
            connexion.execute(_sql_table_cible_lectures("elt_lectures"))
    finally:
        connexion.close()
    return chemin_demo_bd


# ==============================================================================
# 3. Utilitaires atomiques et gestion de l'instantané immuable d'entrée
# ==============================================================================
def ecriture_atomique_json(chemin_cible: Path, donnees: dict) -> Path:
    """Écrit un dictionnaire JSON atomiquement via fichier temporaire + os.replace."""
    chemin_cible = Path(chemin_cible)
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=".json",
        dir=str(chemin_cible.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f_tmp:
            f_tmp.write(json.dumps(donnees, indent=2, ensure_ascii=False))
        os.replace(chemin_temp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise
    return chemin_cible


def nettoyer_nom_run(run_id: str | None) -> str:
    """Normalise un identifiant de run Airflow pour nommer un sous-dossier sûr."""
    brut = run_id or f"manuel_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", brut)


def preparer_entree_commune(
    chemin_manifeste: Path | str = CHEMIN_MANIFESTE_VALIDE_DEFAUT,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    dossier_staging_demo: Path | str = DOSSIER_STAGING_DEMO_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
    run_id: str | None = None,
) -> dict:
    """
    Contrôle strictement `manifeste_valides.json` (version du contrat, chemins
    Bronze autorisés, existence des fichiers, SHA-256, statuts et effectifs),
    puis crée un instantané immuable figé pour l'exécution courante.
    """
    chemin_manifeste = Path(chemin_manifeste)
    dossier_racine = Path(dossier_racine)
    dossier_staging_demo = Path(dossier_staging_demo)
    contrat = charger_contrat_donnees(Path(chemin_contrat))
    colonnes_attendues = [c["nom"] for c in contrat["colonnes"]]

    manifeste = charger_et_verifier_manifeste(
        chemin_manifeste=chemin_manifeste,
        chemin_contrat=chemin_contrat,
        dossier_racine=dossier_racine,
    )

    total_releves = 0
    for entree in manifeste["fichiers"]:
        chemin_brz = dossier_racine / entree["chemin_bronze"]
        cols, lignes, err = _lire_fichier_brut(
            chemin_brz,
            format_source=entree["source"],
            colonnes_attendues=colonnes_attendues,
        )
        if err is not None or cols != colonnes_attendues:
            raise ValueError(
                f"Incohérence de structure sur '{entree['nom_fichier']}' : {err or cols}"
            )
        if len(lignes) != int(entree["nb_releves"]):
            raise ValueError(
                f"Nombre de relevés incohérent pour '{entree['nom_fichier']}' : "
                f"{len(lignes)} != {entree['nb_releves']}"
            )
        total_releves += len(lignes)

    if "total_releves" in manifeste and int(manifeste["total_releves"]) != total_releves:
        raise ValueError(
            f"Total des relevés incohérent dans le manifeste : "
            f"{manifeste['total_releves']} != {total_releves}"
        )

    dossier_run = dossier_staging_demo / nettoyer_nom_run(run_id)
    dossier_run.mkdir(parents=True, exist_ok=True)
    chemin_instantane = dossier_run / "instantane_manifeste.json"

    instantane = {
        "run_id": run_id or dossier_run.name,
        "date_creation_instantane": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "manifeste_source": "data/staging/manifeste_valides.json",
        "version_contrat": manifeste["version_contrat"],
        "nb_fichiers_valides": len(manifeste["fichiers"]),
        "total_releves": total_releves,
        "fichiers": manifeste["fichiers"],
    }

    # Si un instantané du même run existait déjà en lecture seule, on réécrit via remplacement atomique
    if chemin_instantane.exists():
        try:
            os.chmod(chemin_instantane, 0o644)
        except OSError:
            pass
    ecriture_atomique_json(chemin_instantane, instantane)
    try:
        os.chmod(chemin_instantane, 0o444)
    except OSError:
        pass

    sha_instantane = calculer_sha256(chemin_instantane)
    try:
        rel_instantane = chemin_instantane.resolve().relative_to(
            dossier_racine.resolve()
        ).as_posix()
    except ValueError:
        rel_instantane = str(chemin_instantane)
    try:
        rel_dossier_run = dossier_run.resolve().relative_to(
            dossier_racine.resolve()
        ).as_posix()
    except ValueError:
        rel_dossier_run = str(dossier_run)

    return {
        "run_id": instantane["run_id"],
        "chemin_instantane": rel_instantane,
        "sha256_instantane": sha_instantane,
        "dossier_run": rel_dossier_run,
        "version_contrat": instantane["version_contrat"],
        "nb_fichiers": len(instantane["fichiers"]),
        "total_releves": total_releves,
    }


def lire_et_verifier_instantane(
    chemin_instantane: Path | str,
    sha256_attendu: str | None = None,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Relit et contrôle l'intégrité complète de l'instantané immuable (SHA-256 du
    fichier snapshot, version du contrat, chemins et SHA-256 des 6 archives Bronze).
    """
    chemin_instantane = Path(chemin_instantane)
    dossier_racine = Path(dossier_racine)
    if not chemin_instantane.is_file():
        raise FileNotFoundError(f"Instantané introuvable : {chemin_instantane}")

    if sha256_attendu and calculer_sha256(chemin_instantane) != sha256_attendu:
        raise ValueError(
            f"Empreinte SHA-256 modifiée sur l'instantané : {chemin_instantane}"
        )

    instantane = charger_et_verifier_manifeste(
        chemin_manifeste=chemin_instantane,
        chemin_contrat=chemin_contrat,
        dossier_racine=dossier_racine,
    )
    return instantane
