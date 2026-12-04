"""
Phase 4 - Étapes 2, 3, 4 et 5 : Lecture du manifeste, nettoyage, transformations
Silver, chargement transactionnel SQLite et génération de releves_silver.csv.

Ce module :
1. Lit exclusivement les fichiers Bronze validés référencés dans
   data/staging/manifeste_valides.json (vérification contrat, statut, SHA-256).
2. Normalise les 16 noms de colonnes, nettoie les espaces et convertit les types
   sans modifier les valeurs industrielles ni supprimer d'observations valides.
3. Charge les relevés dans `bronze_lectures` et `silver_lectures` en SQLite dans
   une transaction unique (avec gestion provisoire des relances sans écrasement
   silencieux : conservation si identique, erreur explicite si conflit d'UDI).
4. Exporte atomiquement `data/silver/releves_silver.csv` et `data/output/bilan_silver.json`.
"""

import csv
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.base_donnees import (
        CHEMIN_BD_DEFAUT,
        fermer_connexion,
        initialiser_base,
        ouvrir_connexion,
        verifier_contenu_tables,
    )
    from scripts.ingestion_batch import calculer_sha256
    from scripts.validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _convertir_et_verifier_valeur,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )
except ModuleNotFoundError:
    from base_donnees import (
        CHEMIN_BD_DEFAUT,
        fermer_connexion,
        initialiser_base,
        ouvrir_connexion,
        verifier_contenu_tables,
    )
    from ingestion_batch import calculer_sha256
    from validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _convertir_et_verifier_valeur,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )


# ==============================================================================
# 1. Configuration et correspondance centralisée des 16 colonnes
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_MANIFESTE_DEFAUT = RACINE_PROJET / "data" / "staging" / "manifeste_valides.json"
CHEMIN_SILVER_CSV_DEFAUT = RACINE_PROJET / "data" / "silver" / "releves_silver.csv"
CHEMIN_BILAN_SILVER_DEFAUT = RACINE_PROJET / "data" / "output" / "bilan_silver.json"

CORRESPONDANCE_COLONNES_SILVER = {
    "UDI": "udi",
    "Product ID": "product_id",
    "Type": "type_produit",
    "Air temperature [K]": "temperature_air_k",
    "Process temperature [K]": "temperature_process_k",
    "Rotational speed [rpm]": "vitesse_rotation_rpm",
    "Torque [Nm]": "couple_nm",
    "Tool wear [min]": "usure_outil_min",
    "Machine failure": "panne_machine",
    "TWF": "twf",
    "HDF": "hdf",
    "PWF": "pwf",
    "OSF": "osf",
    "RNF": "rnf",
    "machine_id": "machine_id",
    "date_mesure": "date_mesure",
}

COLONNES_BRONZE_SQL = (
    "udi",
    "product_id",
    "type_produit",
    "air_temperature_k",
    "process_temperature_k",
    "rotational_speed_rpm",
    "torque_nm",
    "tool_wear_min",
    "machine_failure",
    "twf",
    "hdf",
    "pwf",
    "osf",
    "rnf",
    "machine_id",
    "date_mesure",
)

COLONNES_SILVER_SQL = tuple(CORRESPONDANCE_COLONNES_SILVER.values())

COLONNES_TECHNIQUES = (
    "source_donnee",
    "fichier_source",
    "sha256_source",
    "date_chargement",
    "version_contrat",
)

PREFIXES_BRONZE_AUTORISES = ("data/bronze/batch/", "data/bronze/api/")


# ==============================================================================
# 2. Lecture et contrôle strict du manifeste des fichiers conformes
# ==============================================================================
def charger_et_verifier_manifeste(
    chemin_manifeste: Path | str = CHEMIN_MANIFESTE_DEFAUT,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Charge le manifeste des fichiers valides et vérifie la version du contrat,
    le statut de validation, l'autorisation des chemins Bronze et les SHA-256.
    """
    chemin_manifeste = Path(chemin_manifeste)
    dossier_racine = Path(dossier_racine)
    if not chemin_manifeste.is_file():
        raise FileNotFoundError(f"Manifeste Silver introuvable : {chemin_manifeste}")

    contrat = charger_contrat_donnees(Path(chemin_contrat))
    version_attendue = contrat["version"]

    with open(chemin_manifeste, "r", encoding="utf-8") as fichier:
        manifeste = json.load(fichier)

    if manifeste.get("version_contrat") != version_attendue:
        raise ValueError(
            f"Version du contrat incohérente dans le manifeste : "
            f"{manifeste.get('version_contrat')} != {version_attendue}"
        )

    fichiers = manifeste.get("fichiers", [])
    if not fichiers:
        raise ValueError("Le manifeste ne contient aucun fichier valide à charger.")

    for entree in fichiers:
        if entree.get("statut_validation") != "valide":
            raise ValueError(
                f"Entrée non valide dans le manifeste : {entree.get('nom_fichier')}"
            )
        if entree.get("version_contrat") != version_attendue:
            raise ValueError(
                f"Version contrat incohérente pour {entree.get('nom_fichier')}"
            )

        chemin_rel = entree["chemin_bronze"]
        if not any(chemin_rel.startswith(prefixe) for prefixe in PREFIXES_BRONZE_AUTORISES):
            raise ValueError(
                f"Chemin Bronze non autorisé dans le manifeste : {chemin_rel}"
            )

        chemin_abs = dossier_racine / chemin_rel
        if not chemin_abs.is_file():
            raise FileNotFoundError(f"Fichier Bronze référencé absent : {chemin_abs}")

        sha_reel = calculer_sha256(chemin_abs)
        if sha_reel != entree["sha256"]:
            raise ValueError(
                f"Empreinte SHA-256 modifiée pour '{entree['nom_fichier']}' : "
                f"attendu {entree['sha256']}, calculé {sha_reel}"
            )

    return manifeste


# ==============================================================================
# 3. Nettoyage et transformation des relevés
# ==============================================================================
def transformer_ligne_bronze_et_silver(
    ligne_brute: dict,
    regles_colonnes: list[dict],
    est_json: bool,
    meta_provenance: dict,
) -> tuple[tuple, tuple]:
    """
    Nettoie, type et normalise un relevé pour `bronze_lectures` et `silver_lectures`.
    Retourne `(tuple_bronze, tuple_silver)` prêts pour `executemany`.
    """
    valeurs_ordonnees = []
    for regle in regles_colonnes:
        nom_col = regle["nom"]
        val_brute = ligne_brute.get(nom_col)
        val_typee, cat_err, motif_err = _convertir_et_verifier_valeur(
            val_brute, regle, est_json=est_json
        )
        if cat_err is not None:
            raise ValueError(
                f"Anomalie inattendue après validation ({meta_provenance['fichier_source']}, "
                f"colonne '{nom_col}') : {motif_err}"
            )
        # Normalisation explicite des espaces sur les chaînes textuelles
        if isinstance(val_typee, str):
            val_typee = " ".join(val_typee.split())
        valeurs_ordonnees.append(val_typee)

    # Normalisation explicite de date_mesure au format YYYY-MM-DD HH:MM:SS
    dt_mesure = datetime.strptime(valeurs_ordonnees[15], "%Y-%m-%d %H:%M:%S")
    valeurs_ordonnees[15] = dt_mesure.strftime("%Y-%m-%d %H:%M:%S")

    provenance = (
        meta_provenance["source_donnee"],
        meta_provenance["fichier_source"],
        meta_provenance["sha256_source"],
        meta_provenance["date_chargement"],
        meta_provenance["version_contrat"],
    )

    tuple_metier = tuple(valeurs_ordonnees)
    return tuple_metier + provenance, tuple_metier + provenance


def preparer_lots_depuis_manifeste(
    chemin_manifeste: Path | str = CHEMIN_MANIFESTE_DEFAUT,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Lit exclusivement les fichiers du manifeste, les nettoie et prépare les lots
    pour Bronze relationnel et Silver en vérifiant l'unicité des UDI.
    """
    dossier_racine = Path(dossier_racine)
    contrat = charger_contrat_donnees(Path(chemin_contrat))
    regles_colonnes = contrat["colonnes"]
    colonnes_attendues = [c["nom"] for c in regles_colonnes]

    manifeste = charger_et_verifier_manifeste(
        chemin_manifeste=chemin_manifeste,
        chemin_contrat=chemin_contrat,
        dossier_racine=dossier_racine,
    )

    date_chargement = datetime.now(timezone.utc).isoformat(timespec="seconds")
    lignes_bronze = []
    lignes_silver = []
    udis_vus = set()
    nb_doublons = 0

    for entree in manifeste["fichiers"]:
        chemin_abs = dossier_racine / entree["chemin_bronze"]
        source_donnee = entree["source"]
        est_json = source_donnee.upper() in ("JSON", "API")

        colonnes_obs, lignes_brutes, err_lecture = _lire_fichier_brut(
            chemin_abs, format_source=source_donnee, colonnes_attendues=colonnes_attendues
        )
        if err_lecture is not None:
            raise ValueError(
                f"Erreur de lecture inattendue sur '{entree['nom_fichier']}' : {err_lecture}"
            )
        if colonnes_obs != colonnes_attendues:
            raise ValueError(
                f"Schéma inattendu sur '{entree['nom_fichier']}' : {colonnes_obs}"
            )
        if len(lignes_brutes) != entree["nb_releves"]:
            raise ValueError(
                f"Nombre de relevés incohérent pour '{entree['nom_fichier']}' : "
                f"{len(lignes_brutes)} != {entree['nb_releves']}"
            )

        meta_prov = {
            "source_donnee": source_donnee,
            "fichier_source": entree["nom_fichier"],
            "sha256_source": entree["sha256"],
            "date_chargement": date_chargement,
            "version_contrat": manifeste["version_contrat"],
        }

        for ligne_brute in lignes_brutes:
            row_bronze, row_silver = transformer_ligne_bronze_et_silver(
                ligne_brute=ligne_brute,
                regles_colonnes=regles_colonnes,
                est_json=est_json,
                meta_provenance=meta_prov,
            )
            udi = row_silver[0]
            if udi in udis_vus:
                nb_doublons += 1
                raise ValueError(f"Doublon UDI détecté lors de la transformation : UDI={udi}")
            udis_vus.add(udi)
            lignes_bronze.append(row_bronze)
            lignes_silver.append(row_silver)

    return {
        "version_contrat": manifeste["version_contrat"],
        "nb_fichiers_traites": len(manifeste["fichiers"]),
        "nb_releves_lus": len(lignes_bronze),
        "nb_releves_transformes": len(lignes_silver),
        "nb_doublons": nb_doublons,
        "lignes_bronze": lignes_bronze,
        "lignes_silver": lignes_silver,
    }


# ==============================================================================
# 4. Chargement transactionnel SQLite (avec gestion provisoire des relances)
# ==============================================================================
def _charger_table_avec_controle_conflit(
    connexion,
    nom_table: str,
    colonnes_completes: tuple[str, ...],
    lignes: list[tuple],
) -> tuple[int, int]:
    """
    Insère les nouveaux UDI dans `nom_table`.
    - Si un UDI existe avec exactement les mêmes 16 valeurs métier : conservé sans
      duplication ni modification de sa date de chargement.
    - Si un UDI existe avec des valeurs métier différentes : lève ValueError pour
      annuler toute la transaction.
    """
    existants = {}
    requete_lecture = f"SELECT {', '.join(colonnes_completes[:16])} FROM {nom_table}"
    for row in connexion.execute(requete_lecture):
        existants[row[0]] = tuple(row)

    a_inserer = []
    deja_presents = 0

    for ligne in lignes:
        udi = ligne[0]
        donnees_metier = ligne[:16]
        if udi in existants:
            if existants[udi] != donnees_metier:
                raise ValueError(
                    f"Conflit détecté dans '{nom_table}' pour UDI={udi} : "
                    f"les nouvelles données diffèrent de l'enregistrement existant."
                )
            deja_presents += 1
        else:
            a_inserer.append(ligne)

    if a_inserer:
        placeholders = ", ".join(["?"] * len(colonnes_completes))
        sql_insert = (
            f"INSERT INTO {nom_table} ({', '.join(colonnes_completes)}) "
            f"VALUES ({placeholders})"
        )
        connexion.executemany(sql_insert, a_inserer)

    return len(a_inserer), deja_presents


def charger_bronze_et_silver_sqlite(
    lots: dict,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
) -> dict:
    """
    Charge `bronze_lectures` et `silver_lectures` dans une seule transaction SQLite.
    En cas d'erreur, toute la transaction est annulée (ROLLBACK).
    """
    chemin_bd = initialiser_base(chemin_bd)
    connexion = ouvrir_connexion(chemin_bd)

    cols_bronze = COLONNES_BRONZE_SQL + COLONNES_TECHNIQUES
    cols_silver = COLONNES_SILVER_SQL + COLONNES_TECHNIQUES

    try:
        with connexion:
            ins_bronze, pres_bronze = _charger_table_avec_controle_conflit(
                connexion, "bronze_lectures", cols_bronze, lots["lignes_bronze"]
            )
            ins_silver, pres_silver = _charger_table_avec_controle_conflit(
                connexion, "silver_lectures", cols_silver, lots["lignes_silver"]
            )
    finally:
        fermer_connexion(connexion)

    return {
        "insertions_bronze": ins_bronze,
        "deja_presents_bronze": pres_bronze,
        "insertions_silver": ins_silver,
        "deja_presents_silver": pres_silver,
    }


# ==============================================================================
# 5. Export atomique de data/silver/releves_silver.csv et bilan Silver
# ==============================================================================
def _ecriture_atomique_texte(chemin_cible: Path, contenu: str) -> None:
    """Écrit un fichier texte via un fichier temporaire avant remplacement atomique."""
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=chemin_cible.suffix,
        dir=str(chemin_cible.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fichier_temp:
            fichier_temp.write(contenu)
        os.replace(chemin_temp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise


def exporter_releves_silver_csv(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_csv_silver: Path | str = CHEMIN_SILVER_CSV_DEFAUT,
) -> dict:
    """
    Exporte de manière reproductible et atomique `silver_lectures` vers
    `data/silver/releves_silver.csv` (trié par `udi`).
    """
    chemin_csv_silver = Path(chemin_csv_silver)
    chemin_csv_silver.parent.mkdir(parents=True, exist_ok=True)

    connexion = ouvrir_connexion(chemin_bd)
    try:
        curseur = connexion.execute(
            f"SELECT {', '.join(COLONNES_SILVER_SQL)} FROM silver_lectures ORDER BY udi ASC"
        )
        lignes = curseur.fetchall()
    finally:
        fermer_connexion(connexion)

    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_csv_silver.stem}_",
        suffix=".csv",
        dir=str(chemin_csv_silver.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fichier_temp:
            ecrivain = csv.writer(fichier_temp, delimiter=",")
            ecrivain.writerow(list(COLONNES_SILVER_SQL))
            for ligne in lignes:
                ecrivain.writerow(list(ligne))
        os.replace(chemin_temp, chemin_csv_silver)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise

    return {
        "chemin_fichier_silver": str(chemin_csv_silver),
        "nb_releves_csv": len(lignes),
        "sha256_csv": calculer_sha256(chemin_csv_silver),
    }


def executer_pipeline_silver(
    chemin_manifeste: Path | str = CHEMIN_MANIFESTE_DEFAUT,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_csv_silver: Path | str = CHEMIN_SILVER_CSV_DEFAUT,
    chemin_bilan_silver: Path | str = CHEMIN_BILAN_SILVER_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """Orchestre le chargement complet Manifeste -> Bronze/Silver SQLite -> CSV Silver -> Bilan."""
    dossier_racine = Path(dossier_racine)
    lots = preparer_lots_depuis_manifeste(
        chemin_manifeste=chemin_manifeste,
        chemin_contrat=chemin_contrat,
        dossier_racine=dossier_racine,
    )
    res_sql = charger_bronze_et_silver_sqlite(lots, chemin_bd=chemin_bd)
    res_csv = exporter_releves_silver_csv(chemin_bd=chemin_bd, chemin_csv_silver=chemin_csv_silver)
    stats_bd = verifier_contenu_tables(chemin_bd=chemin_bd)

    assert stats_bd["nb_bronze_lectures"] == stats_bd["nb_silver_lectures"] == res_csv["nb_releves_csv"], (
        "Incohérence entre bronze_lectures, silver_lectures et releves_silver.csv"
    )

    try:
        rel_bd = Path(chemin_bd).resolve().relative_to(dossier_racine.resolve()).as_posix()
    except ValueError:
        rel_bd = str(chemin_bd)
    try:
        rel_csv = Path(chemin_csv_silver).resolve().relative_to(dossier_racine.resolve()).as_posix()
    except ValueError:
        rel_csv = str(chemin_csv_silver)

    bilan = {
        "nb_fichiers_traites": lots["nb_fichiers_traites"],
        "nb_releves_lus": lots["nb_releves_lus"],
        "nb_releves_charges_bronze_relationnel": stats_bd["nb_bronze_lectures"],
        "nb_releves_transformes": lots["nb_releves_transformes"],
        "nb_releves_charges_silver": stats_bd["nb_silver_lectures"],
        "nb_releves_csv_silver": res_csv["nb_releves_csv"],
        "insertions_lot_bronze": res_sql["insertions_bronze"],
        "insertions_lot_silver": res_sql["insertions_silver"],
        "deja_presents_silver": res_sql["deja_presents_silver"],
        "nb_doublons": lots["nb_doublons"],
        "nb_udi_uniques": stats_bd["nb_udi_uniques"],
        "nb_machines_distinctes": stats_bd["nb_machines_distinctes"],
        "nb_pannes_machine": stats_bd["nb_pannes_machine"],
        "nb_erreurs_techniques": 0,
        "version_contrat": lots["version_contrat"],
        "chemin_base_sqlite": rel_bd,
        "chemin_fichier_silver": rel_csv,
        "sha256_fichier_silver": res_csv["sha256_csv"],
        "repartition_sources": stats_bd["repartition_sources"],
    }

    _ecriture_atomique_texte(
        Path(chemin_bilan_silver),
        json.dumps(bilan, indent=2, ensure_ascii=False),
    )
    return bilan
