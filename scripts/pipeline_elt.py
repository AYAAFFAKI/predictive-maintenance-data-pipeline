"""
Phase 5 - Bloc 8 : Approche ELT (Extract -> Load brut -> Transform SQL dans SQLite).

Dans cette approche (totalement indépendante de `pipeline_etl.py`) :
  1. Extract   : lecture brute des 6 archives Bronze depuis le même instantané.
  2. Load brut : insertion brute non transformée dans `elt_brut` (sans calcul
                 des variables métier ni des risques en Python).
  3. Transform : transformation complète dans SQLite via CTE, CAST, TRIM,
                 expressions arithmétiques (avec `math.pi` passé en paramètre SQL)
                 et `CASE WHEN` alimentant `elt_lectures` par `INSERT ... SELECT`.
"""

import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.detection_anomalies import CHEMIN_REGLES_DEFAUT, charger_regles_metier
    from scripts.etl_elt_commun import (
        CHEMIN_DEMO_BD_DEFAUT,
        COLONNES_BRUT_ELT,
        COLONNES_CIBLE_DEMO,
        RACINE_PROJET,
        ecriture_atomique_json,
        initialiser_tables_demo,
        lire_et_verifier_instantane,
        ouvrir_connexion_demo,
    )
    from scripts.ingestion_batch import calculer_sha256
    from scripts.validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )
except ModuleNotFoundError:
    from detection_anomalies import CHEMIN_REGLES_DEFAUT, charger_regles_metier
    from etl_elt_commun import (
        CHEMIN_DEMO_BD_DEFAUT,
        COLONNES_BRUT_ELT,
        COLONNES_CIBLE_DEMO,
        RACINE_PROJET,
        ecriture_atomique_json,
        initialiser_tables_demo,
        lire_et_verifier_instantane,
        ouvrir_connexion_demo,
    )
    from ingestion_batch import calculer_sha256
    from validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )


def extraire_elt(
    info_entree: dict,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Étape ELT 1 (Extract) : lit les mêmes 6 archives Bronze conformes depuis
    l'instantané immuable sans effectuer ni typage ni calcul métier Python.
    """
    debut_chrono = time.perf_counter()
    dossier_racine = Path(dossier_racine)
    contrat = charger_contrat_donnees(Path(chemin_contrat))
    colonnes_attendues = [c["nom"] for c in contrat["colonnes"]]

    instantane = lire_et_verifier_instantane(
        chemin_instantane=dossier_racine / info_entree["chemin_instantane"],
        sha256_attendu=info_entree.get("sha256_instantane"),
        chemin_contrat=chemin_contrat,
        dossier_racine=dossier_racine,
    )

    fichiers_bruts = []
    total_extraits = 0
    sha256_sources = []

    for entree in instantane["fichiers"]:
        chemin_brz = dossier_racine / entree["chemin_bronze"]
        cols, lignes, err = _lire_fichier_brut(
            chemin_brz,
            format_source=entree["source"],
            colonnes_attendues=colonnes_attendues,
        )
        if err is not None or cols != colonnes_attendues:
            raise ValueError(f"Erreur d'extraction ELT sur '{entree['nom_fichier']}' : {err or cols}")

        # Conservation brute des 16 valeurs d'origine sous forme texte (CAST effectué ensuite en SQL)
        lignes_texte = [
            ["" if ligne.get(col) is None else str(ligne.get(col)) for col in colonnes_attendues]
            for ligne in lignes
        ]
        total_extraits += len(lignes_texte)
        sha256_sources.append(entree["sha256"])
        fichiers_bruts.append({
            "nom_fichier": entree["nom_fichier"],
            "source": entree["source"],
            "sha256": entree["sha256"],
            "version_contrat": entree["version_contrat"],
            "lignes": lignes_texte,
        })

    dossier_run = dossier_racine / info_entree["dossier_run"]
    chemin_extrait = ecriture_atomique_json(
        dossier_run / "elt_extrait.json",
        {
            "run_id": info_entree["run_id"],
            "version_contrat": instantane["version_contrat"],
            "nb_releves_extraits": total_extraits,
            "sha256_sources": sha256_sources,
            "fichiers": fichiers_bruts,
        },
    )
    duree = time.perf_counter() - debut_chrono

    try:
        rel_extrait = chemin_extrait.resolve().relative_to(dossier_racine.resolve()).as_posix()
    except ValueError:
        rel_extrait = str(chemin_extrait)

    return {
        "run_id": info_entree["run_id"],
        "dossier_run": info_entree["dossier_run"],
        "chemin_extrait": rel_extrait,
        "sha256_extrait": calculer_sha256(chemin_extrait),
        "version_contrat": instantane["version_contrat"],
        "sha256_sources": sha256_sources,
        "nb_releves_extraits": total_extraits,
        "duree_extraction_elt_s": round(duree, 6),
    }


def charger_brut_elt(
    info_extrait: dict,
    chemin_demo_bd: Path | str = CHEMIN_DEMO_BD_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Étape ELT 2 (Load brut) : charge les relevés bruts non transformés dans la
    table `elt_brut` de `demo_etl_elt.db` sans calcul de variables ni de risques.
    """
    debut_chrono = time.perf_counter()
    dossier_racine = Path(dossier_racine)
    chemin_extrait = dossier_racine / info_extrait["chemin_extrait"]
    if not chemin_extrait.is_file():
        raise FileNotFoundError(f"Extraction ELT introuvable : {chemin_extrait}")
    if info_extrait.get("sha256_extrait") and calculer_sha256(chemin_extrait) != info_extrait["sha256_extrait"]:
        raise ValueError("Empreinte SHA-256 modifiée sur elt_extrait.json.")

    extrait = json.loads(chemin_extrait.read_text(encoding="utf-8"))
    horodatage_load = datetime.now(timezone.utc).isoformat(timespec="seconds")

    initialiser_tables_demo(chemin_demo_bd)
    connexion = ouvrir_connexion_demo(chemin_demo_bd)
    try:
        cles_existantes = {
            (r["sha256_source"], int(r["ligne_num"]))
            for r in connexion.execute(
                "SELECT sha256_source, ligne_num FROM elt_brut"
            ).fetchall()
        }

        a_inserer = []
        deja_presents = 0
        for fichier in extrait["fichiers"]:
            sha_f = fichier["sha256"]
            for num_ligne, vals_brutes in enumerate(fichier["lignes"], start=1):
                if (sha_f, num_ligne) in cles_existantes:
                    deja_presents += 1
                    continue
                a_inserer.append(
                    tuple(vals_brutes)
                    + (
                        fichier["source"],
                        fichier["nom_fichier"],
                        sha_f,
                        fichier["version_contrat"],
                        num_ligne,
                        horodatage_load,
                    )
                )

        if a_inserer:
            placeholders = ", ".join(["?"] * len(COLONNES_BRUT_ELT))
            sql_insert = (
                f"INSERT INTO elt_brut ({', '.join(COLONNES_BRUT_ELT)}) "
                f"VALUES ({placeholders}) "
                f"ON CONFLICT(sha256_source, ligne_num) DO NOTHING;"
            )
            with connexion:
                connexion.executemany(sql_insert, a_inserer)

        nb_total_brut = int(connexion.execute("SELECT COUNT(*) FROM elt_brut").fetchone()[0])
    finally:
        connexion.close()

    duree = time.perf_counter() - debut_chrono
    return {
        "run_id": info_extrait["run_id"],
        "version_contrat": info_extrait["version_contrat"],
        "sha256_sources": info_extrait["sha256_sources"],
        "nb_releves_brut_lot": info_extrait["nb_releves_extraits"],
        "insertions_brut": len(a_inserer),
        "deja_presents_brut": deja_presents,
        "nb_total_elt_brut": nb_total_brut,
        "horodatage_load_brut_utc": horodatage_load,
        "duree_extraction_elt_s": info_extrait["duree_extraction_elt_s"],
        "duree_chargement_brut_elt_s": round(duree, 6),
    }


def transformer_elt_sql(
    info_brut: dict,
    chemin_demo_bd: Path | str = CHEMIN_DEMO_BD_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
) -> dict:
    """
    Étape ELT 3 (Transform SQL) : réalise l'ensemble du typage (CAST/TRIM), de la
    normalisation de date, des calculs arithmétiques (avec `math.pi` en paramètre
    SQL) et de l'évaluation des risques (CASE WHEN) directement dans SQLite.
    """
    debut_chrono = time.perf_counter()
    regles = charger_regles_metier(Path(chemin_regles))
    sha_sources = list(info_brut["sha256_sources"])
    if not sha_sources:
        raise ValueError("Aucune empreinte source fournie pour transformer_elt_sql.")

    horodatage_sql = datetime.now(timezone.utc).isoformat(timespec="seconds")
    placeholders_sha = ", ".join(["?"] * len(sha_sources))

    r_therm = regles["risque_thermique"]
    r_puiss = regles["risque_puissance"]
    seuils_surch = regles["risque_surcharge"]["seuils_par_type_produit"]
    seuil_usure = int(regles["risque_usure"]["seuil_preventif_min"])
    version_regles = str(regles["version"])

    cols_maj = [c for c in COLONNES_CIBLE_DEMO if c not in ("udi", "date_chargement")]
    clauses_update = ", ".join(f"{c} = excluded.{c}" for c in cols_maj)

    sql_elt_transform = f"""
    WITH base_normalisee AS (
        SELECT
            CAST(TRIM(udi_brut) AS INTEGER) AS udi,
            TRIM(product_id_brut) AS product_id,
            UPPER(TRIM(type_produit_brut)) AS type_produit,
            CAST(TRIM(temperature_air_k_brut) AS REAL) AS temperature_air_k,
            CAST(TRIM(temperature_process_k_brut) AS REAL) AS temperature_process_k,
            CAST(TRIM(vitesse_rotation_rpm_brut) AS INTEGER) AS vitesse_rotation_rpm,
            CAST(TRIM(couple_nm_brut) AS REAL) AS couple_nm,
            CAST(TRIM(usure_outil_min_brut) AS INTEGER) AS usure_outil_min,
            CAST(TRIM(panne_machine_brut) AS INTEGER) AS panne_machine,
            CAST(TRIM(twf_brut) AS INTEGER) AS twf,
            CAST(TRIM(hdf_brut) AS INTEGER) AS hdf,
            CAST(TRIM(pwf_brut) AS INTEGER) AS pwf,
            CAST(TRIM(osf_brut) AS INTEGER) AS osf,
            CAST(TRIM(rnf_brut) AS INTEGER) AS rnf,
            TRIM(machine_id_brut) AS machine_id,
            REPLACE(TRIM(date_mesure_brut), 'T', ' ') AS date_mesure,
            source_donnee,
            fichier_source,
            sha256_source,
            ? AS date_chargement,
            version_contrat
        FROM elt_brut
        WHERE sha256_source IN ({placeholders_sha})
    ),
    variables_metier AS (
        SELECT
            *,
            (temperature_process_k - temperature_air_k) AS ecart_temperature_k,
            (couple_nm * vitesse_rotation_rpm * 2.0 * ? / 60.0) AS puissance_w,
            (CAST(usure_outil_min AS REAL) * couple_nm) AS charge_usure
        FROM base_normalisee
    ),
    evaluation_risques AS (
        SELECT
            *,
            CASE
                WHEN ecart_temperature_k < ? AND vitesse_rotation_rpm < ? THEN 1
                ELSE 0
            END AS risque_thermique,
            CASE
                WHEN puissance_w < ? OR puissance_w > ? THEN 1
                ELSE 0
            END AS risque_puissance,
            CASE
                WHEN (type_produit = 'L' AND charge_usure > ?)
                  OR (type_produit = 'M' AND charge_usure > ?)
                  OR (type_produit = 'H' AND charge_usure > ?)
                THEN 1
                ELSE 0
            END AS risque_surcharge,
            CASE
                WHEN usure_outil_min >= ? THEN 1
                ELSE 0
            END AS risque_usure
        FROM variables_metier
    ),
    synthese_finale AS (
        SELECT
            udi,
            product_id,
            type_produit,
            temperature_air_k,
            temperature_process_k,
            vitesse_rotation_rpm,
            couple_nm,
            usure_outil_min,
            panne_machine,
            twf,
            hdf,
            pwf,
            osf,
            rnf,
            machine_id,
            date_mesure,
            source_donnee,
            fichier_source,
            sha256_source,
            date_chargement,
            version_contrat,
            NULL AS date_mise_a_jour,
            printf(
                '%d|%s|%s|%.17g|%.17g|%d|%.17g|%d|%d|%d|%d|%d|%d|%d|%s|%s|%s',
                udi, product_id, type_produit, temperature_air_k, temperature_process_k,
                vitesse_rotation_rpm, couple_nm, usure_outil_min, panne_machine,
                twf, hdf, pwf, osf, rnf, machine_id, date_mesure, ?
            ) AS empreinte_contenu,
            ecart_temperature_k,
            puissance_w,
            charge_usure,
            risque_thermique,
            risque_puissance,
            risque_surcharge,
            risque_usure,
            (risque_thermique + risque_puissance + risque_surcharge + risque_usure) AS nombre_risques,
            CASE
                WHEN (risque_thermique + risque_puissance + risque_surcharge + risque_usure) > 0 THEN 1
                ELSE 0
            END AS risque_global,
            CASE
                WHEN (risque_thermique + risque_puissance + risque_surcharge + risque_usure) > 0 THEN 'A_SURVEILLER'
                ELSE 'NORMAL'
            END AS statut_sante,
            CASE
                WHEN (risque_thermique + risque_puissance + risque_surcharge + risque_usure) = 0 THEN 'AUCUN'
                ELSE SUBSTR(
                    (CASE WHEN risque_thermique = 1 THEN '; risque_thermique' ELSE '' END)
                    || (CASE WHEN risque_puissance = 1 THEN '; risque_puissance' ELSE '' END)
                    || (CASE WHEN risque_surcharge = 1 THEN '; risque_surcharge' ELSE '' END)
                    || (CASE WHEN risque_usure = 1 THEN '; risque_usure' ELSE '' END),
                    3
                )
            END AS motifs_risque,
            ? AS version_regles
        FROM evaluation_risques
    )
    INSERT INTO elt_lectures ({', '.join(COLONNES_CIBLE_DEMO)})
    SELECT {', '.join(COLONNES_CIBLE_DEMO)}
    FROM synthese_finale
    WHERE 1 = 1
    ON CONFLICT(udi) DO UPDATE SET
        {clauses_update},
        date_mise_a_jour = ?
    WHERE excluded.empreinte_contenu IS NOT elt_lectures.empreinte_contenu;
    """

    parametres = (
        [horodatage_sql]
        + sha_sources
        + [
            math.pi,
            float(r_therm["ecart_temperature_max_exclusif_k"]),
            int(r_therm["vitesse_rotation_max_exclusif_rpm"]),
            float(r_puiss["puissance_min_exclusif_w"]),
            float(r_puiss["puissance_max_exclusif_w"]),
            float(seuils_surch["L"]),
            float(seuils_surch["M"]),
            float(seuils_surch["H"]),
            seuil_usure,
            version_regles,
            version_regles,
            horodatage_sql,
        ]
    )

    initialiser_tables_demo(chemin_demo_bd)
    connexion = ouvrir_connexion_demo(chemin_demo_bd)
    try:
        with connexion:
            connexion.execute(sql_elt_transform, parametres)
        nb_total_elt = int(connexion.execute("SELECT COUNT(*) FROM elt_lectures").fetchone()[0])
    finally:
        connexion.close()

    duree = time.perf_counter() - debut_chrono
    duree_totale = (
        info_brut["duree_extraction_elt_s"]
        + info_brut["duree_chargement_brut_elt_s"]
        + duree
    )

    return {
        "run_id": info_brut["run_id"],
        "table_cible": "elt_lectures",
        "nb_total_elt_lectures": nb_total_elt,
        "version_regles_metier": version_regles,
        "horodatage_transform_sql_utc": horodatage_sql,
        "duree_extraction_elt_s": info_brut["duree_extraction_elt_s"],
        "duree_chargement_brut_elt_s": info_brut["duree_chargement_brut_elt_s"],
        "duree_transformation_sql_elt_s": round(duree, 6),
        "duree_totale_elt_s": round(duree_totale, 6),
    }
