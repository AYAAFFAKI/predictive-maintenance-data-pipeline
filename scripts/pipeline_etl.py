"""
Phase 5 - Bloc 8 : Approche ETL (Extract -> Transform en Python -> Load SQLite).

Dans cette approche :
  1. Extract   : lecture des 6 archives Bronze conformes référencées par l'instantané.
  2. Transform : normalisation, typage, contrôle UDI et calcul Python des variables
                 métier et indicateurs de risque via `detection_anomalies.py` AVANT
                 tout chargement dans la table cible.
  3. Load      : chargement idempotent par UPSERT dans `etl_lectures` de `demo_etl_elt.db`.
"""

import json
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.chargement_incremental import calculer_empreinte_contenu_releve
    from scripts.detection_anomalies import (
        CHEMIN_REGLES_DEFAUT,
        charger_regles_metier,
        evaluer_risques_releve,
    )
    from scripts.etl_elt_commun import (
        CHEMIN_DEMO_BD_DEFAUT,
        COLONNES_CIBLE_DEMO,
        COLONNES_LECTURES_METIER,
        COLONNES_LECTURES_RISQUES,
        RACINE_PROJET,
        ecriture_atomique_json,
        initialiser_tables_demo,
        lire_et_verifier_instantane,
        ouvrir_connexion_demo,
    )
    from scripts.ingestion_batch import calculer_sha256
    from scripts.transformation_silver import transformer_ligne_bronze_et_silver
    from scripts.validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )
except ModuleNotFoundError:
    from chargement_incremental import calculer_empreinte_contenu_releve
    from detection_anomalies import (
        CHEMIN_REGLES_DEFAUT,
        charger_regles_metier,
        evaluer_risques_releve,
    )
    from etl_elt_commun import (
        CHEMIN_DEMO_BD_DEFAUT,
        COLONNES_CIBLE_DEMO,
        COLONNES_LECTURES_METIER,
        COLONNES_LECTURES_RISQUES,
        RACINE_PROJET,
        ecriture_atomique_json,
        initialiser_tables_demo,
        lire_et_verifier_instantane,
        ouvrir_connexion_demo,
    )
    from ingestion_batch import calculer_sha256
    from transformation_silver import transformer_ligne_bronze_et_silver
    from validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )


def extraire_etl(
    info_entree: dict,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Étape ETL 1 (Extract) : lit les 6 archives Bronze conformes depuis
    l'instantané vérifié et sérialise l'extraction brute dans la zone staging dédiée.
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

    fichiers_extraits = []
    total_extraits = 0
    for entree in instantane["fichiers"]:
        chemin_brz = dossier_racine / entree["chemin_bronze"]
        cols, lignes, err = _lire_fichier_brut(
            chemin_brz,
            format_source=entree["source"],
            colonnes_attendues=colonnes_attendues,
        )
        if err is not None or cols != colonnes_attendues:
            raise ValueError(f"Erreur d'extraction ETL sur '{entree['nom_fichier']}' : {err or cols}")
        total_extraits += len(lignes)
        fichiers_extraits.append({
            "nom_fichier": entree["nom_fichier"],
            "source": entree["source"],
            "sha256": entree["sha256"],
            "version_contrat": entree["version_contrat"],
            "lignes": lignes,
        })

    dossier_run = dossier_racine / info_entree["dossier_run"]
    chemin_extrait = ecriture_atomique_json(
        dossier_run / "etl_extrait.json",
        {
            "run_id": info_entree["run_id"],
            "version_contrat": instantane["version_contrat"],
            "nb_releves_extraits": total_extraits,
            "fichiers": fichiers_extraits,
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
        "nb_fichiers": len(fichiers_extraits),
        "nb_releves_extraits": total_extraits,
        "duree_extraction_etl_s": round(duree, 6),
    }


def transformer_etl(
    info_extrait: dict,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Étape ETL 2 (Transform en Python) : normalise, type, vérifie l'unicité des UDI
    et calcule les variables métier et 4 indicateurs de risque avant tout chargement SQL.
    """
    debut_chrono = time.perf_counter()
    dossier_racine = Path(dossier_racine)
    chemin_extrait = dossier_racine / info_extrait["chemin_extrait"]
    if not chemin_extrait.is_file():
        raise FileNotFoundError(f"Extraction ETL introuvable : {chemin_extrait}")
    if info_extrait.get("sha256_extrait") and calculer_sha256(chemin_extrait) != info_extrait["sha256_extrait"]:
        raise ValueError("Empreinte SHA-256 modifiée sur etl_extrait.json.")

    extrait = json.loads(chemin_extrait.read_text(encoding="utf-8"))
    contrat = charger_contrat_donnees(Path(chemin_contrat))
    regles_colonnes = contrat["colonnes"]
    regles_metier = charger_regles_metier(Path(chemin_regles))

    horodatage_transform = datetime.now(timezone.utc).isoformat(timespec="seconds")
    lignes_transformees = []
    udis_vus = set()

    for fichier in extrait["fichiers"]:
        source_donnee = fichier["source"]
        est_json = source_donnee.upper() in ("JSON", "API")
        meta_prov = {
            "source_donnee": source_donnee,
            "fichier_source": fichier["nom_fichier"],
            "sha256_source": fichier["sha256"],
            "date_chargement": horodatage_transform,
            "version_contrat": extrait["version_contrat"],
        }

        for ligne_brute in fichier["lignes"]:
            _, row_silver = transformer_ligne_bronze_et_silver(
                ligne_brute=ligne_brute,
                regles_colonnes=regles_colonnes,
                est_json=est_json,
                meta_provenance=meta_prov,
            )
            udi = int(row_silver[0])
            if udi in udis_vus:
                raise ValueError(f"Doublon UDI détecté pendant la transformation ETL : UDI={udi}")
            udis_vus.add(udi)

            dict_metier = dict(zip(COLONNES_LECTURES_METIER, row_silver[:16]))
            risques = evaluer_risques_releve(dict_metier, regles_metier)
            empreinte = calculer_empreinte_contenu_releve(row_silver[:16])

            ligne_complete = (
                list(row_silver)
                + [None, empreinte]
                + [risques[col] for col in COLONNES_LECTURES_RISQUES]
            )
            lignes_transformees.append(ligne_complete)

    dossier_run = dossier_racine / info_extrait["dossier_run"]
    chemin_transforme = ecriture_atomique_json(
        dossier_run / "etl_transforme.json",
        {
            "run_id": info_extrait["run_id"],
            "version_contrat": extrait["version_contrat"],
            "version_regles_metier": regles_metier["version"],
            "horodatage_transformation_utc": horodatage_transform,
            "nb_releves_transformes": len(lignes_transformees),
            "lignes": lignes_transformees,
        },
    )
    duree = time.perf_counter() - debut_chrono

    try:
        rel_transforme = chemin_transforme.resolve().relative_to(dossier_racine.resolve()).as_posix()
    except ValueError:
        rel_transforme = str(chemin_transforme)

    return {
        "run_id": info_extrait["run_id"],
        "chemin_transforme": rel_transforme,
        "sha256_transforme": calculer_sha256(chemin_transforme),
        "nb_releves_transformes": len(lignes_transformees),
        "nb_doublons": 0,
        "version_regles_metier": regles_metier["version"],
        "horodatage_transformation_utc": horodatage_transform,
        "duree_extraction_etl_s": info_extrait["duree_extraction_etl_s"],
        "duree_transformation_etl_s": round(duree, 6),
    }


def charger_etl(
    info_transforme: dict,
    chemin_demo_bd: Path | str = CHEMIN_DEMO_BD_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Étape ETL 3 (Load SQLite) : charge de manière idempotente les données déjà
    transformées dans `etl_lectures` de `demo_etl_elt.db` via UPSERT sur `udi`.
    """
    debut_chrono = time.perf_counter()
    dossier_racine = Path(dossier_racine)
    chemin_transforme = dossier_racine / info_transforme["chemin_transforme"]
    if not chemin_transforme.is_file():
        raise FileNotFoundError(f"Lot transformé ETL introuvable : {chemin_transforme}")
    if info_transforme.get("sha256_transforme") and calculer_sha256(chemin_transforme) != info_transforme["sha256_transforme"]:
        raise ValueError("Empreinte SHA-256 modifiée sur etl_transforme.json.")

    charge = json.loads(chemin_transforme.read_text(encoding="utf-8"))
    horodatage_load = datetime.now(timezone.utc).isoformat(timespec="seconds")

    initialiser_tables_demo(chemin_demo_bd)
    connexion = ouvrir_connexion_demo(chemin_demo_bd)
    try:
        idx_date_charg = COLONNES_CIBLE_DEMO.index("date_chargement")
        idx_date_maj = COLONNES_CIBLE_DEMO.index("date_mise_a_jour")
        idx_emp = COLONNES_CIBLE_DEMO.index("empreinte_contenu")

        existants = {
            int(r["udi"]): r["empreinte_contenu"]
            for r in connexion.execute(
                "SELECT udi, empreinte_contenu FROM etl_lectures"
            ).fetchall()
        }

        lots_upsert = []
        insertions = 0
        mises_a_jour = 0
        identiques_ignores = 0

        for ligne in charge["lignes"]:
            udi = int(ligne[0])
            emp = ligne[idx_emp]
            ligne_mod = list(ligne)
            ligne_mod[idx_date_charg] = horodatage_load

            if udi not in existants:
                ligne_mod[idx_date_maj] = None
                lots_upsert.append(tuple(ligne_mod))
                insertions += 1
            elif existants[udi] == emp:
                identiques_ignores += 1
            else:
                ligne_mod[idx_date_maj] = horodatage_load
                lots_upsert.append(tuple(ligne_mod))
                mises_a_jour += 1

        if lots_upsert:
            cols_maj = [c for c in COLONNES_CIBLE_DEMO if c not in ("udi", "date_chargement")]
            placeholders = ", ".join(["?"] * len(COLONNES_CIBLE_DEMO))
            clauses_update = ", ".join(f"{c} = excluded.{c}" for c in cols_maj)
            sql_upsert = (
                f"INSERT INTO etl_lectures ({', '.join(COLONNES_CIBLE_DEMO)}) "
                f"VALUES ({placeholders}) "
                f"ON CONFLICT(udi) DO UPDATE SET {clauses_update} "
                f"WHERE excluded.empreinte_contenu IS NOT etl_lectures.empreinte_contenu;"
            )
            with connexion:
                connexion.executemany(sql_upsert, lots_upsert)

        nb_total = int(connexion.execute("SELECT COUNT(*) FROM etl_lectures").fetchone()[0])
    finally:
        connexion.close()

    duree = time.perf_counter() - debut_chrono
    duree_totale = (
        info_transforme["duree_extraction_etl_s"]
        + info_transforme["duree_transformation_etl_s"]
        + duree
    )

    return {
        "run_id": info_transforme["run_id"],
        "table_cible": "etl_lectures",
        "nb_total_etl_lectures": nb_total,
        "insertions_etl": insertions,
        "mises_a_jour_etl": mises_a_jour,
        "identiques_ignores_etl": identiques_ignores,
        "horodatage_chargement_utc": horodatage_load,
        "duree_extraction_etl_s": info_transforme["duree_extraction_etl_s"],
        "duree_transformation_etl_s": info_transforme["duree_transformation_etl_s"],
        "duree_chargement_etl_s": round(duree, 6),
        "duree_totale_etl_s": round(duree_totale, 6),
    }
