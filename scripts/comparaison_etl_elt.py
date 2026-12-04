"""
Phase 5 - Bloc 8 : Comparaison rigoureuse des approches ETL et ELT.

Compare `etl_lectures` et `elt_lectures` dans `data/db/demo_etl_elt.db` sur `udi`,
contrôle l'égalité exacte des identifiants, dates, statuts et indicateurs de risque,
vérifie les variables flottantes avec une tolérance documentée (`1e-9` IEEE 754),
rapproche en lecture seule avec `silver_lectures` de `projet.db` si les versions
correspondent, et exporte `comparaison_etl_elt.json` + `comparaison_etl_elt.csv`.
"""

import csv
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.base_donnees import CHEMIN_BD_DEFAUT, fermer_connexion, ouvrir_connexion
    from scripts.detection_anomalies import CHEMIN_REGLES_DEFAUT, charger_regles_metier
    from scripts.etl_elt_commun import (
        CHEMIN_DEMO_BD_DEFAUT,
        RACINE_PROJET,
        ecriture_atomique_json,
        ouvrir_connexion_demo,
    )
except ModuleNotFoundError:
    from base_donnees import CHEMIN_BD_DEFAUT, fermer_connexion, ouvrir_connexion
    from detection_anomalies import CHEMIN_REGLES_DEFAUT, charger_regles_metier
    from etl_elt_commun import (
        CHEMIN_DEMO_BD_DEFAUT,
        RACINE_PROJET,
        ecriture_atomique_json,
        ouvrir_connexion_demo,
    )


# Tolérance IEEE 754 (flottants 64 bits entre Python float et SQLite REAL)
TOLERANCE_FLOTTANTS = 1e-9

CHEMIN_COMPARAISON_JSON_DEFAUT = (
    RACINE_PROJET / "data" / "output" / "comparaison_etl_elt.json"
)
CHEMIN_COMPARAISON_CSV_DEFAUT = (
    RACINE_PROJET / "data" / "output" / "comparaison_etl_elt.csv"
)

COLONNES_EXACTES = (
    "udi",
    "product_id",
    "type_produit",
    "vitesse_rotation_rpm",
    "usure_outil_min",
    "panne_machine",
    "twf",
    "hdf",
    "pwf",
    "osf",
    "rnf",
    "machine_id",
    "date_mesure",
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

COLONNES_FLOTTANTES = (
    "temperature_air_k",
    "temperature_process_k",
    "couple_nm",
    "ecart_temperature_k",
    "puissance_w",
    "charge_usure",
)


def _statistiques_table(connexion: sqlite3.Connection, nom_table: str) -> dict:
    """Agrège les indicateurs métier réels d'une table (`etl_lectures` ou `elt_lectures`)."""
    agg = connexion.execute(
        f"""
        SELECT
            COUNT(*) AS nb_releves,
            COUNT(DISTINCT udi) AS udi_uniques,
            COUNT(DISTINCT machine_id) AS machines_distinctes,
            COALESCE(SUM(CASE WHEN statut_sante = 'NORMAL' THEN 1 ELSE 0 END), 0) AS releves_normaux,
            COALESCE(SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END), 0) AS releves_a_surveiller,
            COALESCE(SUM(risque_thermique), 0) AS risques_thermiques,
            COALESCE(SUM(risque_puissance), 0) AS risques_puissance,
            COALESCE(SUM(risque_surcharge), 0) AS risques_surcharge,
            COALESCE(SUM(risque_usure), 0) AS risques_usure,
            COALESCE(SUM(panne_machine), 0) AS pannes_historiques
        FROM {nom_table}
        """
    ).fetchone()
    nb_releves = int(agg["nb_releves"])
    udi_uniques = int(agg["udi_uniques"])
    return {
        "nb_releves": nb_releves,
        "udi_uniques": udi_uniques,
        "doublons": nb_releves - udi_uniques,
        "machines_distinctes": int(agg["machines_distinctes"]),
        "releves_normaux": int(agg["releves_normaux"]),
        "releves_a_surveiller": int(agg["releves_a_surveiller"]),
        "risques_thermiques": int(agg["risques_thermiques"]),
        "risques_puissance": int(agg["risques_puissance"]),
        "risques_surcharge": int(agg["risques_surcharge"]),
        "risques_usure": int(agg["risques_usure"]),
        "pannes_historiques": int(agg["pannes_historiques"]),
    }


def _comparer_paires_lignes(
    lignes_a: dict[int, dict],
    lignes_b: dict[int, dict],
    tolerance: float = TOLERANCE_FLOTTANTS,
) -> tuple[int, list[dict], dict[str, float]]:
    """
    Compare deux ensembles indexés par `udi` avec égalité stricte sur les champs
    discrets/risques et tolérance documentée sur les variables flottantes.
    """
    udis_a = set(lignes_a.keys())
    udis_b = set(lignes_b.keys())
    differences: list[dict] = []
    ecarts_max = {col: 0.0 for col in COLONNES_FLOTTANTES}

    manquants_b = sorted(udis_a - udis_b)
    manquants_a = sorted(udis_b - udis_a)
    for udi in manquants_b[:10]:
        differences.append({"udi": udi, "type": "absent_cible_2"})
    for udi in manquants_a[:10]:
        differences.append({"udi": udi, "type": "absent_cible_1"})

    nb_diffs = len(manquants_b) + len(manquants_a)

    for udi in sorted(udis_a & udis_b):
        ra = lignes_a[udi]
        rb = lignes_b[udi]
        for col in COLONNES_EXACTES:
            if ra[col] != rb[col]:
                nb_diffs += 1
                if len(differences) < 20:
                    differences.append({
                        "udi": udi,
                        "colonne": col,
                        "type": "egalite_exacte",
                        "valeur_1": ra[col],
                        "valeur_2": rb[col],
                    })
        for col in COLONNES_FLOTTANTES:
            va = float(ra[col])
            vb = float(rb[col])
            ecart = abs(va - vb)
            if ecart > ecarts_max[col]:
                ecarts_max[col] = ecart
            if ecart > tolerance:
                nb_diffs += 1
                if len(differences) < 20:
                    differences.append({
                        "udi": udi,
                        "colonne": col,
                        "type": "tolerance_flottant",
                        "valeur_1": va,
                        "valeur_2": vb,
                        "ecart": ecart,
                    })

    return nb_diffs, differences, ecarts_max


def comparer_etl_elt(
    info_entree: dict,
    resume_etl: dict,
    resume_elt: dict,
    chemin_demo_bd: Path | str = CHEMIN_DEMO_BD_DEFAUT,
    chemin_projet_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
    tolerance_flottants: float = TOLERANCE_FLOTTANTS,
) -> dict:
    """
    Compare les résultats réels de `etl_lectures` et `elt_lectures`, mesure le
    rapprochement en lecture seule avec `silver_lectures` et retourne le bilan complet.
    """
    regles = charger_regles_metier(Path(chemin_regles))
    cols_lecture = ", ".join(COLONNES_EXACTES + COLONNES_FLOTTANTES)

    conn_demo = ouvrir_connexion_demo(chemin_demo_bd)
    try:
        stats_etl = _statistiques_table(conn_demo, "etl_lectures")
        stats_elt = _statistiques_table(conn_demo, "elt_lectures")

        lignes_etl = {
            int(r["udi"]): dict(r)
            for r in conn_demo.execute(
                f"SELECT {cols_lecture} FROM etl_lectures ORDER BY udi ASC"
            ).fetchall()
        }
        lignes_elt = {
            int(r["udi"]): dict(r)
            for r in conn_demo.execute(
                f"SELECT {cols_lecture} FROM elt_lectures ORDER BY udi ASC"
            ).fetchall()
        }
    finally:
        conn_demo.close()

    nb_diffs_etl_elt, echantillon_diffs, ecarts_max = _comparer_paires_lignes(
        lignes_etl, lignes_elt, tolerance=tolerance_flottants
    )

    # Comparaison en lecture seule avec silver_lectures de projet.db si versions concordantes
    comparaison_silver = {
        "effectuee": False,
        "motif": "Base principale non alignée ou absente",
        "nb_releves_silver": 0,
        "nb_differences_avec_etl": None,
        "nb_differences_avec_elt": None,
    }
    chemin_projet_bd = Path(chemin_projet_bd)
    if chemin_projet_bd.is_file():
        conn_proj = ouvrir_connexion(chemin_projet_bd)
        try:
            ver_contrat_silver = {
                r[0] for r in conn_proj.execute("SELECT DISTINCT version_contrat FROM silver_lectures").fetchall()
            }
            ver_regles_silver = {
                r[0] for r in conn_proj.execute("SELECT DISTINCT version_regles FROM silver_lectures").fetchall()
            }
            if (
                ver_contrat_silver == {info_entree["version_contrat"]}
                and ver_regles_silver == {regles["version"]}
            ):
                lignes_silver = {
                    int(r["udi"]): dict(r)
                    for r in conn_proj.execute(
                        f"SELECT {cols_lecture} FROM silver_lectures ORDER BY udi ASC"
                    ).fetchall()
                }
                if len(lignes_silver) == len(lignes_etl):
                    d_etl, _, _ = _comparer_paires_lignes(lignes_silver, lignes_etl, tolerance=tolerance_flottants)
                    d_elt, _, _ = _comparer_paires_lignes(lignes_silver, lignes_elt, tolerance=tolerance_flottants)
                    comparaison_silver = {
                        "effectuee": True,
                        "motif": "Lecture seule sur projet.db à versions de contrat et règles identiques",
                        "nb_releves_silver": len(lignes_silver),
                        "nb_differences_avec_etl": d_etl,
                        "nb_differences_avec_elt": d_elt,
                    }
        finally:
            fermer_connexion(conn_proj)

    statut = "CONFORME_IDENTIQUE" if nb_diffs_etl_elt == 0 else "DIVERGENCE_DETECTEE"

    durees = {
        "duree_extraction_etl_s": resume_etl["duree_extraction_etl_s"],
        "duree_transformation_etl_s": resume_etl["duree_transformation_etl_s"],
        "duree_chargement_etl_s": resume_etl["duree_chargement_etl_s"],
        "duree_totale_etl_s": resume_etl["duree_totale_etl_s"],
        "duree_extraction_elt_s": resume_elt["duree_extraction_elt_s"],
        "duree_chargement_brut_elt_s": resume_elt["duree_chargement_brut_elt_s"],
        "duree_transformation_sql_elt_s": resume_elt["duree_transformation_sql_elt_s"],
        "duree_totale_elt_s": resume_elt["duree_totale_elt_s"],
    }

    return {
        "run_id": info_entree["run_id"],
        "date_comparaison_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sha256_instantane_entree": info_entree["sha256_instantane"],
        "version_contrat": info_entree["version_contrat"],
        "version_regles_metier": regles["version"],
        "nb_fichiers_traites": info_entree["nb_fichiers"],
        "nb_releves_etl": stats_etl["nb_releves"],
        "nb_releves_elt": stats_elt["nb_releves"],
        "nb_differences_detectees": nb_diffs_etl_elt,
        "echantillon_differences": echantillon_diffs,
        "tolerance_flottants_utilisee": tolerance_flottants,
        "ecarts_flottants_max_observes": ecarts_max,
        "indicateurs_etl": stats_etl,
        "indicateurs_elt": stats_elt,
        "comparaison_avec_silver_principal": comparaison_silver,
        "durees_mesurees": durees,
        "statut_comparaison": statut,
        "limites_methodologiques": (
            "Comparaison exécutée sur 10 000 relevés dans SQLite (mono-fichier), "
            "soumise au cache OS et à la virtualisation Docker/WSL2 : aucune "
            "conclusion universelle sur la supériorité d'une approche à grande échelle."
        ),
    }


def exporter_bilan_comparaison(
    resultat_comparaison: dict,
    chemin_json: Path | str = CHEMIN_COMPARAISON_JSON_DEFAUT,
    chemin_csv: Path | str = CHEMIN_COMPARAISON_CSV_DEFAUT,
) -> dict:
    """Exporte atomiquement `comparaison_etl_elt.json` et `comparaison_etl_elt.csv`."""
    chemin_json = Path(chemin_json)
    chemin_csv = Path(chemin_csv)
    ecriture_atomique_json(chemin_json, resultat_comparaison)

    lignes_csv = [
        ("approche", "nb_releves", "udi_uniques", "machines_distinctes", "releves_normaux",
         "releves_a_surveiller", "risques_thermiques", "risques_puissance",
         "risques_surcharge", "risques_usure", "pannes_historiques", "doublons",
         "duree_totale_s"),
    ]
    for approche, cle_ind, cle_duree in (
        ("ETL", "indicateurs_etl", "duree_totale_etl_s"),
        ("ELT", "indicateurs_elt", "duree_totale_elt_s"),
    ):
        ind = resultat_comparaison[cle_ind]
        lignes_csv.append((
            approche,
            ind["nb_releves"],
            ind["udi_uniques"],
            ind["machines_distinctes"],
            ind["releves_normaux"],
            ind["releves_a_surveiller"],
            ind["risques_thermiques"],
            ind["risques_puissance"],
            ind["risques_surcharge"],
            ind["risques_usure"],
            ind["pannes_historiques"],
            ind["doublons"],
            resultat_comparaison["durees_mesurees"][cle_duree],
        ))

    chemin_csv.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_csv.stem}_", suffix=".csv", dir=str(chemin_csv.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f_tmp:
            csv.writer(f_tmp, delimiter=",").writerows(lignes_csv)
        os.replace(chemin_temp, chemin_csv)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise

    return resultat_comparaison
