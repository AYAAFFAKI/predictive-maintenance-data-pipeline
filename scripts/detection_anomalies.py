"""
Phase 4 - Bloc 5 : Détection des risques industriels, enrichissement SQL et export.

Ce module :
1. Charge les seuils centralisés depuis config/regles_metier.json.
2. Calcule les 3 variables métier (écart de température, puissance mécanique,
   charge d'usure) à partir des valeurs exactes non arrondies.
3. Évalue les 4 risques industriels (thermique, puissance, surcharge, usure) et
   le risque global indépendamment des indicateurs historiques de panne.
4. Met à jour `silver_lectures` via une migration non destructive (ALTER TABLE)
   et enrichit les lectures via la vue SQL `v_silver_lectures_enrichies` (LEFT JOIN).
5. Exporte atomiquement `data/silver/releves_silver_enrichis.csv` et génère
   `data/output/bilan_anomalies.json`.
"""

import csv
import json
import math
import os
import tempfile
from pathlib import Path

try:
    from scripts.base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_vue_silver_enrichie,
        fermer_connexion,
        migrer_schema_silver_anomalies,
        ouvrir_connexion,
    )
    from scripts.ingestion_batch import calculer_sha256
except ModuleNotFoundError:
    from base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_vue_silver_enrichie,
        fermer_connexion,
        migrer_schema_silver_anomalies,
        ouvrir_connexion,
    )
    from ingestion_batch import calculer_sha256


# ==============================================================================
# 1. Configuration par défaut
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_REGLES_DEFAUT = RACINE_PROJET / "config" / "regles_metier.json"
CHEMIN_SILVER_ENRICHI_CSV_DEFAUT = RACINE_PROJET / "data" / "silver" / "releves_silver_enrichis.csv"
CHEMIN_BILAN_ANOMALIES_DEFAUT = RACINE_PROJET / "data" / "output" / "bilan_anomalies.json"


# ==============================================================================
# 2. Chargement des règles métier et calculs sur relevé
# ==============================================================================
def charger_regles_metier(chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT) -> dict:
    """Charge les seuils et métadonnées des règles métier depuis config/regles_metier.json."""
    chemin_regles = Path(chemin_regles)
    if not chemin_regles.is_file():
        raise FileNotFoundError(f"Fichier de règles métier introuvable : {chemin_regles}")
    with open(chemin_regles, "r", encoding="utf-8") as fichier:
        regles = json.load(fichier)
    if "version" not in regles:
        raise ValueError("Version manquante dans config/regles_metier.json")
    return regles


def calculer_variables_metier(releve: dict) -> dict:
    """
    Calcule les trois variables métier exactes (non arrondies) d'un relevé Silver.
    """
    ecart_temperature_k = float(releve["temperature_process_k"]) - float(
        releve["temperature_air_k"]
    )
    puissance_w = (
        float(releve["couple_nm"])
        * float(releve["vitesse_rotation_rpm"])
        * 2.0
        * math.pi
        / 60.0
    )
    charge_usure = float(releve["usure_outil_min"]) * float(releve["couple_nm"])

    return {
        "ecart_temperature_k": ecart_temperature_k,
        "puissance_w": puissance_w,
        "charge_usure": charge_usure,
    }


def evaluer_risques_releve(releve: dict, regles: dict) -> dict:
    """
    Évalue les quatre risques industriels et les indicateurs globaux d'un relevé
    à partir des valeurs non arrondies, sans jamais utiliser les colonnes de panne.
    """
    variables = calculer_variables_metier(releve)
    ecart_temp = variables["ecart_temperature_k"]
    puissance_w = variables["puissance_w"]
    charge_usure = variables["charge_usure"]
    vitesse_rpm = int(releve["vitesse_rotation_rpm"])
    type_produit = str(releve["type_produit"]).strip()
    usure_min = int(releve["usure_outil_min"])

    # 1) Risque thermique : ecart_temperature_k < 8.6 ET vitesse_rotation_rpm < 1380
    r_therm = regles["risque_thermique"]
    risque_thermique = int(
        ecart_temp < r_therm["ecart_temperature_max_exclusif_k"]
        and vitesse_rpm < r_therm["vitesse_rotation_max_exclusif_rpm"]
    )

    # 2) Risque de puissance : puissance_w < 3500 OU puissance_w > 9000
    r_puiss = regles["risque_puissance"]
    risque_puissance = int(
        puissance_w < r_puiss["puissance_min_exclusif_w"]
        or puissance_w > r_puiss["puissance_max_exclusif_w"]
    )

    # 3) Risque de surcharge : charge_usure > seuil[type_produit] (L/M/H)
    seuils_surcharge = regles["risque_surcharge"]["seuils_par_type_produit"]
    if type_produit not in seuils_surcharge:
        raise ValueError(f"Variante produit inconnue pour seuil de surcharge : {type_produit}")
    risque_surcharge = int(charge_usure > seuils_surcharge[type_produit])

    # 4) Risque d'usure (règle préventive du projet : maintien >= 200 min, même > 240 min)
    seuil_usure = regles["risque_usure"]["seuil_preventif_min"]
    risque_usure = int(usure_min >= seuil_usure)

    nombre_risques = risque_thermique + risque_puissance + risque_surcharge + risque_usure
    risque_global = 1 if nombre_risques > 0 else 0
    statut_sante = "A_SURVEILLER" if risque_global == 1 else "NORMAL"

    motifs = []
    if risque_thermique:
        motifs.append("risque_thermique")
    if risque_puissance:
        motifs.append("risque_puissance")
    if risque_surcharge:
        motifs.append("risque_surcharge")
    if risque_usure:
        motifs.append("risque_usure")

    return {
        "ecart_temperature_k": ecart_temp,
        "puissance_w": puissance_w,
        "charge_usure": charge_usure,
        "risque_thermique": risque_thermique,
        "risque_puissance": risque_puissance,
        "risque_surcharge": risque_surcharge,
        "risque_usure": risque_usure,
        "nombre_risques": nombre_risques,
        "risque_global": risque_global,
        "statut_sante": statut_sante,
        "motifs_risque_liste": motifs,
        "motifs_risque": "; ".join(motifs) if motifs else "AUCUN",
        "version_regles": regles["version"],
    }


# ==============================================================================
# 3. Migration non destructive et calcul dans SQLite
# ==============================================================================
def appliquer_detection_anomalies_sqlite(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
) -> dict:
    """
    Migre `silver_lectures` sans perte de données, calcule les variables métier
    et les indicateurs de risque pour tous les relevés et met à jour SQLite dans
    une transaction unique.
    """
    regles = charger_regles_metier(chemin_regles)
    connexion = ouvrir_connexion(chemin_bd)
    try:
        colonnes_ajoutees = migrer_schema_silver_anomalies(connexion)

        lignes = connexion.execute(
            "SELECT udi, type_produit, temperature_air_k, temperature_process_k, "
            "vitesse_rotation_rpm, couple_nm, usure_outil_min "
            "FROM silver_lectures ORDER BY udi ASC"
        ).fetchall()

        mises_a_jour = []
        for row in lignes:
            eval_risques = evaluer_risques_releve(dict(row), regles)
            mises_a_jour.append((
                eval_risques["ecart_temperature_k"],
                eval_risques["puissance_w"],
                eval_risques["charge_usure"],
                eval_risques["risque_thermique"],
                eval_risques["risque_puissance"],
                eval_risques["risque_surcharge"],
                eval_risques["risque_usure"],
                eval_risques["nombre_risques"],
                eval_risques["risque_global"],
                eval_risques["statut_sante"],
                eval_risques["motifs_risque"],
                eval_risques["version_regles"],
                row["udi"],
            ))

        sql_update = """
        UPDATE silver_lectures
        SET ecart_temperature_k = ?,
            puissance_w = ?,
            charge_usure = ?,
            risque_thermique = ?,
            risque_puissance = ?,
            risque_surcharge = ?,
            risque_usure = ?,
            nombre_risques = ?,
            risque_global = ?,
            statut_sante = ?,
            motifs_risque = ?,
            version_regles = ?
        WHERE udi = ?;
        """

        with connexion:
            connexion.executemany(sql_update, mises_a_jour)
    finally:
        fermer_connexion(connexion)

    return {
        "nb_releves_evalues": len(mises_a_jour),
        "colonnes_ajoutees": colonnes_ajoutees,
        "version_regles": regles["version"],
    }


# ==============================================================================
# 4. Enrichissement SQL (vue) et export Silver enrichi + bilan
# ==============================================================================
def enrichir_et_verifier_vue_sql(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    lever_si_machine_absente: bool = False,
) -> dict:
    """
    Crée/met à jour la vue `v_silver_lectures_enrichies` (LEFT JOIN) et vérifie
    la couverture du référentiel des machines sans masquer de relevés.
    """
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_vue_silver_enrichie(connexion)

        nb_total_vue = connexion.execute(
            "SELECT COUNT(*) FROM v_silver_lectures_enrichies"
        ).fetchone()[0]
        nb_machines_ref = connexion.execute(
            "SELECT COUNT(DISTINCT machine_id) FROM v_silver_lectures_enrichies "
            "WHERE machine_referencee = 1"
        ).fetchone()[0]
        machines_manquantes = [
            row["machine_id"]
            for row in connexion.execute(
                "SELECT DISTINCT machine_id FROM v_silver_lectures_enrichies "
                "WHERE machine_referencee = 0 ORDER BY machine_id"
            ).fetchall()
        ]
    finally:
        fermer_connexion(connexion)

    if machines_manquantes and lever_si_machine_absente:
        raise ValueError(
            f"Machine(s) absente(s) du référentiel silver_machines : {machines_manquantes}"
        )

    return {
        "nb_releves_vue": int(nb_total_vue),
        "nb_machines_referencees": int(nb_machines_ref),
        "machines_sans_correspondance": machines_manquantes,
        "nb_machines_sans_correspondance": len(machines_manquantes),
    }


def _ecriture_atomique_texte(chemin_cible: Path, contenu: str) -> None:
    """Écrit un fichier texte via un fichier temporaire avant remplacement atomique."""
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=chemin_cible.suffix,
        dir=str(chemin_cible.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f_tmp:
            f_tmp.write(contenu)
        os.replace(chemin_temp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise


def exporter_silver_enrichi_et_bilan(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
    chemin_csv_enrichi: Path | str = CHEMIN_SILVER_ENRICHI_CSV_DEFAUT,
    chemin_bilan_anomalies: Path | str = CHEMIN_BILAN_ANOMALIES_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Exporte atomiquement `v_silver_lectures_enrichies` vers
    `data/silver/releves_silver_enrichis.csv` (trié par `udi`) et génère
    `data/output/bilan_anomalies.json` à partir des calculs réels.
    """
    regles = charger_regles_metier(chemin_regles)
    chemin_csv_enrichi = Path(chemin_csv_enrichi)
    chemin_csv_enrichi.parent.mkdir(parents=True, exist_ok=True)
    dossier_racine = Path(dossier_racine)

    connexion = ouvrir_connexion(chemin_bd)
    try:
        curseur = connexion.execute(
            "SELECT * FROM v_silver_lectures_enrichies ORDER BY udi ASC"
        )
        colonnes_vue = [desc[0] for desc in curseur.description]
        lignes = curseur.fetchall()

        # Export atomique CSV
        fd, chemin_temp = tempfile.mkstemp(
            prefix=f".tmp_{chemin_csv_enrichi.stem}_",
            suffix=".csv",
            dir=str(chemin_csv_enrichi.parent),
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as f_tmp:
                ecrivain = csv.writer(f_tmp, delimiter=",")
                ecrivain.writerow(colonnes_vue)
                for row in lignes:
                    ecrivain.writerow(list(row))
            os.replace(chemin_temp, chemin_csv_enrichi)
        except Exception:
            if os.path.exists(chemin_temp):
                os.remove(chemin_temp)
            raise

        # Calcul des agrégats réels pour bilan_anomalies.json
        agg = connexion.execute(
            """
            SELECT
                COUNT(*) AS nb_releves,
                COUNT(DISTINCT CASE WHEN machine_referencee = 1 THEN machine_id END) AS nb_machines_ref,
                COUNT(DISTINCT CASE WHEN machine_referencee = 0 THEN machine_id END) AS nb_machines_non_ref,
                COALESCE(SUM(risque_thermique), 0) AS nb_thermique,
                COALESCE(SUM(risque_puissance), 0) AS nb_puissance,
                COALESCE(SUM(risque_surcharge), 0) AS nb_surcharge,
                COALESCE(SUM(risque_usure), 0) AS nb_usure,
                COALESCE(SUM(risque_global), 0) AS nb_avec_risque,
                COALESCE(SUM(CASE WHEN risque_global = 0 THEN 1 ELSE 0 END), 0) AS nb_sans_risque,
                COALESCE(SUM(panne_machine), 0) AS nb_pannes_historiques
            FROM v_silver_lectures_enrichies
            """
        ).fetchone()

        repartition_variantes = {}
        for row_var in connexion.execute(
            """
            SELECT
                type_produit,
                COUNT(*) AS total_releves,
                COALESCE(SUM(risque_thermique), 0) AS risque_thermique,
                COALESCE(SUM(risque_puissance), 0) AS risque_puissance,
                COALESCE(SUM(risque_surcharge), 0) AS risque_surcharge,
                COALESCE(SUM(risque_usure), 0) AS risque_usure,
                COALESCE(SUM(risque_global), 0) AS releves_avec_risque
            FROM v_silver_lectures_enrichies
            GROUP BY type_produit
            ORDER BY type_produit
            """
        ).fetchall():
            repartition_variantes[row_var["type_produit"]] = {
                "total_releves": int(row_var["total_releves"]),
                "risque_thermique": int(row_var["risque_thermique"]),
                "risque_puissance": int(row_var["risque_puissance"]),
                "risque_surcharge": int(row_var["risque_surcharge"]),
                "risque_usure": int(row_var["risque_usure"]),
                "releves_avec_risque": int(row_var["releves_avec_risque"]),
            }
    finally:
        fermer_connexion(connexion)

    try:
        rel_csv = chemin_csv_enrichi.resolve().relative_to(dossier_racine.resolve()).as_posix()
    except ValueError:
        rel_csv = str(chemin_csv_enrichi)

    bilan = {
        "version_regles_metier": regles["version"],
        "nb_releves_analyses": int(agg["nb_releves"]),
        "nb_machines_referencees": int(agg["nb_machines_ref"]),
        "nb_machines_sans_correspondance": int(agg["nb_machines_non_ref"]),
        "nb_risques_thermiques": int(agg["nb_thermique"]),
        "nb_risques_puissance": int(agg["nb_puissance"]),
        "nb_risques_surcharge": int(agg["nb_surcharge"]),
        "nb_risques_usure": int(agg["nb_usure"]),
        "nb_releves_avec_risque": int(agg["nb_avec_risque"]),
        "nb_releves_sans_risque": int(agg["nb_sans_risque"]),
        "repartition_risques_par_variante_produit": repartition_variantes,
        "nb_observations_panne_machine": int(agg["nb_pannes_historiques"]),
        "chemin_fichier_silver_enrichi": rel_csv,
        "sha256_fichier_silver_enrichi": calculer_sha256(chemin_csv_enrichi),
        "nb_colonnes_enrichies": len(colonnes_vue),
    }

    _ecriture_atomique_texte(
        Path(chemin_bilan_anomalies),
        json.dumps(bilan, indent=2, ensure_ascii=False),
    )
    return bilan
