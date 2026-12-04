"""
Phase 5 - Bloc 7 : Couche Gold, agrégations métier SQL, alertes de maintenance,
indicateurs de qualité et exports atomiques.

Ce module alimente les quatre tables Gold de `data/db/projet.db` exclusivement à
partir de la vue `v_silver_lectures_enrichies` et des bilans d'exécution courants :
  1. `gold_sante_par_type`    : agrégations par variante produit (`L`, `M`, `H`).
  2. `gold_alertes`           : une alerte logique stable et idempotente par UDI à risque.
  3. `gold_stats_journalieres`: agrégations journalières par `DATE(date_mesure)`
                                (recalcul complet déterministe en transaction).
  4. `gold_qualite`           : suivi historique de conformité des lots par `run_id`.

Les indicateurs ne recalculent jamais les règles métier de `detection_anomalies.py`
et ne modifient ni Bronze, ni Silver, ni `etat_pipeline` (Watermark).
"""

import csv
import json
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_tables_gold,
        creer_vue_silver_enrichie,
        fermer_connexion,
        ouvrir_connexion,
    )
    from scripts.detection_anomalies import (
        CHEMIN_REGLES_DEFAUT,
        charger_regles_metier,
    )
    from scripts.ingestion_batch import calculer_sha256
except ModuleNotFoundError:
    from base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_tables_gold,
        creer_vue_silver_enrichie,
        fermer_connexion,
        ouvrir_connexion,
    )
    from detection_anomalies import (
        CHEMIN_REGLES_DEFAUT,
        charger_regles_metier,
    )
    from ingestion_batch import calculer_sha256


# ==============================================================================
# 1. Configuration par défaut et listes ordonnées de colonnes Gold
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
DOSSIER_GOLD_DEFAUT = RACINE_PROJET / "data" / "gold"
CHEMIN_BILAN_GOLD_DEFAUT = RACINE_PROJET / "data" / "output" / "bilan_gold.json"

COLONNES_SANTE_PAR_TYPE = (
    "type_produit",
    "nb_releves",
    "nb_releves_normaux",
    "nb_releves_a_surveiller",
    "taux_releves_a_risque_pct",
    "nb_risques_thermiques",
    "nb_risques_puissance",
    "nb_risques_surcharge",
    "nb_risques_usure",
    "nb_pannes_historiques",
    "temperature_air_moyenne_k",
    "temperature_process_moyenne_k",
    "vitesse_rotation_moyenne_rpm",
    "couple_moyen_nm",
    "puissance_moyenne_w",
    "usure_moyenne_min",
    "date_actualisation",
)

COLONNES_ALERTES = (
    "alerte_id",
    "udi",
    "machine_id",
    "nom_machine",
    "atelier",
    "emplacement",
    "date_mesure",
    "type_produit",
    "risque_thermique",
    "risque_puissance",
    "risque_surcharge",
    "risque_usure",
    "nombre_risques",
    "motifs_risque",
    "statut_sante",
    "version_regles",
    "date_creation_alerte",
    "date_actualisation",
    "etat_alerte",
)

COLONNES_STATS_JOURNALIERES = (
    "date_jour",
    "nb_releves",
    "nb_machines_distinctes",
    "nb_releves_normaux",
    "nb_releves_a_surveiller",
    "taux_releves_a_risque_pct",
    "nb_pannes_historiques",
    "nb_risques_thermiques",
    "nb_risques_puissance",
    "nb_risques_surcharge",
    "nb_risques_usure",
    "temperature_air_moyenne_k",
    "temperature_process_moyenne_k",
    "ecart_temperature_moyen_k",
    "puissance_moyenne_w",
    "puissance_min_w",
    "puissance_max_w",
    "couple_moyen_nm",
    "usure_moyenne_min",
    "date_actualisation",
)

COLONNES_QUALITE = (
    "run_id",
    "date_execution",
    "version_contrat",
    "nb_fichiers_analyses",
    "nb_fichiers_valides",
    "nb_fichiers_invalides",
    "taux_conformite_fichiers_pct",
    "nb_releves_acceptes",
    "nb_udi_uniques",
    "nb_doublons",
    "nb_fichiers_quarantaine",
    "nb_erreurs_schema_drift",
    "nb_erreurs_syntaxe_json",
    "nb_erreurs_type",
    "nb_erreurs_valeurs_manquantes",
    "nb_erreurs_fichier_vide",
    "nb_releves_inseres",
    "nb_releves_mis_a_jour",
    "nb_releves_arrives_en_retard",
)


# ==============================================================================
# 2. Agrégations SQL Gold : gold_sante_par_type et gold_stats_journalieres
# ==============================================================================
def _verifier_coherence_sommes_gold(
    connexion: sqlite3.Connection,
    table_gold: str,
) -> None:
    """
    Contrôle que la somme des compteurs d'une table d'agrégation Gold correspond
    exactement aux totaux de `v_silver_lectures_enrichies`.
    """
    totaux_silver = connexion.execute(
        """
        SELECT
            COUNT(*) AS nb_releves,
            COALESCE(SUM(CASE WHEN risque_global = 1 THEN 1 ELSE 0 END), 0) AS nb_surv,
            COALESCE(SUM(panne_machine), 0) AS nb_pannes,
            COALESCE(SUM(risque_thermique), 0) AS nb_therm,
            COALESCE(SUM(risque_puissance), 0) AS nb_puiss,
            COALESCE(SUM(risque_surcharge), 0) AS nb_surch,
            COALESCE(SUM(risque_usure), 0) AS nb_usure
        FROM v_silver_lectures_enrichies
        """
    ).fetchone()

    totaux_gold = connexion.execute(
        f"""
        SELECT
            COALESCE(SUM(nb_releves), 0) AS nb_releves,
            COALESCE(SUM(nb_releves_a_surveiller), 0) AS nb_surv,
            COALESCE(SUM(nb_pannes_historiques), 0) AS nb_pannes,
            COALESCE(SUM(nb_risques_thermiques), 0) AS nb_therm,
            COALESCE(SUM(nb_risques_puissance), 0) AS nb_puiss,
            COALESCE(SUM(nb_risques_surcharge), 0) AS nb_surch,
            COALESCE(SUM(nb_risques_usure), 0) AS nb_usure
        FROM {table_gold}
        """
    ).fetchone()

    for cle in (
        "nb_releves",
        "nb_surv",
        "nb_pannes",
        "nb_therm",
        "nb_puiss",
        "nb_surch",
        "nb_usure",
    ):
        if int(totaux_gold[cle]) != int(totaux_silver[cle]):
            raise AssertionError(
                f"Incohérence {table_gold}.{cle} : gold={totaux_gold[cle]} != silver={totaux_silver[cle]}"
            )


def _actualiser_sante_par_type_sql(
    connexion: sqlite3.Connection,
    horodatage: str,
) -> None:
    """
    Alimente `gold_sante_par_type` via GROUP BY, COUNT, SUM et AVG SQL sur
    `v_silver_lectures_enrichies` avec UPSERT idempotent.
    """
    sql_upsert = """
    INSERT INTO gold_sante_par_type (
        type_produit,
        nb_releves,
        nb_releves_normaux,
        nb_releves_a_surveiller,
        taux_releves_a_risque_pct,
        nb_risques_thermiques,
        nb_risques_puissance,
        nb_risques_surcharge,
        nb_risques_usure,
        nb_pannes_historiques,
        temperature_air_moyenne_k,
        temperature_process_moyenne_k,
        vitesse_rotation_moyenne_rpm,
        couple_moyen_nm,
        puissance_moyenne_w,
        usure_moyenne_min,
        date_actualisation
    )
    SELECT
        type_produit,
        COUNT(*) AS nb_releves,
        SUM(CASE WHEN statut_sante = 'NORMAL' THEN 1 ELSE 0 END) AS nb_releves_normaux,
        SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END) AS nb_releves_a_surveiller,
        CASE
            WHEN COUNT(*) = 0 THEN 0.0
            ELSE ROUND(100.0 * SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END) / COUNT(*), 4)
        END AS taux_releves_a_risque_pct,
        COALESCE(SUM(risque_thermique), 0) AS nb_risques_thermiques,
        COALESCE(SUM(risque_puissance), 0) AS nb_risques_puissance,
        COALESCE(SUM(risque_surcharge), 0) AS nb_risques_surcharge,
        COALESCE(SUM(risque_usure), 0) AS nb_risques_usure,
        COALESCE(SUM(panne_machine), 0) AS nb_pannes_historiques,
        ROUND(AVG(temperature_air_k), 4) AS temperature_air_moyenne_k,
        ROUND(AVG(temperature_process_k), 4) AS temperature_process_moyenne_k,
        ROUND(AVG(vitesse_rotation_rpm), 4) AS vitesse_rotation_moyenne_rpm,
        ROUND(AVG(couple_nm), 4) AS couple_moyen_nm,
        ROUND(AVG(puissance_w), 4) AS puissance_moyenne_w,
        ROUND(AVG(usure_outil_min), 4) AS usure_moyenne_min,
        ? AS date_actualisation
    FROM v_silver_lectures_enrichies
    GROUP BY type_produit
    ON CONFLICT(type_produit) DO UPDATE SET
        nb_releves = excluded.nb_releves,
        nb_releves_normaux = excluded.nb_releves_normaux,
        nb_releves_a_surveiller = excluded.nb_releves_a_surveiller,
        taux_releves_a_risque_pct = excluded.taux_releves_a_risque_pct,
        nb_risques_thermiques = excluded.nb_risques_thermiques,
        nb_risques_puissance = excluded.nb_risques_puissance,
        nb_risques_surcharge = excluded.nb_risques_surcharge,
        nb_risques_usure = excluded.nb_risques_usure,
        nb_pannes_historiques = excluded.nb_pannes_historiques,
        temperature_air_moyenne_k = excluded.temperature_air_moyenne_k,
        temperature_process_moyenne_k = excluded.temperature_process_moyenne_k,
        vitesse_rotation_moyenne_rpm = excluded.vitesse_rotation_moyenne_rpm,
        couple_moyen_nm = excluded.couple_moyen_nm,
        puissance_moyenne_w = excluded.puissance_moyenne_w,
        usure_moyenne_min = excluded.usure_moyenne_min,
        date_actualisation = excluded.date_actualisation
    WHERE
        excluded.nb_releves IS NOT gold_sante_par_type.nb_releves
        OR excluded.nb_releves_normaux IS NOT gold_sante_par_type.nb_releves_normaux
        OR excluded.nb_releves_a_surveiller IS NOT gold_sante_par_type.nb_releves_a_surveiller
        OR excluded.nb_risques_thermiques IS NOT gold_sante_par_type.nb_risques_thermiques
        OR excluded.nb_risques_puissance IS NOT gold_sante_par_type.nb_risques_puissance
        OR excluded.nb_risques_surcharge IS NOT gold_sante_par_type.nb_risques_surcharge
        OR excluded.nb_risques_usure IS NOT gold_sante_par_type.nb_risques_usure
        OR excluded.nb_pannes_historiques IS NOT gold_sante_par_type.nb_pannes_historiques
        OR excluded.puissance_moyenne_w IS NOT gold_sante_par_type.puissance_moyenne_w;
    """
    connexion.execute(sql_upsert, (horodatage,))
    connexion.execute(
        "DELETE FROM gold_sante_par_type "
        "WHERE type_produit NOT IN (SELECT DISTINCT type_produit FROM v_silver_lectures_enrichies);"
    )
    _verifier_coherence_sommes_gold(connexion, "gold_sante_par_type")


def _actualiser_stats_journalieres_sql(
    connexion: sqlite3.Connection,
    horodatage: str,
) -> None:
    """
    Recalcule de manière complète et déterministe dans la transaction les
    statistiques journalières par `DATE(date_mesure)` (sans création de jours
    vides et sans présenter ce recalcul global comme une agrégation incrémentale).
    """
    sql_upsert = """
    INSERT INTO gold_stats_journalieres (
        date_jour,
        nb_releves,
        nb_machines_distinctes,
        nb_releves_normaux,
        nb_releves_a_surveiller,
        taux_releves_a_risque_pct,
        nb_pannes_historiques,
        nb_risques_thermiques,
        nb_risques_puissance,
        nb_risques_surcharge,
        nb_risques_usure,
        temperature_air_moyenne_k,
        temperature_process_moyenne_k,
        ecart_temperature_moyen_k,
        puissance_moyenne_w,
        puissance_min_w,
        puissance_max_w,
        couple_moyen_nm,
        usure_moyenne_min,
        date_actualisation
    )
    SELECT
        DATE(date_mesure) AS date_jour,
        COUNT(*) AS nb_releves,
        COUNT(DISTINCT machine_id) AS nb_machines_distinctes,
        SUM(CASE WHEN statut_sante = 'NORMAL' THEN 1 ELSE 0 END) AS nb_releves_normaux,
        SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END) AS nb_releves_a_surveiller,
        CASE
            WHEN COUNT(*) = 0 THEN 0.0
            ELSE ROUND(100.0 * SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END) / COUNT(*), 4)
        END AS taux_releves_a_risque_pct,
        COALESCE(SUM(panne_machine), 0) AS nb_pannes_historiques,
        COALESCE(SUM(risque_thermique), 0) AS nb_risques_thermiques,
        COALESCE(SUM(risque_puissance), 0) AS nb_risques_puissance,
        COALESCE(SUM(risque_surcharge), 0) AS nb_risques_surcharge,
        COALESCE(SUM(risque_usure), 0) AS nb_risques_usure,
        ROUND(AVG(temperature_air_k), 4) AS temperature_air_moyenne_k,
        ROUND(AVG(temperature_process_k), 4) AS temperature_process_moyenne_k,
        ROUND(AVG(ecart_temperature_k), 4) AS ecart_temperature_moyen_k,
        ROUND(AVG(puissance_w), 4) AS puissance_moyenne_w,
        ROUND(MIN(puissance_w), 4) AS puissance_min_w,
        ROUND(MAX(puissance_w), 4) AS puissance_max_w,
        ROUND(AVG(couple_nm), 4) AS couple_moyen_nm,
        ROUND(AVG(usure_outil_min), 4) AS usure_moyenne_min,
        ? AS date_actualisation
    FROM v_silver_lectures_enrichies
    GROUP BY DATE(date_mesure)
    ON CONFLICT(date_jour) DO UPDATE SET
        nb_releves = excluded.nb_releves,
        nb_machines_distinctes = excluded.nb_machines_distinctes,
        nb_releves_normaux = excluded.nb_releves_normaux,
        nb_releves_a_surveiller = excluded.nb_releves_a_surveiller,
        taux_releves_a_risque_pct = excluded.taux_releves_a_risque_pct,
        nb_pannes_historiques = excluded.nb_pannes_historiques,
        nb_risques_thermiques = excluded.nb_risques_thermiques,
        nb_risques_puissance = excluded.nb_risques_puissance,
        nb_risques_surcharge = excluded.nb_risques_surcharge,
        nb_risques_usure = excluded.nb_risques_usure,
        temperature_air_moyenne_k = excluded.temperature_air_moyenne_k,
        temperature_process_moyenne_k = excluded.temperature_process_moyenne_k,
        ecart_temperature_moyen_k = excluded.ecart_temperature_moyen_k,
        puissance_moyenne_w = excluded.puissance_moyenne_w,
        puissance_min_w = excluded.puissance_min_w,
        puissance_max_w = excluded.puissance_max_w,
        couple_moyen_nm = excluded.couple_moyen_nm,
        usure_moyenne_min = excluded.usure_moyenne_min,
        date_actualisation = excluded.date_actualisation
    WHERE
        excluded.nb_releves IS NOT gold_stats_journalieres.nb_releves
        OR excluded.nb_machines_distinctes IS NOT gold_stats_journalieres.nb_machines_distinctes
        OR excluded.nb_releves_a_surveiller IS NOT gold_stats_journalieres.nb_releves_a_surveiller
        OR excluded.nb_pannes_historiques IS NOT gold_stats_journalieres.nb_pannes_historiques
        OR excluded.nb_risques_thermiques IS NOT gold_stats_journalieres.nb_risques_thermiques
        OR excluded.nb_risques_puissance IS NOT gold_stats_journalieres.nb_risques_puissance
        OR excluded.nb_risques_surcharge IS NOT gold_stats_journalieres.nb_risques_surcharge
        OR excluded.nb_risques_usure IS NOT gold_stats_journalieres.nb_risques_usure
        OR excluded.puissance_moyenne_w IS NOT gold_stats_journalieres.puissance_moyenne_w;
    """
    connexion.execute(sql_upsert, (horodatage,))
    connexion.execute(
        "DELETE FROM gold_stats_journalieres "
        "WHERE date_jour NOT IN (SELECT DISTINCT DATE(date_mesure) FROM v_silver_lectures_enrichies);"
    )
    _verifier_coherence_sommes_gold(connexion, "gold_stats_journalieres")


def produire_indicateurs_gold(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> dict:
    """
    Met à jour dans une transaction SQLite unique les tables d'agrégation
    `gold_sante_par_type` et `gold_stats_journalieres` depuis `v_silver_lectures_enrichies`.
    """
    horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_vue_silver_enrichie(connexion)
        creer_tables_gold(connexion)
        with connexion:
            _actualiser_sante_par_type_sql(connexion, horodatage)
            _actualiser_stats_journalieres_sql(connexion, horodatage)

        variantes = [
            dict(r)
            for r in connexion.execute(
                "SELECT type_produit, nb_releves, nb_releves_normaux, "
                "nb_releves_a_surveiller, taux_releves_a_risque_pct "
                "FROM gold_sante_par_type ORDER BY type_produit"
            ).fetchall()
        ]
        nb_jours = int(
            connexion.execute("SELECT COUNT(*) FROM gold_stats_journalieres").fetchone()[0]
        )
        total_releves = sum(v["nb_releves"] for v in variantes)
        total_surv = sum(v["nb_releves_a_surveiller"] for v in variantes)
    finally:
        fermer_connexion(connexion)

    taux_global = round(100.0 * total_surv / total_releves, 2) if total_releves else 0.0
    return {
        "nb_variantes": len(variantes),
        "nb_jours_agreges": nb_jours,
        "total_releves": total_releves,
        "nb_releves_a_surveiller": total_surv,
        "taux_global_risque_pct": taux_global,
        "variantes": variantes,
    }


# ==============================================================================
# 3. Alertes de maintenance Gold : gold_alertes (UPSERT + cycle ACTIVE/RESOLUE)
# ==============================================================================
def produire_alertes_gold(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> dict:
    """
    Crée et maintient une alerte logique stable (`ALT-<udi>`) par relevé ayant
    `risque_global = 1` via UPSERT SQLite, sans duplication et sans supprimer
    l'historique : toute alerte dont le relevé corrigé devient sain passe à
    `etat_alerte = 'RESOLUE'` tout en conservant `date_creation_alerte`.
    """
    horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_vue_silver_enrichie(connexion)
        creer_tables_gold(connexion)

        sql_upsert_actives = """
        INSERT INTO gold_alertes (
            alerte_id,
            udi,
            machine_id,
            nom_machine,
            atelier,
            emplacement,
            date_mesure,
            type_produit,
            risque_thermique,
            risque_puissance,
            risque_surcharge,
            risque_usure,
            nombre_risques,
            motifs_risque,
            statut_sante,
            version_regles,
            date_creation_alerte,
            date_actualisation,
            etat_alerte
        )
        SELECT
            'ALT-' || printf('%06d', udi) AS alerte_id,
            udi,
            machine_id,
            nom_machine,
            atelier,
            emplacement,
            date_mesure,
            type_produit,
            risque_thermique,
            risque_puissance,
            risque_surcharge,
            risque_usure,
            nombre_risques,
            motifs_risque,
            statut_sante,
            version_regles,
            ? AS date_creation_alerte,
            ? AS date_actualisation,
            'ACTIVE' AS etat_alerte
        FROM v_silver_lectures_enrichies
        WHERE risque_global = 1
        ON CONFLICT(udi) DO UPDATE SET
            machine_id = excluded.machine_id,
            nom_machine = excluded.nom_machine,
            atelier = excluded.atelier,
            emplacement = excluded.emplacement,
            date_mesure = excluded.date_mesure,
            type_produit = excluded.type_produit,
            risque_thermique = excluded.risque_thermique,
            risque_puissance = excluded.risque_puissance,
            risque_surcharge = excluded.risque_surcharge,
            risque_usure = excluded.risque_usure,
            nombre_risques = excluded.nombre_risques,
            motifs_risque = excluded.motifs_risque,
            statut_sante = excluded.statut_sante,
            version_regles = excluded.version_regles,
            date_actualisation = excluded.date_actualisation,
            etat_alerte = 'ACTIVE'
        WHERE
            gold_alertes.etat_alerte IS NOT 'ACTIVE'
            OR gold_alertes.machine_id IS NOT excluded.machine_id
            OR gold_alertes.nom_machine IS NOT excluded.nom_machine
            OR gold_alertes.atelier IS NOT excluded.atelier
            OR gold_alertes.emplacement IS NOT excluded.emplacement
            OR gold_alertes.date_mesure IS NOT excluded.date_mesure
            OR gold_alertes.type_produit IS NOT excluded.type_produit
            OR gold_alertes.risque_thermique IS NOT excluded.risque_thermique
            OR gold_alertes.risque_puissance IS NOT excluded.risque_puissance
            OR gold_alertes.risque_surcharge IS NOT excluded.risque_surcharge
            OR gold_alertes.risque_usure IS NOT excluded.risque_usure
            OR gold_alertes.nombre_risques IS NOT excluded.nombre_risques
            OR gold_alertes.motifs_risque IS NOT excluded.motifs_risque
            OR gold_alertes.statut_sante IS NOT excluded.statut_sante
            OR gold_alertes.version_regles IS NOT excluded.version_regles;
        """

        sql_resoudre = """
        UPDATE gold_alertes
        SET
            risque_thermique = 0,
            risque_puissance = 0,
            risque_surcharge = 0,
            risque_usure = 0,
            nombre_risques = 0,
            motifs_risque = 'AUCUN',
            statut_sante = 'NORMAL',
            date_actualisation = ?,
            etat_alerte = 'RESOLUE'
        WHERE etat_alerte = 'ACTIVE'
          AND EXISTS (
              SELECT 1
              FROM v_silver_lectures_enrichies v
              WHERE v.udi = gold_alertes.udi
                AND v.risque_global = 0
          );
        """

        with connexion:
            connexion.execute(sql_upsert_actives, (horodatage, horodatage))
            cur_res = connexion.execute(sql_resoudre, (horodatage,))
            nb_resolues_lot = int(cur_res.rowcount)

        nb_actives = int(
            connexion.execute(
                "SELECT COUNT(*) FROM gold_alertes WHERE etat_alerte = 'ACTIVE'"
            ).fetchone()[0]
        )
        nb_resolues = int(
            connexion.execute(
                "SELECT COUNT(*) FROM gold_alertes WHERE etat_alerte = 'RESOLUE'"
            ).fetchone()[0]
        )
        nb_silver_risque = int(
            connexion.execute(
                "SELECT COUNT(*) FROM v_silver_lectures_enrichies WHERE risque_global = 1"
            ).fetchone()[0]
        )
        if nb_actives != nb_silver_risque:
            raise AssertionError(
                f"Incohérence alertes actives ({nb_actives}) != Silver à risque ({nb_silver_risque})"
            )
    finally:
        fermer_connexion(connexion)

    return {
        "nb_alertes_actives": nb_actives,
        "nb_alertes_resolues": nb_resolues,
        "nb_alertes_resolues_lot": nb_resolues_lot,
    }


# ==============================================================================
# 4. Qualité Gold : gold_qualite (historique par run_id courant)
# ==============================================================================
def produire_qualite_gold(
    bilan_qualite: dict,
    resume_incremental: dict | None = None,
    run_id: str | None = None,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
) -> dict:
    """
    Enregistre ou met à jour l'indicateur de qualité du run courant dans `gold_qualite`
    via UPSERT sur `run_id` sans jamais réutiliser silencieusement un ancien bilan.
    """
    if not isinstance(bilan_qualite, dict) or "nb_fichiers_analyses" not in bilan_qualite:
        raise ValueError(
            "Le bilan de qualité du run courant est requis pour alimenter gold_qualite."
        )

    identifiant_run = run_id or f"manuel_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    date_exec = bilan_qualite.get("date_bilan") or datetime.now(timezone.utc).isoformat(timespec="seconds")
    erreurs_cat = bilan_qualite.get("erreurs_par_categorie", {})
    resume_inc = resume_incremental or {}
    resume_quarantaine = bilan_qualite.get("quarantaine") or {}

    ligne = {
        "run_id": identifiant_run,
        "date_execution": date_exec,
        "version_contrat": bilan_qualite["version_contrat"],
        "nb_fichiers_analyses": int(bilan_qualite["nb_fichiers_analyses"]),
        "nb_fichiers_valides": int(bilan_qualite["nb_fichiers_valides"]),
        "nb_fichiers_invalides": int(bilan_qualite["nb_fichiers_invalides"]),
        "taux_conformite_fichiers_pct": float(bilan_qualite["taux_conformite_pct"]),
        "nb_releves_acceptes": int(bilan_qualite["nb_releves_acceptes"]),
        "nb_udi_uniques": int(bilan_qualite["nb_udi_uniques"]),
        "nb_doublons": int(bilan_qualite["nb_doublons_detectes"]),
        "nb_fichiers_quarantaine": int(
            resume_quarantaine.get("nb_fichiers_quarantaine", bilan_qualite["nb_fichiers_invalides"])
        ),
        "nb_erreurs_schema_drift": int(erreurs_cat.get("schema_drift", 0)),
        "nb_erreurs_syntaxe_json": int(erreurs_cat.get("syntaxe_json", 0)),
        "nb_erreurs_type": int(erreurs_cat.get("type_invalide", erreurs_cat.get("type", 0))),
        "nb_erreurs_valeurs_manquantes": int(erreurs_cat.get("valeurs_manquantes", 0)),
        "nb_erreurs_fichier_vide": int(erreurs_cat.get("fichier_vide", 0)),
        "nb_releves_inseres": int(resume_inc.get("nb_releves_inseres", 0)),
        "nb_releves_mis_a_jour": int(resume_inc.get("nb_releves_mis_a_jour", 0)),
        "nb_releves_arrives_en_retard": int(resume_inc.get("nb_releves_arrives_en_retard", 0)),
    }

    placeholders = ", ".join(["?"] * len(COLONNES_QUALITE))
    cols_maj = [c for c in COLONNES_QUALITE if c != "run_id"]
    clauses_update = ", ".join(f"{c} = excluded.{c}" for c in cols_maj)
    sql_upsert = (
        f"INSERT INTO gold_qualite ({', '.join(COLONNES_QUALITE)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(run_id) DO UPDATE SET {clauses_update};"
    )

    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_tables_gold(connexion)
        with connexion:
            connexion.execute(sql_upsert, tuple(ligne[c] for c in COLONNES_QUALITE))
    finally:
        fermer_connexion(connexion)

    return ligne


# ==============================================================================
# 5. Exports atomiques Gold (4 CSV + data/output/bilan_gold.json)
# ==============================================================================
def _exporter_requete_csv_atomique(
    connexion: sqlite3.Connection,
    requete: str,
    colonnes: tuple[str, ...],
    chemin_csv: Path,
) -> dict:
    """Exécute `requete` et écrit son résultat dans `chemin_csv` de façon atomique."""
    chemin_csv.parent.mkdir(parents=True, exist_ok=True)
    lignes = connexion.execute(requete).fetchall()

    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_csv.stem}_",
        suffix=".csv",
        dir=str(chemin_csv.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f_tmp:
            ecrivain = csv.writer(f_tmp, delimiter=",")
            ecrivain.writerow(list(colonnes))
            for row in lignes:
                ecrivain.writerow([row[col] for col in colonnes])
        os.replace(chemin_temp, chemin_csv)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise

    return {
        "nb_lignes": len(lignes),
        "sha256": calculer_sha256(chemin_csv),
    }


def _ecriture_atomique_json(chemin_cible: Path, donnees: dict) -> None:
    """Écrit atomiquement un dictionnaire JSON via tempfile + os.replace."""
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


def exporter_tables_gold(
    bilan_qualite: dict,
    resume_incremental: dict | None = None,
    run_id: str | None = None,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
    dossier_gold: Path | str = DOSSIER_GOLD_DEFAUT,
    chemin_bilan_gold: Path | str = CHEMIN_BILAN_GOLD_DEFAUT,
    simuler_erreur_export: bool = False,
) -> dict:
    """
    Exporte atomiquement les quatre tables Gold (`sante_par_type.csv`,
    `alertes.csv`, `stats_journalieres.csv`, `qualite.csv`) avec un tri
    déterministe et génère `data/output/bilan_gold.json` à partir des données
    réelles de SQLite.
    """
    dossier_gold = Path(dossier_gold)
    chemin_bilan_gold = Path(chemin_bilan_gold)
    regles = charger_regles_metier(chemin_regles)

    identifiant_run = run_id or f"manuel_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"

    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_vue_silver_enrichie(connexion)
        creer_tables_gold(connexion)

        info_sante = _exporter_requete_csv_atomique(
            connexion,
            f"SELECT {', '.join(COLONNES_SANTE_PAR_TYPE)} "
            f"FROM gold_sante_par_type ORDER BY type_produit ASC",
            COLONNES_SANTE_PAR_TYPE,
            dossier_gold / "sante_par_type.csv",
        )
        info_alertes = _exporter_requete_csv_atomique(
            connexion,
            f"SELECT {', '.join(COLONNES_ALERTES)} "
            f"FROM gold_alertes ORDER BY udi ASC",
            COLONNES_ALERTES,
            dossier_gold / "alertes.csv",
        )
        if simuler_erreur_export:
            raise RuntimeError("Erreur simulée pendant l'export des fichiers Gold.")

        info_stats = _exporter_requete_csv_atomique(
            connexion,
            f"SELECT {', '.join(COLONNES_STATS_JOURNALIERES)} "
            f"FROM gold_stats_journalieres ORDER BY date_jour ASC",
            COLONNES_STATS_JOURNALIERES,
            dossier_gold / "stats_journalieres.csv",
        )
        info_qualite = _exporter_requete_csv_atomique(
            connexion,
            f"SELECT {', '.join(COLONNES_QUALITE)} "
            f"FROM gold_qualite ORDER BY date_execution ASC, run_id ASC",
            COLONNES_QUALITE,
            dossier_gold / "qualite.csv",
        )

        # Agrégation des chiffres réels depuis SQLite pour bilan_gold.json
        agg = connexion.execute(
            """
            SELECT
                COUNT(*) AS nb_releves_silver,
                COUNT(DISTINCT machine_id) AS nb_machines_silver,
                COUNT(DISTINCT type_produit) AS nb_variantes,
                COALESCE(SUM(CASE WHEN statut_sante = 'NORMAL' THEN 1 ELSE 0 END), 0) AS nb_normaux,
                COALESCE(SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END), 0) AS nb_surveiller,
                COALESCE(SUM(risque_thermique), 0) AS nb_therm,
                COALESCE(SUM(risque_puissance), 0) AS nb_puiss,
                COALESCE(SUM(risque_surcharge), 0) AS nb_surch,
                COALESCE(SUM(risque_usure), 0) AS nb_usure,
                COALESCE(SUM(panne_machine), 0) AS nb_pannes
            FROM v_silver_lectures_enrichies
            """
        ).fetchone()

        nb_machines_ref = int(
            connexion.execute("SELECT COUNT(*) FROM silver_machines").fetchone()[0]
        )
        nb_alertes_act = int(
            connexion.execute(
                "SELECT COUNT(*) FROM gold_alertes WHERE etat_alerte = 'ACTIVE'"
            ).fetchone()[0]
        )
        nb_alertes_res = int(
            connexion.execute(
                "SELECT COUNT(*) FROM gold_alertes WHERE etat_alerte = 'RESOLUE'"
            ).fetchone()[0]
        )
        ligne_qualite_courante = connexion.execute(
            "SELECT * FROM gold_qualite WHERE run_id = ?",
            (identifiant_run,),
        ).fetchone()
    finally:
        fermer_connexion(connexion)

    nb_releves = int(agg["nb_releves_silver"])
    nb_surv = int(agg["nb_surveiller"])
    taux_global = round(100.0 * nb_surv / nb_releves, 2) if nb_releves else 0.0

    resume_inc = resume_incremental or {}
    resume_q = (
        dict(ligne_qualite_courante)
        if ligne_qualite_courante is not None
        else {
            "run_id": identifiant_run,
            "taux_conformite_fichiers_pct": float(bilan_qualite["taux_conformite_pct"]),
            "nb_fichiers_analyses": int(bilan_qualite["nb_fichiers_analyses"]),
            "nb_fichiers_valides": int(bilan_qualite["nb_fichiers_valides"]),
            "nb_fichiers_invalides": int(bilan_qualite["nb_fichiers_invalides"]),
            "nb_releves_acceptes": int(bilan_qualite["nb_releves_acceptes"]),
            "nb_releves_inseres": int(resume_inc.get("nb_releves_inseres", 0)),
            "nb_releves_mis_a_jour": int(resume_inc.get("nb_releves_mis_a_jour", 0)),
        }
    )

    bilan_gold = {
        "run_id": identifiant_run,
        "date_generation": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "version_contrat": bilan_qualite["version_contrat"],
        "version_regles_metier": regles["version"],
        "nb_releves_silver": nb_releves,
        "nb_machines": nb_machines_ref or int(agg["nb_machines_silver"]),
        "nb_variantes_produit": int(agg["nb_variantes"]),
        "nb_releves_normaux": int(agg["nb_normaux"]),
        "nb_releves_a_surveiller": nb_surv,
        "taux_global_risque_pct": taux_global,
        "occurrences_risques": {
            "risque_thermique": int(agg["nb_therm"]),
            "risque_puissance": int(agg["nb_puiss"]),
            "risque_surcharge": int(agg["nb_surch"]),
            "risque_usure": int(agg["nb_usure"]),
        },
        "nb_alertes_actives": nb_alertes_act,
        "nb_alertes_resolues": nb_alertes_res,
        "nb_jours_agreges": info_stats["nb_lignes"],
        "nb_pannes_historiques": int(agg["nb_pannes"]),
        "resume_qualite_run_courant": resume_q,
        "exports_produits": {
            "sante_par_type": {
                "chemin": "data/gold/sante_par_type.csv",
                "nb_lignes": info_sante["nb_lignes"],
                "sha256": info_sante["sha256"],
            },
            "alertes": {
                "chemin": "data/gold/alertes.csv",
                "nb_lignes": info_alertes["nb_lignes"],
                "sha256": info_alertes["sha256"],
            },
            "stats_journalieres": {
                "chemin": "data/gold/stats_journalieres.csv",
                "nb_lignes": info_stats["nb_lignes"],
                "sha256": info_stats["sha256"],
            },
            "qualite": {
                "chemin": "data/gold/qualite.csv",
                "nb_lignes": info_qualite["nb_lignes"],
                "sha256": info_qualite["sha256"],
            },
        },
    }

    _ecriture_atomique_json(chemin_bilan_gold, bilan_gold)
    return bilan_gold
