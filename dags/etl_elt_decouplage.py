"""
Phase 5 - Bloc 8 : DAG de démonstration `etl_elt_decouplage`.

Démontre de façon indépendante et reproductible les approches ETL et ELT ainsi
que le découplage entre ingestion (manifeste Bronze persistant) et traitement,
sur la base SQLite dédiée `data/db/demo_etl_elt.db` sans modifier `projet.db`.
"""

from datetime import datetime, timezone

from airflow.sdk import dag, task

from scripts.observabilite_airflow import ajouter_observabilite
from scripts.comparaison_etl_elt import (
    CHEMIN_COMPARAISON_CSV_DEFAUT,
    CHEMIN_COMPARAISON_JSON_DEFAUT,
    comparer_etl_elt,
    exporter_bilan_comparaison,
)
from scripts.etl_elt_commun import (
    CHEMIN_DEMO_BD_DEFAUT,
    CHEMIN_MANIFESTE_VALIDE_DEFAUT,
    RACINE_PROJET,
    preparer_entree_commune as executer_entree_commune,
)
from scripts.pipeline_elt import (
    charger_brut_elt as executer_charge_brut_elt,
    extraire_elt as executer_extract_elt,
    transformer_elt_sql as executer_transform_elt_sql,
)
from scripts.pipeline_etl import (
    charger_etl as executer_charge_etl,
    extraire_etl as executer_extract_etl,
    transformer_etl as executer_transform_etl,
)


@dag(
    dag_id="etl_elt_decouplage",
    description="Démonstration comparative ETL vs ELT et découplage sur manifeste Bronze",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["demonstration", "etl", "elt", "decouplage"],
)
def etl_elt_decouplage():
    """Définition du DAG de démonstration ETL / ELT et découplage."""

    @task
    def debut(**context) -> dict:
        """Initialise l'exécution de démonstration."""
        horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")
        run_id = context.get("run_id") or "manuel"
        print(f"[DEMO-ETL-ELT] Démarrage run_id={run_id} à {horodatage}")
        return {"run_id": run_id, "demarrage_utc": horodatage}

    @task
    def preparer_entree_commune(info_debut: dict) -> dict:
        """
        Vérifie `manifeste_valides.json` (version, chemins Bronze, SHA-256,
        statuts, comptes) et fige un instantané immuable commun pour ETL et ELT.
        """
        entree = executer_entree_commune(
            chemin_manifeste=CHEMIN_MANIFESTE_VALIDE_DEFAUT,
            dossier_racine=RACINE_PROJET,
            run_id=info_debut["run_id"],
        )
        print(
            f"[ENTREE-COMMUNE] fichiers={entree['nb_fichiers']}, "
            f"releves={entree['total_releves']}, sha256={entree['sha256_instantane'][:12]}..."
        )
        return entree

    @task
    def extraire_etl(info_entree: dict) -> dict:
        """ETL (1/3 - Extract) : lit les 6 archives Bronze depuis l'instantané commun."""
        res = executer_extract_etl(info_entree=info_entree, dossier_racine=RACINE_PROJET)
        print(
            f"[ETL-EXTRACT] releves={res['nb_releves_extraits']}, "
            f"duree={res['duree_extraction_etl_s']}s"
        )
        return res

    @task
    def transformer_etl(info_extrait: dict) -> dict:
        """ETL (2/3 - Transform Python) : typage, dates et risques avant SQLite."""
        res = executer_transform_etl(info_extrait=info_extrait, dossier_racine=RACINE_PROJET)
        print(
            f"[ETL-TRANSFORM] releves={res['nb_releves_transformes']}, "
            f"doublons={res['nb_doublons']}, duree={res['duree_transformation_etl_s']}s"
        )
        return res

    @task
    def charger_etl(info_transforme: dict) -> dict:
        """ETL (3/3 - Load SQLite) : charge `etl_lectures` dans `demo_etl_elt.db`."""
        res = executer_charge_etl(
            info_transforme=info_transforme,
            chemin_demo_bd=CHEMIN_DEMO_BD_DEFAUT,
            dossier_racine=RACINE_PROJET,
        )
        print(
            f"[ETL-LOAD] total={res['nb_total_etl_lectures']}, "
            f"insertions={res['insertions_etl']}, ignores={res['identiques_ignores_etl']}, "
            f"duree={res['duree_chargement_etl_s']}s"
        )
        return res

    @task
    def extraire_elt(_resume_etl: dict, **context) -> dict:
        """
        ELT (1/3 - Extract) : lit indépendamment les 6 archives Bronze depuis
        le même instantané commun (sans utiliser les sorties ETL).
        """
        info_entree = context["ti"].xcom_pull(task_ids="preparer_entree_commune")
        res = executer_extract_elt(info_entree=info_entree, dossier_racine=RACINE_PROJET)
        print(
            f"[ELT-EXTRACT] releves={res['nb_releves_extraits']}, "
            f"duree={res['duree_extraction_elt_s']}s"
        )
        return res

    @task
    def charger_brut_elt(info_extrait: dict) -> dict:
        """ELT (2/3 - Load brut) : insère les relevés non transformés dans `elt_brut`."""
        res = executer_charge_brut_elt(
            info_extrait=info_extrait,
            chemin_demo_bd=CHEMIN_DEMO_BD_DEFAUT,
            dossier_racine=RACINE_PROJET,
        )
        print(
            f"[ELT-LOAD-BRUT] total_brut={res['nb_total_elt_brut']}, "
            f"insertions={res['insertions_brut']}, deja_presents={res['deja_presents_brut']}, "
            f"duree={res['duree_chargement_brut_elt_s']}s"
        )
        return res

    @task
    def transformer_elt_sql(info_brut: dict) -> dict:
        """ELT (3/3 - Transform SQL) : CAST/TRIM/CASE WHEN dans SQLite vers `elt_lectures`."""
        res = executer_transform_elt_sql(
            info_brut=info_brut,
            chemin_demo_bd=CHEMIN_DEMO_BD_DEFAUT,
        )
        print(
            f"[ELT-TRANSFORM-SQL] total={res['nb_total_elt_lectures']}, "
            f"duree={res['duree_transformation_sql_elt_s']}s"
        )
        return res

    @task
    def comparer_resultats(resume_elt: dict, **context) -> dict:
        """Compare `etl_lectures`, `elt_lectures` et (en lecture seule) `silver_lectures`."""
        ti = context["ti"]
        info_entree = ti.xcom_pull(task_ids="preparer_entree_commune")
        resume_etl = ti.xcom_pull(task_ids="charger_etl")
        comp = comparer_etl_elt(
            info_entree=info_entree,
            resume_etl=resume_etl,
            resume_elt=resume_elt,
            chemin_demo_bd=CHEMIN_DEMO_BD_DEFAUT,
        )
        assert comp["nb_differences_detectees"] == 0, (
            f"Divergences ETL/ELT détectées : {comp['echantillon_differences']}"
        )
        print(
            f"[COMPARAISON] statut={comp['statut_comparaison']}, "
            f"etl={comp['nb_releves_etl']}, elt={comp['nb_releves_elt']}, "
            f"diffs={comp['nb_differences_detectees']}"
        )
        return comp

    @task
    def exporter_bilan(resultat_comparaison: dict) -> dict:
        """Exporte atomiquement `comparaison_etl_elt.json` et `comparaison_etl_elt.csv`."""
        res = exporter_bilan_comparaison(
            resultat_comparaison,
            chemin_json=CHEMIN_COMPARAISON_JSON_DEFAUT,
            chemin_csv=CHEMIN_COMPARAISON_CSV_DEFAUT,
        )
        print(
            f"[EXPORT-COMPARAISON] json={CHEMIN_COMPARAISON_JSON_DEFAUT}, "
            f"csv={CHEMIN_COMPARAISON_CSV_DEFAUT}"
        )
        return {
            "statut_comparaison": res["statut_comparaison"],
            "nb_differences_detectees": res["nb_differences_detectees"],
        }

    @task
    def fin(resume_export: dict) -> str:
        """Confirme la fin de la démonstration ETL/ELT et découplage."""
        msg = (
            f"Démonstration ETL/ELT terminée : statut={resume_export['statut_comparaison']}, "
            f"differences={resume_export['nb_differences_detectees']}."
        )
        print(msg)
        return msg

    t_debut = debut()
    t_entree = preparer_entree_commune(t_debut)
    t_ext_etl = extraire_etl(t_entree)
    t_tr_etl = transformer_etl(t_ext_etl)
    t_load_etl = charger_etl(t_tr_etl)

    t_ext_elt = extraire_elt(t_load_etl)
    t_load_elt = charger_brut_elt(t_ext_elt)
    t_tr_elt = transformer_elt_sql(t_load_elt)

    t_comp = comparer_resultats(t_tr_elt)
    t_exp = exporter_bilan(t_comp)
    t_fin = fin(t_exp)

    # DataOps Phase 5 : alerte d'échec (ONE_FAILED) + contrôle SLA/audit (NONE_FAILED_MIN_ONE_SUCCESS)
    ajouter_observabilite([t_fin], seuil_duree_s=300)


etl_elt_decouplage()