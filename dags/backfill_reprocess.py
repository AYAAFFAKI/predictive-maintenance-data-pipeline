"""
DataOps - Phase 4 : DAGs `backfill_reprocess` et `planification_stats`.

backfill_reprocess (déclenchement manuel, formulaire de paramètres) :

    choisir_scenario ─┬─ backfill_dates       recalcule gold_stats_journalieres sur date_debut..date_fin
                      ├─ backfill_manquants   calcule seulement les jours Silver absents du Gold
                      ├─ reprocess_categorie  revalide les fichiers de la quarantaine d'une catégorie d'erreur
                      └─ reprocess_fichier    revalide un fichier (nom, joker accepté) ou un SHA-256 (préfixe)
                                   └──────────────── fin (NONE_FAILED_MIN_ONE_SUCCESS)

- Backfill idempotent : UPSERT sur `date_jour` ; relancer ne change rien.
- Reprocessing : la quarantaine n'est jamais modifiée ; le chargement Silver d'un fichier devenu
  valide reste dans `pipeline_projet` (partie Data Engineering).
- Chaque exécution écrit une ligne dans `pipeline_runs` et un bilan JSON dans data/output/.

planification_stats (planifié @hourly, créé en pause) :
    recalculer_manquants : rattrape automatiquement les jours Silver non encore calculés en Gold.
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, task
from airflow.task.trigger_rule import TriggerRule

from scripts import backfill_lib as bl
from scripts.observabilite_airflow import ajouter_observabilite

SCENARIOS = ["backfill_dates", "backfill_manquants", "reprocess_categorie", "reprocess_fichier"]
CATEGORIES = ["schema_drift", "syntaxe_json", "type_invalide", "valeurs_manquantes",
              "fichier_vide", "doublon_udi_inter_fichiers"]
DEBUT = datetime(2025, 1, 1, tzinfo=timezone.utc)


def _leger(resultat: dict) -> dict:
    """Résumé XCom : sans la liste détaillée (elle est dans le bilan JSON)."""
    return {k: v for k, v in resultat.items() if k != "resultats"}


@dag(
    dag_id="backfill_reprocess",
    description="Backfill Gold (dates, jours manquants) et reprocessing de la quarantaine (DataOps)",
    schedule=None,
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    default_args={"execution_timeout": timedelta(minutes=5)},
    params={
        "scenario": Param("backfill_dates", type="string", enum=SCENARIOS,
                          description="Scénario à exécuter"),
        "date_debut": Param("2025-01-01", type="string", format="date",
                            description="backfill_dates : première date incluse"),
        "date_fin": Param("2025-01-31", type="string", format="date",
                          description="backfill_dates : dernière date incluse"),
        "categorie": Param("schema_drift", type="string", enum=CATEGORIES,
                           description="reprocess_categorie : catégorie d'erreur à revalider"),
        "sla_duree_s": Param(120, type="integer", minimum=1, maximum=3600,
                             description="SLA : durée maximale de l'exécution (s) ; au-delà : succes_hors_sla"),
        "nom_fichier": Param(None, type=["null", "string"],
                             description="reprocess_fichier : nom exact ou joker (ex. *.csv)"),
        "sha256": Param(None, type=["null", "string"],
                        description="reprocess_fichier : SHA-256 (préfixe accepté)"),
    },
    tags=["maintenance", "dataops", "backfill", "reprocessing", "gold"],
)
def backfill_reprocess():

    @task.branch
    def choisir_scenario(**context) -> str:
        scenario = context["params"]["scenario"]
        print(f"[BACKFILL] scénario choisi : {scenario}")
        return scenario

    @task(retries=0)  # calcul déterministe : un retry ne changerait rien
    def backfill_dates(**context) -> dict:
        p = context["params"]
        res = bl.executer_et_auditer(
            context["run_id"], "backfill_reprocess",
            lambda: bl.recalculer_plage(p["date_debut"], p["date_fin"]),
            chemin_bilan=bl.CHEMIN_BILAN_BACKFILL, seuil_duree_s=context["params"]["sla_duree_s"],
        )
        print(f"[BACKFILL] {res['date_debut']} -> {res['date_fin']} | avant={res['avant']} | apres={res['apres']}")
        return _leger(res)

    @task(retries=0)
    def backfill_manquants(**context) -> dict:
        res = bl.executer_et_auditer(
            context["run_id"], "backfill_reprocess", bl.recalculer_jours_manquants,
            chemin_bilan=bl.CHEMIN_BILAN_BACKFILL, seuil_duree_s=context["params"]["sla_duree_s"],
        )
        print(f"[BACKFILL] {res['nb_jours_manquants']} jour(s) manquant(s) | avant={res['avant']} | apres={res['apres']}")
        return _leger(res)

    @task(retries=0)
    def reprocess_categorie(**context) -> dict:
        categorie = context["params"]["categorie"]
        res = bl.executer_et_auditer(
            context["run_id"], "backfill_reprocess",
            lambda: bl.retraiter_quarantaine(categorie=categorie, scenario="reprocess_categorie"),
            chemin_bilan=bl.CHEMIN_BILAN_REPROCESSING, seuil_duree_s=context["params"]["sla_duree_s"],
        )
        print(f"[REPROCESS] categorie={categorie} | selectionnes={res['nb_selectionnes']} | "
              f"devenus valides={res['devenu_valide']} | toujours invalides={res['toujours_invalide']}")
        return _leger(res)

    @task(retries=0)
    def reprocess_fichier(**context) -> dict:
        p = context["params"]
        res = bl.executer_et_auditer(
            context["run_id"], "backfill_reprocess",
            lambda: bl.retraiter_quarantaine(nom_fichier=p["nom_fichier"], sha256=p["sha256"],
                                             scenario="reprocess_fichier"),
            chemin_bilan=bl.CHEMIN_BILAN_REPROCESSING, seuil_duree_s=context["params"]["sla_duree_s"],
        )
        print(f"[REPROCESS] nom={p['nom_fichier']} sha256={p['sha256']} | selectionnes={res['nb_selectionnes']} | "
              f"devenus valides={res['devenu_valide']} | toujours invalides={res['toujours_invalide']}")
        return _leger(res)

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def fin(**context) -> str:
        scenario = context["params"]["scenario"]
        bilan = bl.CHEMIN_BILAN_BACKFILL if scenario.startswith("backfill") else bl.CHEMIN_BILAN_REPROCESSING
        print(f"[BACKFILL] terminé : {scenario} | bilan : {bilan} | audit : table pipeline_runs")
        return scenario

    branche = choisir_scenario()
    taches = [backfill_dates(), backfill_manquants(), reprocess_categorie(), reprocess_fichier()]
    branche >> taches
    t_fin = fin()
    taches >> t_fin
    ajouter_observabilite([t_fin], audit=False)  # l'audit et le SLA sont écrits par executer_et_auditer


@dag(
    dag_id="planification_stats",
    description="Rattrapage horaire des statistiques journalières Gold manquantes (DataOps)",
    schedule="@hourly",
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={"sla_duree_s": Param(300, type="integer", minimum=1, maximum=3600,
                                 description="SLA : durée maximale d'un run (s) ; au-delà : succes_hors_sla")},
    dagrun_timeout=timedelta(minutes=10),
    default_args={"execution_timeout": timedelta(minutes=5)},
    tags=["maintenance", "dataops", "planification", "gold"],
)
def planification_stats():

    @task
    def recalculer_manquants(**context) -> dict:
        res = bl.executer_et_auditer(
            context["run_id"], "planification_stats", bl.recalculer_jours_manquants,
            seuil_duree_s=context["params"]["sla_duree_s"],
        )
        print(f"[PLANIF] {res['nb_jours_manquants']} jour(s) rattrapé(s) | gold={res['apres']}")
        return _leger(res)

    ajouter_observabilite([recalculer_manquants()], audit=False)


backfill_reprocess()
planification_stats()