"""
DataOps - Phases 1 et 2 : DAG `api_streaming` (streaming simulé par micro-lots).

Toutes les minutes :
  produire_lot -> lister_lots -> traiter_lot.expand (max 2 simultanés) -> resume

- produire_lot : émet le prochain lot de N relevés dans data/stream/
- lister_lots  : lots émis mais pas encore archivés (reprise naturelle)
- traiter_lot  : Dynamic Task Mapping, Landing -> Bronze (SHA-256 + métadonnées) + checkpoint
- resume       : bilan du run

Résilience (Phase 2) :
- Retry : 3 nouvelles tentatives, délai croissant (5 s, 10 s, 20 s...) ;
- Timeout : 60 s par tâche (30 s pour traiter_lot) et 5 min pour le DAG run ;
- pannes injectables au lancement manuel : params `echecs_avant_succes` et `latence_s`.

Le streaming s'arrête à Bronze ; Silver est produit par le pipeline Data Engineering.
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, task
from airflow.task.trigger_rule import TriggerRule

from scripts import streaming_lib as sl
from scripts.dataops_lib import journaliser, obtenir_logger

log = obtenir_logger("api_streaming")


def _contexte(context) -> dict:
    ti = context.get("task_instance") or context.get("ti")
    return {
        "dag_id": getattr(ti, "dag_id", None),
        "task_id": getattr(ti, "task_id", None),
        "map_index": getattr(ti, "map_index", None),
        "tentative": getattr(ti, "try_number", None),
        "erreur": str(context.get("exception")),
    }


def journaliser_retry(context) -> None:
    journaliser(log, "tache en retry", **_contexte(context))


def journaliser_echec(context) -> None:
    journaliser(log, "echec definitif", **_contexte(context))


ARGS_RESILIENCE = {
    "retries": 3,
    "retry_delay": timedelta(seconds=5),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(seconds=60),
    "execution_timeout": timedelta(seconds=60),
    "on_retry_callback": journaliser_retry,
    "on_failure_callback": journaliser_echec,
}


@dag(
    dag_id="api_streaming",
    description="Streaming simulé : micro-lots -> Landing -> Bronze (DataOps)",
    schedule="* * * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    dagrun_timeout=timedelta(minutes=5),
    default_args=ARGS_RESILIENCE,
    params={
        "taille_lot": Param(100, type="integer", minimum=1, maximum=1000),
        "echecs_avant_succes": Param(0, type="integer", minimum=0, maximum=5,
                                     description="Nb de tentatives qui échouent avant le succès (démo Retry)"),
        "latence_s": Param(0, type="integer", minimum=0, maximum=300,
                           description="Latence injectée en secondes (démo Timeout si > 30)"),
    },
    tags=["maintenance", "dataops", "streaming", "bronze", "resilience"],
)
def api_streaming():

    @task
    def produire_lot(**context) -> dict:
        res = sl.produire_lot(taille_lot=int(context["params"]["taille_lot"]))
        print(f"[STREAM] production : {res}")
        return res

    @task
    def lister_lots(_production: dict) -> list[dict]:
        lots = sl.lister_lots()
        print(f"[STREAM] {len(lots)} lot(s) à traiter")
        return lots

    @task(max_active_tis_per_dagrun=2, execution_timeout=timedelta(seconds=30))
    def traiter_lot(entree: dict, **context) -> dict:
        params = context["params"]
        tentative = int(getattr(context["ti"], "try_number", 1) or 1)
        print(f"[STREAM] {entree['lot_id']} | tentative {tentative}")

        def panne():
            sl.injecter_panne(
                tentative,
                echecs_avant_succes=int(params["echecs_avant_succes"]),
                latence_s=int(params["latence_s"]),
            )

        res = sl.traiter_lot(entree["chemin"], run_id=context["run_id"], avant_checkpoint=panne)
        print(f"[STREAM] {res['lot_id']} | statut={res['statut']} | lignes={res['nb_lignes']}")
        return res

    @task(trigger_rule=TriggerRule.NONE_FAILED)
    def resume(production: dict, resultats: list[dict]) -> dict:
        bilan = sl.resumer(production, list(resultats or []))
        print(f"[STREAM] bilan : {bilan}")
        return bilan

    production = produire_lot()
    lots = lister_lots(production)
    resultats = traiter_lot.expand(entree=lots)
    resume(production, resultats)


api_streaming()