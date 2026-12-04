"""
DataOps - Phase 1 : DAG `api_streaming` (streaming simulé par micro-lots).

Toutes les minutes :
  produire_lot -> lister_lots -> traiter_lot.expand (max 2 simultanés) -> resume

- produire_lot : émet le prochain lot de N relevés dans data/stream/
- lister_lots  : lots émis mais pas encore archivés (reprise naturelle)
- traiter_lot  : Dynamic Task Mapping, Landing -> Bronze (SHA-256 + métadonnées) + checkpoint
- resume       : bilan du run

Le streaming s'arrête à Bronze ; Silver est produit par le pipeline Data Engineering.
"""

from datetime import datetime, timezone

from airflow.sdk import Param, dag, task
from airflow.task.trigger_rule import TriggerRule

from scripts import streaming_lib as sl


@dag(
    dag_id="api_streaming",
    description="Streaming simulé : micro-lots -> Landing -> Bronze (DataOps)",
    schedule="* * * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={"taille_lot": Param(100, type="integer", minimum=1, maximum=1000)},
    tags=["maintenance", "dataops", "streaming", "bronze"],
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

    @task(max_active_tis_per_dagrun=2)
    def traiter_lot(entree: dict, **context) -> dict:
        res = sl.traiter_lot(entree["chemin"], run_id=context["run_id"])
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