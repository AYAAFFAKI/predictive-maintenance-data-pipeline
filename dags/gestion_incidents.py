"""
DataOps - Phase 3 : DAG `gestion_incidents` (crash simulé et reprise depuis le checkpoint).

  etat_avant -> emettre_lots -> traiter_jusqu_a_la_panne  (échoue volontairement)
                                         \\-> reprendre_apres_panne (trigger_rule=all_done)
                                                  -> verifier_et_rapport

- La tâche en panne n'a PAS de retry (retries=0) : on veut voir l'incident puis la reprise.
- `reprendre_apres_panne` s'exécute malgré l'échec amont (TriggerRule.ALL_DONE) et ne traite que
  les lots absents du checkpoint.
- `verifier_et_rapport` écrit aussi la ligne d'audit (`pipeline_runs`) et un événement JSON.
- `verifier_et_rapport` prouve par les chiffres : aucun lot perdu, aucun doublon, SHA-256 cohérents,
  et écrit data/output/rapport_incident.json (état avant / après).

Prérequis : mettre `api_streaming` en pause pendant la démonstration (même flux, même checkpoint).
"""

from datetime import datetime, timezone

from airflow.sdk import Param, dag, task
from airflow.task.trigger_rule import TriggerRule

from scripts import incident_lib as il
from scripts import observabilite_lib as ol
from scripts.dataops_lib import journaliser, obtenir_logger

log = obtenir_logger("gestion_incidents")


@dag(
    dag_id="gestion_incidents",
    description="Crash simulé en plein streaming et reprise depuis le checkpoint (DataOps)",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={
        "nb_lots": Param(5, type="integer", minimum=2, maximum=20),
        "taille_lot": Param(50, type="integer", minimum=1, maximum=500),
        "panne_apres": Param(2, type="integer", minimum=0, maximum=19,
                             description="Nb de lots complets avant le crash"),
    },
    tags=["maintenance", "dataops", "incident", "checkpoint"],
)
def gestion_incidents():

    @task
    def etat_avant() -> dict:
        etat = il.etat_flux()
        print(f"[INCIDENT] AVANT : {etat}")
        return etat

    @task
    def emettre_lots(_avant: dict, **context) -> list[dict]:
        p = context["params"]
        lots = il.produire_n_lots(int(p["nb_lots"]), int(p["taille_lot"]))
        print(f"[INCIDENT] {len(lots)} lot(s) émis : {[l['lot_id'] for l in lots]}")
        return lots

    @task(retries=0)
    def traiter_jusqu_a_la_panne(lots: list[dict], **context) -> list[dict]:
        panne_apres = int(context["params"]["panne_apres"])
        print(f"[INCIDENT] traitement de {len(lots)} lots, crash prévu après {panne_apres}")
        return il.traiter_jusqu_a_panne(lots, panne_apres, run_id=context["run_id"])

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def reprendre_apres_panne(**context) -> dict:
        res = il.reprendre(run_id=context["run_id"])
        print(f"[INCIDENT] REPRISE : {res}")
        return res

    @task
    def verifier_et_rapport(avant: dict, lots: list[dict], reprise: dict, **context) -> dict:
        apres = il.etat_flux()
        verification = il.verifier_coherence(lots)
        rapport = {
            "run_id": context["run_id"],
            "parametres": dict(context["params"]),
            "avant": avant,
            "reprise": reprise,
            "apres": apres,
            "verification": verification,
        }
        chemin = il.ecrire_rapport(rapport)
        print(f"[INCIDENT] rapport : {chemin}\n[INCIDENT] verification : {verification}")
        statut = ol.STATUT_SUCCES if verification["ok"] else ol.STATUT_ECHEC
        ol.auditer_run(context["run_id"], "gestion_incidents", context["dag_run"].start_date, statut,
                       apres["nb_lignes_checkpoint"], {"avant": avant, "apres": apres, "verification": verification})
        journaliser(log, "rapport incident", run_id=context["run_id"], statut=statut,
                    nb_lots_repris=reprise["nb_lots_repris"], nb_lignes_checkpoint=apres["nb_lignes_checkpoint"],
                    anomalies=verification["anomalies"])
        if not verification["ok"]:
            raise RuntimeError(f"Incohérences après reprise : {verification['anomalies']}")
        return rapport

    avant = etat_avant()
    lots = emettre_lots(avant)
    panne = traiter_jusqu_a_la_panne(lots)
    reprise = reprendre_apres_panne()
    panne >> reprise
    verifier_et_rapport(avant, lots, reprise)


gestion_incidents()