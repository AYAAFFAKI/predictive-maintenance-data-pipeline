"""
DataOps - Phases 1, 2 et 5 : DAG `api_streaming` (streaming simulé par micro-lots).

Toutes les minutes :
  produire_lot -> lister_lots -> traiter_lot.expand (max 2 simultanés) -> resume
                                                                            |-> controle_sla_et_audit  (NONE_FAILED_MIN_ONE_SUCCESS)
                                                                            |-> alerter_echec         (ONE_FAILED)
                                                                            `-> nettoyer              (ALL_DONE)

- produire_lot : émet le prochain lot de N relevés dans data/stream/
- lister_lots  : lots émis mais pas encore archivés (reprise naturelle)
- traiter_lot  : Dynamic Task Mapping, Landing -> Bronze (SHA-256 + métadonnées) + checkpoint
- resume       : bilan du run

Résilience (Phase 2) :
- Retry : 3 nouvelles tentatives, délai croissant (5 s, 10 s, 20 s...) ;
- Timeout : 60 s par tâche (30 s pour traiter_lot) et 5 min pour le DAG run ;
- pannes injectables au lancement manuel : params `echecs_avant_succes` et `latence_s`.

Observabilité (Phase 5) :
- Trigger Rules : `controle_sla_et_audit` ne tourne que si tout a réussi ; `alerter_echec` ne tourne
  que si une tâche a échoué (le run est alors marqué en échec) ; `nettoyer` tourne toujours ;
- SLA (params `sla_duree_s`, `sla_fraicheur_s`) : un dépassement donne le statut `succes_hors_sla`,
  sans faire échouer le run ;
- Audit : une ligne par run dans `pipeline_runs` ; journal JSON structuré (une ligne par événement).

Le streaming s'arrête à Bronze ; Silver est produit par le pipeline Data Engineering.
"""

import logging
from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, task
from airflow.task.trigger_rule import TriggerRule

from scripts import observabilite_lib as ol
from scripts import streaming_lib as sl
from scripts.dataops_lib import (
    DOSSIER_BRONZE_STREAM,
    DOSSIER_LANDING_STREAM,
    journaliser,
    obtenir_logger,
)

DAG_ID = "api_streaming"
log = obtenir_logger(DAG_ID)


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
    dag_id=DAG_ID,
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
        "sla_duree_s": Param(60, type="integer", minimum=1, maximum=3600,
                             description="SLA : durée maximale d'un run (s). Baisser pour démontrer un dépassement"),
        "sla_fraicheur_s": Param(180, type="integer", minimum=1, maximum=3600,
                                 description="SLA : âge maximal du dernier lot checkpointé (s)"),
    },
    tags=["maintenance", "dataops", "streaming", "bronze", "resilience"],
)
def api_streaming():

    @task
    def produire_lot(**context) -> dict:
        res = sl.produire_lot(taille_lot=int(context["params"]["taille_lot"]))
        journaliser(log, "lot produit", run_id=context["run_id"], **res)
        return res

    @task
    def lister_lots(_production: dict) -> list[dict]:
        lots = sl.lister_lots()
        journaliser(log, "lots a traiter", nb_lots=len(lots))
        return lots

    @task(max_active_tis_per_dagrun=2, execution_timeout=timedelta(seconds=30))
    def traiter_lot(entree: dict, **context) -> dict:
        params = context["params"]
        tentative = int(getattr(context["ti"], "try_number", 1) or 1)
        journaliser(log, "traitement du lot", lot_id=entree["lot_id"], tentative=tentative)

        def panne():
            sl.injecter_panne(
                tentative,
                echecs_avant_succes=int(params["echecs_avant_succes"]),
                latence_s=int(params["latence_s"]),
            )

        res = sl.traiter_lot(entree["chemin"], run_id=context["run_id"], avant_checkpoint=panne)
        journaliser(log, "lot traite", lot_id=res["lot_id"], statut=res["statut"],
                    nb_lignes=res["nb_lignes"], tentative=tentative)
        return res

    @task(trigger_rule=TriggerRule.NONE_FAILED)
    def resume(production: dict, resultats: list[dict], **context) -> dict:
        bilan = sl.resumer(production, list(resultats or []))
        journaliser(log, "bilan du run", run_id=context["run_id"], **bilan)
        return bilan

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS, retries=0)
    def controle_sla_et_audit(production: dict, bilan: dict, **context) -> dict:
        """Tourne seulement si tout a réussi : contrôle le SLA puis écrit la ligne d'audit."""
        p = context["params"]
        debut = context["dag_run"].start_date
        # flux épuisé : plus de nouveau lot, la fraîcheur n'a plus de sens
        fraicheur = None if production.get("statut") == "epuise" else ol.fraicheur_flux_s()
        sla = ol.evaluer_sla(ol.duree_depuis(debut), p["sla_duree_s"], fraicheur, p["sla_fraicheur_s"])
        statut = ol.STATUT_SUCCES if sla["respecte"] else ol.STATUT_HORS_SLA
        ol.auditer_run(context["run_id"], DAG_ID, debut, statut, bilan["nb_lignes_traitees"],
                       {"sla": sla, "bilan": bilan})
        journaliser(log, "controle SLA", logging.INFO if sla["respecte"] else logging.WARNING,
                    run_id=context["run_id"], statut=statut, **sla)
        return {"statut": statut, "sla": sla}

    @task(trigger_rule=TriggerRule.ONE_FAILED, retries=0)
    def alerter_echec(**context) -> dict:
        """Tourne seulement si une tâche a échoué : alerte JSON + ligne d'audit en échec."""
        debut = context["dag_run"].start_date
        alerte = ol.construire_alerte(DAG_ID, context["run_id"], debut, params=dict(context["params"]))
        journaliser(log, "alerte echec pipeline", logging.ERROR, **alerte)
        envoi = ol.envoyer_vers_n8n(alerte)
        journaliser(log, "envoi alerte n8n", logging.INFO if envoi["envoye"] else logging.WARNING,
                    run_id=context["run_id"], **envoi)
        ol.auditer_run(context["run_id"], DAG_ID, debut, ol.STATUT_ECHEC, None, alerte)
        return {**alerte, "n8n": envoi}

    @task(trigger_rule=TriggerRule.ALL_DONE, retries=0)
    def nettoyer() -> dict:
        """Tourne toujours : supprime les fichiers temporaires orphelins (crash en pleine écriture)."""
        res = ol.nettoyer_temporaires([sl.DOSSIER_EMISSION_STREAM, DOSSIER_LANDING_STREAM, DOSSIER_BRONZE_STREAM])
        journaliser(log, "nettoyage", **res)
        return res

    production = produire_lot()
    lots = lister_lots(production)
    resultats = traiter_lot.expand(entree=lots)
    bilan = resume(production, resultats)
    controle_sla_et_audit(production, bilan)
    bilan >> [alerter_echec(), nettoyer()]


api_streaming()