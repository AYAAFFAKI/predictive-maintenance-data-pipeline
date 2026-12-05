"""
DataOps - Phase 5 : pont Airflow pour ajouter l'observabilité à un DAG existant, en 2 lignes.

    from scripts.observabilite_airflow import ajouter_observabilite
    ...
    ajouter_observabilite([t_fin], seuil_duree_s=600)      # à la fin de la fonction du DAG

Ajoute au DAG deux tâches branchées après les tâches finales données :
  - controle_sla_et_audit (NONE_FAILED_MIN_ONE_SUCCESS) : tourne seulement si tout a réussi ;
    compare la durée du run au seuil et écrit `pipeline_runs` (succes | succes_hors_sla) ;
  - alerter_echec (ONE_FAILED) : tourne seulement si une tâche a échoué ; journal JSON d'alerte
    et ligne `pipeline_runs` en `echec`. Le run est alors marqué en échec par Airflow.

audit=False : n'ajoute que l'alerte (journal JSON), pour les DAGs qui écrivent déjà leur audit
eux-mêmes (backfill_reprocess, planification_stats).
Les tâches finales sont passées explicitement : pas de magie, uniquement l'API publique d'Airflow.
"""

import logging

from airflow.sdk import task
from airflow.task.trigger_rule import TriggerRule

from scripts import observabilite_lib as ol
from scripts.dataops_lib import journaliser, obtenir_logger

log = obtenir_logger("observabilite")


def ajouter_observabilite(taches_finales, seuil_duree_s: int = 600, audit: bool = True) -> None:
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS, retries=0)
    def controle_sla_et_audit(**context) -> dict:
        dag_id, debut = context["dag"].dag_id, context["dag_run"].start_date
        sla = ol.evaluer_sla(ol.duree_depuis(debut), seuil_duree_s)
        statut = ol.STATUT_SUCCES if sla["respecte"] else ol.STATUT_HORS_SLA
        ol.auditer_run(context["run_id"], dag_id, debut, statut, None, {"sla": sla})
        journaliser(log, "controle SLA", logging.INFO if sla["respecte"] else logging.WARNING,
                    dag_id=dag_id, run_id=context["run_id"], statut=statut, **sla)
        return {"statut": statut, "sla": sla}

    @task(trigger_rule=TriggerRule.ONE_FAILED, retries=0)
    def alerter_echec(**context) -> dict:
        dag_id, debut = context["dag"].dag_id, context["dag_run"].start_date
        alerte = ol.construire_alerte(dag_id, context["run_id"], debut)
        journaliser(log, "alerte echec pipeline", logging.ERROR, **alerte)
        envoi = ol.envoyer_vers_n8n(alerte)
        journaliser(log, "envoi alerte n8n", logging.INFO if envoi["envoye"] else logging.WARNING,
                    dag_id=dag_id, run_id=context["run_id"], **envoi)
        if audit:
            ol.auditer_run(context["run_id"], dag_id, debut, ol.STATUT_ECHEC, None, alerte)
        return {**alerte, "n8n": envoi}

    alerte = alerter_echec()
    suivants = [alerte] + ([controle_sla_et_audit()] if audit else [])
    for finale in taches_finales:
        finale >> suivants