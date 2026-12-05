"""
DataOps - Phase 5 : observabilité (audit, SLA, nettoyage, alerte), sans dépendance Airflow.

- Audit    : une ligne par exécution dans `pipeline_runs` (succes / succes_hors_sla / echec).
- SLA      : Airflow 3 n'a plus `sla=` (le paramètre est accepté mais ne fait qu'émettre un
             avertissement). Le contrôle est donc fait ici, dans une tâche finale, avec deux seuils
             configurables : durée du run et fraîcheur du flux (âge du dernier checkpoint).
             Un dépassement de SLA n'est pas un échec : le statut devient `succes_hors_sla`.
- Nettoyage: suppression des fichiers temporaires orphelins laissés par un crash en pleine écriture.
- Alerte   : construit le message d'échec (journal JSON). L'envoi vers n8n est ajouté en Phase 6.
"""

import os
from datetime import datetime, timezone
from pathlib import Path

from scripts.backfill_lib import enregistrer_run
from scripts.base_donnees import CHEMIN_BD_DEFAUT, ouvrir_connexion
from scripts.dataops_lib import FLUX_ID_STREAM, creer_tables_dataops, maintenant_utc

STATUT_SUCCES = "succes"
STATUT_HORS_SLA = "succes_hors_sla"
STATUT_ECHEC = "echec"


def _en_datetime(valeur) -> datetime:
    if isinstance(valeur, datetime):
        dt = valeur
    else:
        dt = datetime.fromisoformat(str(valeur))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def duree_depuis(debut, maintenant: datetime | None = None) -> float:
    """Secondes écoulées depuis `debut` (datetime ou ISO-8601)."""
    fin = maintenant or datetime.now(timezone.utc)
    return max((fin - _en_datetime(debut)).total_seconds(), 0.0)


# ------------------------------------------------------------------------------
# SLA
# ------------------------------------------------------------------------------
def fraicheur_flux_s(chemin_bd=CHEMIN_BD_DEFAUT, maintenant: datetime | None = None) -> float | None:
    """Âge en secondes du dernier lot checkpointé (None si aucun lot)."""
    cx = ouvrir_connexion(chemin_bd)
    try:
        creer_tables_dataops(cx)
        derniere = cx.execute(
            "SELECT MAX(date_traitement) AS d FROM checkpoint_stream WHERE flux_id = ?",
            (FLUX_ID_STREAM,),
        ).fetchone()["d"]
    finally:
        cx.close()
    return None if derniere is None else duree_depuis(derniere, maintenant)


def evaluer_sla(duree_s: float, seuil_duree_s: float,
                fraicheur_s: float | None = None, seuil_fraicheur_s: float | None = None) -> dict:
    """Compare durée et fraîcheur à leurs seuils. fraicheur_s=None : critère ignoré (flux terminé)."""
    depassements = []
    if duree_s > seuil_duree_s:
        depassements.append(f"duree {duree_s:.1f}s > {seuil_duree_s:.0f}s")
    if fraicheur_s is not None and seuil_fraicheur_s is not None and fraicheur_s > seuil_fraicheur_s:
        depassements.append(f"fraicheur {fraicheur_s:.1f}s > {seuil_fraicheur_s:.0f}s")
    return {
        "respecte": not depassements,
        "duree_s": round(duree_s, 2), "seuil_duree_s": seuil_duree_s,
        "fraicheur_s": None if fraicheur_s is None else round(fraicheur_s, 2),
        "seuil_fraicheur_s": seuil_fraicheur_s,
        "depassements": depassements,
    }


# ------------------------------------------------------------------------------
# Audit
# ------------------------------------------------------------------------------
def auditer_run(run_id: str, dag_id: str, debut, statut: str, nb_lignes: int | None = None,
                details: dict | None = None, chemin_bd=CHEMIN_BD_DEFAUT,
                maintenant: datetime | None = None) -> dict:
    """Écrit la ligne `pipeline_runs` de l'exécution (UPSERT : un re-run met à jour la ligne)."""
    duree = duree_depuis(debut, maintenant)
    debut_iso = _en_datetime(debut).isoformat(timespec="seconds")
    enregistrer_run(chemin_bd, run_id, dag_id, debut_iso, statut, duree, nb_lignes, details)
    return {"run_id": run_id, "dag_id": dag_id, "statut": statut, "duree_s": round(duree, 2)}


# ------------------------------------------------------------------------------
# Nettoyage
# ------------------------------------------------------------------------------
def _est_temporaire(nom: str) -> bool:
    return nom.endswith(".tmp") or nom.startswith(".tmp_")


def nettoyer_temporaires(dossiers, age_min_s: float = 600, maintenant: float | None = None) -> dict:
    """Supprime les fichiers temporaires plus vieux que `age_min_s` (ceux d'une écriture en cours restent)."""
    limite = (maintenant if maintenant is not None else datetime.now(timezone.utc).timestamp()) - age_min_s
    supprimes = []
    for dossier in dossiers:
        dossier = Path(dossier)
        if not dossier.is_dir():
            continue
        for chemin in dossier.rglob("*"):
            if chemin.is_file() and _est_temporaire(chemin.name) and chemin.stat().st_mtime <= limite:
                chemin.unlink()
                supprimes.append(chemin.name)
    return {"nb_supprimes": len(supprimes), "fichiers": sorted(supprimes)}


# ------------------------------------------------------------------------------
# Alerte
# ------------------------------------------------------------------------------
def construire_alerte(dag_id: str, run_id: str, debut=None, **infos) -> dict:
    """Message d'alerte d'échec (sera envoyé à n8n en Phase 6)."""
    return {
        "type": "echec_pipeline", "severite": "ERROR", "dag_id": dag_id, "run_id": run_id,
        "date_alerte": maintenant_utc(),
        "duree_s": None if debut is None else round(duree_depuis(debut), 2),
        **infos,
    }