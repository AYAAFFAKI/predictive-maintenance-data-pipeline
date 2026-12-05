"""
DataOps - Phase 5 : observabilité (audit, SLA, nettoyage, alerte), sans dépendance Airflow.

- Audit    : une ligne par exécution dans `pipeline_runs` (succes / succes_hors_sla / echec).
- SLA      : Airflow 3 n'a plus `sla=` (le paramètre est accepté mais ne fait qu'émettre un
             avertissement). Le contrôle est donc fait ici, dans une tâche finale, avec deux seuils
             configurables : durée du run et fraîcheur du flux (âge du dernier checkpoint).
             Un dépassement de SLA n'est pas un échec : le statut devient `succes_hors_sla`.
- Nettoyage: suppression des fichiers temporaires orphelins laissés par un crash en pleine écriture.
- Alerte   : construit le message d'échec (journal JSON) et l'envoie à n8n par webhook (Phase 6b).
             L'envoi ne fait jamais échouer la tâche : si n8n est arrêté, on journalise et on continue.
"""

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from scripts.backfill_lib import enregistrer_run
from scripts.base_donnees import CHEMIN_BD_DEFAUT, ouvrir_connexion
from scripts.dataops_lib import FLUX_ID_STREAM, creer_tables_dataops, maintenant_utc

STATUT_SUCCES = "succes"
STATUT_HORS_SLA = "succes_hors_sla"
STATUT_ECHEC = "echec"

# Adresse du webhook n8n (URL de production : le workflow doit être publié).
# Surchargeable par la variable d'environnement N8N_WEBHOOK_URL_ALERTE ; vide = envoi désactivé.
URL_N8N_ALERTE_DEFAUT = "http://n8n:5678/webhook/alerte-pipeline"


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
def envoyer_vers_n8n(payload: dict, url: str | None = None, timeout_s: float = 5.0) -> dict:
    """POST JSON vers le webhook n8n. Ne lève jamais d'exception : retourne le résultat de l'envoi."""
    cible = os.environ.get("N8N_WEBHOOK_URL_ALERTE", URL_N8N_ALERTE_DEFAUT) if url is None else url
    if not cible:
        return {"envoye": False, "raison": "desactive"}
    try:  # la construction de la requête peut aussi lever (URL mal formée) : tout est dans le try
        requete = urllib.request.Request(
            cible, data=json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8"),
            headers={"Content-Type": "application/json; charset=utf-8"}, method="POST",
        )
        with urllib.request.urlopen(requete, timeout=timeout_s) as reponse:
            return {"envoye": 200 <= reponse.status < 300, "statut_http": reponse.status, "url": cible}
    except urllib.error.HTTPError as exc:  # 404 : workflow non publié (URL de test ou workflow inactif)
        return {"envoye": False, "statut_http": exc.code, "erreur": f"HTTP {exc.code}", "url": cible}
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return {"envoye": False, "erreur": str(exc)[:200], "url": cible}


def construire_alerte(dag_id: str, run_id: str, debut=None, **infos) -> dict:
    """Message d'alerte d'échec (sera envoyé à n8n en Phase 6)."""
    return {
        "type": "echec_pipeline", "severite": "ERROR", "dag_id": dag_id, "run_id": run_id,
        "date_alerte": maintenant_utc(),
        "duree_s": None if debut is None else round(duree_depuis(debut), 2),
        **infos,
    }