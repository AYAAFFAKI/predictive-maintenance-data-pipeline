"""
DataOps - Phase 3 : simulation d'un crash en plein streaming et reprise depuis le checkpoint.

Scénario (DAG `gestion_incidents`) :
  1. état AVANT                      : photo du flux (lots émis, lots checkpointés, fichiers Bronze)
  2. émission de N lots              : data/stream/lot_*.csv
  3. traitement + CRASH              : les `panne_apres` premiers lots sont complets ; le suivant est
                                       archivé en Bronze mais le crash survient AVANT son checkpoint
  4. reprise (trigger rule all_done) : on ne traite que les lots absents du checkpoint
  5. vérification                    : 1 checkpoint + 1 fichier Bronze par lot, SHA-256 cohérents,
                                       aucun doublon, aucun lot perdu -> rapport JSON avant/après

La logique de lot réutilise `scripts.streaming_lib` (même Landing, même Bronze, même checkpoint).
"""

import json
from pathlib import Path

from scripts import streaming_lib as sl
from scripts.base_donnees import CHEMIN_BD_DEFAUT, ouvrir_connexion
from scripts.dataops_lib import (
    DOSSIER_BRONZE_STREAM,
    DOSSIER_DATA,
    DOSSIER_LANDING_STREAM,
    FLUX_ID_STREAM,
    SOURCE_STREAM,
    ecrire_json_atomique,
    maintenant_utc,
)
from scripts.ingestion_batch import calculer_sha256

CHEMIN_RAPPORT_INCIDENT = DOSSIER_DATA / "output" / "rapport_incident.json"


def _nb_lignes_checkpoint(chemin_bd) -> int:
    cx = sl._connexion(chemin_bd)  # crée les tables DataOps si besoin
    try:
        return cx.execute(
            "SELECT COALESCE(SUM(nb_lignes), 0) AS n FROM checkpoint_stream WHERE flux_id = ?",
            (FLUX_ID_STREAM,),
        ).fetchone()["n"]
    finally:
        cx.close()


def etat_flux(
    dossier_emission=sl.DOSSIER_EMISSION_STREAM,
    dossier_bronze=DOSSIER_BRONZE_STREAM,
    chemin_bd=CHEMIN_BD_DEFAUT,
) -> dict:
    """Photo du flux : à comparer avant / après l'incident."""
    emis = sl._lots_emis(dossier_emission)
    traites = sl.lots_traites(chemin_bd)
    return {
        "horodatage": maintenant_utc(),
        "nb_lots_emis": len(emis),
        "nb_lots_checkpoint": len(traites),
        "nb_lots_en_attente": len([p for p in emis if p.stem not in traites]),
        "nb_fichiers_bronze": len(list(Path(dossier_bronze).rglob("lot_*.csv"))),
        "nb_lignes_checkpoint": _nb_lignes_checkpoint(chemin_bd),
    }


def produire_n_lots(
    nb_lots: int,
    taille_lot: int,
    source=SOURCE_STREAM,
    dossier_emission=sl.DOSSIER_EMISSION_STREAM,
    chemin_bd=CHEMIN_BD_DEFAUT,
) -> list[dict]:
    """Émet jusqu'à `nb_lots` lots consécutifs (s'arrête si la source est épuisée)."""
    lots = []
    for _ in range(nb_lots):
        r = sl.produire_lot(taille_lot, source, dossier_emission, chemin_bd)
        if r["statut"] != "produit":
            break
        lots.append({k: r[k] for k in ("lot_id", "chemin", "nb_lignes", "udi_min", "udi_max")})
    return lots


def traiter_jusqu_a_panne(
    lots: list[dict],
    panne_apres: int,
    run_id: str | None = None,
    dossier_landing=DOSSIER_LANDING_STREAM,
    dossier_bronze=DOSSIER_BRONZE_STREAM,
    chemin_bd=CHEMIN_BD_DEFAUT,
) -> list[dict]:
    """
    Traite les lots dans l'ordre. Le lot d'indice `panne_apres` est archivé en Bronze puis le
    processus « plante » avant l'écriture de son checkpoint (PanneSimulee).
    Si panne_apres >= len(lots), aucun crash : tous les lots sont traités.
    """
    traites = []
    for i, lot in enumerate(lots):
        crash = None
        if i == panne_apres:
            def crash(lot_id=lot["lot_id"], i=i):
                raise sl.PanneSimulee(
                    f"CRASH simulé : {lot_id} archivé en Bronze mais checkpoint non écrit "
                    f"({i} lot(s) complets avant la panne)"
                )
        traites.append(
            sl.traiter_lot(lot["chemin"], run_id, dossier_landing, dossier_bronze, chemin_bd,
                           avant_checkpoint=crash)
        )
    return traites


def reprendre(
    run_id: str | None = None,
    dossier_emission=sl.DOSSIER_EMISSION_STREAM,
    dossier_landing=DOSSIER_LANDING_STREAM,
    dossier_bronze=DOSSIER_BRONZE_STREAM,
    chemin_bd=CHEMIN_BD_DEFAUT,
) -> dict:
    """Reprise : ne traite que les lots absents du checkpoint (les lots complets ne sont pas rejoués)."""
    en_attente = sl.lister_lots(dossier_emission, chemin_bd)
    resultats = [
        sl.traiter_lot(l["chemin"], run_id, dossier_landing, dossier_bronze, chemin_bd)
        for l in en_attente
    ]
    return {
        "nb_lots_repris": len(resultats),
        "lots_repris": [{"lot_id": r["lot_id"], "statut": r["statut"]} for r in resultats],
    }


def verifier_coherence(
    lots: list[dict],
    dossier_bronze=DOSSIER_BRONZE_STREAM,
    chemin_bd=CHEMIN_BD_DEFAUT,
) -> dict:
    """Contrôle les lots de l'incident : ni perte, ni doublon, SHA-256 identiques partout."""
    dossier_bronze = Path(dossier_bronze)
    cx = ouvrir_connexion(chemin_bd)
    anomalies = []
    try:
        for lot in lots:
            lot_id = lot["lot_id"]
            cp = cx.execute(
                "SELECT statut, sha256_lot, nb_lignes FROM checkpoint_stream WHERE lot_id = ?", (lot_id,)
            ).fetchone()
            archives = list(dossier_bronze.rglob(f"{lot_id}.csv"))
            metas = list(dossier_bronze.rglob(f"{lot_id}_metadata.json"))
            if cp is None or cp["statut"] != sl.STATUT_OK:
                anomalies.append(f"{lot_id} : checkpoint absent ou incomplet")
                continue
            if len(archives) != 1 or len(metas) != 1:
                anomalies.append(f"{lot_id} : {len(archives)} archive(s) / {len(metas)} metadonnee(s) en Bronze")
                continue
            sha_bronze = calculer_sha256(archives[0])
            sha_meta = json.loads(metas[0].read_text(encoding="utf-8")).get("empreinte_sha256")
            if not (sha_bronze == cp["sha256_lot"] == sha_meta):
                anomalies.append(f"{lot_id} : SHA-256 incohérents (bronze/checkpoint/metadonnees)")
            if cp["nb_lignes"] != lot["nb_lignes"]:
                anomalies.append(f"{lot_id} : {cp['nb_lignes']} lignes checkpoint vs {lot['nb_lignes']} émises")
    finally:
        cx.close()
    return {
        "ok": not anomalies,
        "nb_lots_verifies": len(lots),
        "nb_lignes_emises": sum(l["nb_lignes"] for l in lots),
        "anomalies": anomalies,
    }


def ecrire_rapport(rapport: dict, chemin=CHEMIN_RAPPORT_INCIDENT) -> Path:
    return ecrire_json_atomique(chemin, rapport)