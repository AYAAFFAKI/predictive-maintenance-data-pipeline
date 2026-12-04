"""
DataOps - Phase 1 : logique du streaming simulé (micro-batch), sans dépendance Airflow.

Flux :  staging/ai4i2020_enrichi.csv
          -> data/stream/lot_XXXXX_YYYYY.csv      (émission : un lot = N relevés consécutifs)
          -> data/landing/stream/                 (deposer_landing, réutilisé de ingestion_batch)
          -> data/bronze/stream/csv/              (archiver_depuis_landing + métadonnées SHA-256)
          -> checkpoint_stream                    (un enregistrement par lot archivé)

Le streaming s'arrête à Bronze : la couche Silver est produite par la partie
Data Engineering. Aucune colonne n'est ajoutée ni modifiée (16 colonnes d'origine).

Le nom d'un lot encode sa plage d'UDI (lot_00001_00100.csv) : le curseur de
production se déduit des fichiers et du checkpoint, sans état caché (idempotent).
"""

import csv
import os
import re
import tempfile
import time
from pathlib import Path

from scripts.base_donnees import CHEMIN_BD_DEFAUT, ouvrir_connexion
from scripts.dataops_lib import (
    DOSSIER_BRONZE_STREAM,
    DOSSIER_DATA,
    DOSSIER_LANDING_STREAM,
    FLUX_ID_STREAM,
    SOURCE_STREAM,
    creer_tables_dataops,
    maintenant_utc,
)
from scripts.ingestion_batch import archiver_depuis_landing, deposer_landing

DOSSIER_EMISSION_STREAM = DOSSIER_DATA / "stream"
MOTIF_LOT = re.compile(r"^lot_(\d{5,})_(\d{5,})\.csv$")
STATUT_OK = "bronze_ok"


# ------------------------------------------------------------------------------
# Utilitaires
# ------------------------------------------------------------------------------
def _connexion(chemin_bd):
    cx = ouvrir_connexion(chemin_bd)
    creer_tables_dataops(cx)
    return cx


def _plage_depuis_nom(nom: str) -> tuple[int, int]:
    m = MOTIF_LOT.match(nom)
    if not m:
        raise ValueError(f"Nom de lot invalide : {nom}")
    return int(m.group(1)), int(m.group(2))


def _lots_emis(dossier_emission: Path) -> list[Path]:
    dossier_emission = Path(dossier_emission)
    if not dossier_emission.is_dir():
        return []
    return sorted(p for p in dossier_emission.iterdir() if MOTIF_LOT.match(p.name))


def lots_traites(chemin_bd=CHEMIN_BD_DEFAUT) -> set[str]:
    """lot_id des lots déjà archivés en Bronze (selon checkpoint_stream)."""
    cx = _connexion(chemin_bd)
    try:
        lignes = cx.execute(
            "SELECT lot_id FROM checkpoint_stream WHERE flux_id = ? AND statut = ?",
            (FLUX_ID_STREAM, STATUT_OK),
        ).fetchall()
    finally:
        cx.close()
    return {r["lot_id"] for r in lignes}


def curseur_suivant(dossier_emission=DOSSIER_EMISSION_STREAM, chemin_bd=CHEMIN_BD_DEFAUT) -> int:
    """Prochain UDI à émettre = 1 + max(UDI déjà émis, UDI déjà checkpointés)."""
    max_emis = max((_plage_depuis_nom(p.name)[1] for p in _lots_emis(dossier_emission)), default=0)
    cx = _connexion(chemin_bd)
    try:
        max_cp = cx.execute(
            "SELECT COALESCE(MAX(udi_max), 0) AS m FROM checkpoint_stream WHERE flux_id = ?",
            (FLUX_ID_STREAM,),
        ).fetchone()["m"]
    finally:
        cx.close()
    return max(max_emis, max_cp) + 1


# ------------------------------------------------------------------------------
# 1. Production d'un lot
# ------------------------------------------------------------------------------
def produire_lot(
    taille_lot: int = 100,
    source: Path = SOURCE_STREAM,
    dossier_emission: Path = DOSSIER_EMISSION_STREAM,
    chemin_bd=CHEMIN_BD_DEFAUT,
) -> dict:
    """Émet le prochain lot de `taille_lot` relevés consécutifs (statut 'epuise' si plus rien)."""
    if taille_lot < 1:
        raise ValueError("taille_lot doit être >= 1")
    source = Path(source)
    if not source.is_file():
        raise FileNotFoundError(f"Source du streaming introuvable : {source}")

    debut = curseur_suivant(dossier_emission, chemin_bd)
    with open(source, "r", encoding="utf-8-sig", newline="") as f:
        lecteur = csv.DictReader(f)
        colonnes = lecteur.fieldnames
        lignes = [r for r in lecteur if int(r["UDI"]) >= debut][:taille_lot]

    if not lignes:
        return {"statut": "epuise", "udi_suivant": debut}

    udi_min, udi_max = int(lignes[0]["UDI"]), int(lignes[-1]["UDI"])
    lot_id = f"lot_{udi_min:05d}_{udi_max:05d}"
    dossier_emission = Path(dossier_emission)
    dossier_emission.mkdir(parents=True, exist_ok=True)
    cible = dossier_emission / f"{lot_id}.csv"

    fd, tmp = tempfile.mkstemp(dir=dossier_emission, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=colonnes, lineterminator="\n")
            w.writeheader()
            w.writerows(lignes)
        os.replace(tmp, cible)  # publication atomique : jamais de lot à moitié écrit
    except Exception:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise

    return {
        "statut": "produit",
        "lot_id": lot_id,
        "chemin": str(cible),
        "nb_lignes": len(lignes),
        "udi_min": udi_min,
        "udi_max": udi_max,
    }


# ------------------------------------------------------------------------------
# 2. Lister les lots à traiter
# ------------------------------------------------------------------------------
def lister_lots(dossier_emission: Path = DOSSIER_EMISSION_STREAM, chemin_bd=CHEMIN_BD_DEFAUT) -> list[dict]:
    """Lots émis mais pas encore archivés (reprise naturelle après une panne)."""
    deja = lots_traites(chemin_bd)
    return [
        {"lot_id": p.stem, "chemin": str(p)}
        for p in _lots_emis(dossier_emission)
        if p.stem not in deja
    ]


# ------------------------------------------------------------------------------
# Injection de pannes (Phase 2 : Retry / Timeout)
# ------------------------------------------------------------------------------
class PanneSimulee(RuntimeError):
    """Échec volontaire pour démontrer le Retry."""


def injecter_panne(tentative: int, echecs_avant_succes: int = 0, latence_s: int = 0, pause=time.sleep) -> None:
    """
    Simule un service instable :
    - latence_s > 0 : attend (si > execution_timeout, la tâche est interrompue -> Timeout) ;
    - les `echecs_avant_succes` premières tentatives échouent, la suivante réussit.
    """
    if latence_s > 0:
        pause(latence_s)
    if tentative <= echecs_avant_succes:
        raise PanneSimulee(
            f"Panne simulée : tentative {tentative}, {echecs_avant_succes} échec(s) prévu(s)"
        )


# ------------------------------------------------------------------------------
# 3. Traiter un lot : Landing -> Bronze -> checkpoint
# ------------------------------------------------------------------------------
def _compter_lignes(chemin: Path) -> int:
    with open(chemin, "r", encoding="utf-8", newline="") as f:
        return max(sum(1 for _ in f) - 1, 0)


def traiter_lot(
    chemin_lot: Path | str,
    run_id: str | None = None,
    dossier_landing: Path = DOSSIER_LANDING_STREAM,
    dossier_bronze: Path = DOSSIER_BRONZE_STREAM,
    chemin_bd=CHEMIN_BD_DEFAUT,
    avant_checkpoint=None,
) -> dict:
    """
    Archive un lot en Bronze (SHA-256 + métadonnées) puis enregistre son checkpoint. Idempotent.

    `avant_checkpoint` : fonction optionnelle appelée APRÈS l'archivage et AVANT le checkpoint
    (fenêtre de crash réaliste, utilisée pour injecter des pannes). Un Retry rejoue le lot sans
    doublon : Landing et Bronze reconnaissent le même SHA-256.
    """
    chemin_lot = Path(chemin_lot)
    lot_id = chemin_lot.stem
    udi_min, udi_max = _plage_depuis_nom(chemin_lot.name)

    if lot_id in lots_traites(chemin_bd):
        return {"lot_id": lot_id, "statut": "deja_traite", "nb_lignes": 0}

    depot = deposer_landing(chemin_lot, dossier_landing=dossier_landing)
    archive = archiver_depuis_landing(
        chemin_source=chemin_lot,
        chemin_landing=depot["chemin_landing"],
        dossier_landing=dossier_landing,
        dossier_bronze=dossier_bronze,
        date_arrivee_connue=depot["date_arrivee"],
        lever_si_erreur=True,
    )
    nb_lignes = _compter_lignes(chemin_lot)

    if avant_checkpoint is not None:
        avant_checkpoint()

    cx = _connexion(chemin_bd)
    try:
        with cx:
            cx.execute(
                """
                INSERT INTO checkpoint_stream
                    (lot_id, flux_id, sha256_lot, statut, nb_lignes, udi_min, udi_max, run_id, date_traitement)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(lot_id) DO UPDATE SET
                    sha256_lot = excluded.sha256_lot, statut = excluded.statut,
                    nb_lignes = excluded.nb_lignes, run_id = excluded.run_id,
                    date_traitement = excluded.date_traitement
                """,
                (lot_id, FLUX_ID_STREAM, archive["empreinte_sha256"], STATUT_OK,
                 nb_lignes, udi_min, udi_max, run_id, maintenant_utc()),
            )
    finally:
        cx.close()

    return {
        "lot_id": lot_id,
        "statut": archive["statut"],
        "nb_lignes": nb_lignes,
        "chemin_bronze": archive["chemin_bronze"],
        "empreinte_sha256": archive["empreinte_sha256"],
    }


# ------------------------------------------------------------------------------
# 4. Résumé
# ------------------------------------------------------------------------------
def resumer(production: dict, resultats: list[dict]) -> dict:
    return {
        "production": production.get("statut"),
        "lot_produit": production.get("lot_id"),
        "nb_lots_traites": len(resultats),
        "nb_lignes_traitees": sum(r.get("nb_lignes", 0) for r in resultats),
        "statuts": sorted({r["statut"] for r in resultats}),
    }