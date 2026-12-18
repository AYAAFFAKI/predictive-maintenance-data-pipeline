"""
DataOps - Phase 0 : utilitaires communs aux DAGs DataOps.

Contenu :
- chemins du flux streaming (landing/stream -> bronze/stream) ;
- logging structuré JSON ;
- écriture atomique de fichiers JSON ;
- création des tables techniques DataOps dans data/db/projet.db :
    * pipeline_runs     : audit des exécutions (Phase 5)
    * checkpoint_stream : un enregistrement par lot traité (Phase 3)

Ce module réutilise `scripts.base_donnees` (connexion SQLite) et ne touche
à aucune table Bronze/Silver/Gold de la partie Data Engineering.
"""

import json
import logging
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from scripts.base_donnees import CHEMIN_BD_DEFAUT, ouvrir_connexion

RACINE_PROJET = Path(__file__).resolve().parent.parent
DOSSIER_DATA = RACINE_PROJET / "data"

# Flux streaming : Landing -> Bronze (Silver est produit par la partie Data Engineering)
SOURCE_STREAM = DOSSIER_DATA / "staging" / "ai4i2020_enrichi.csv"
DOSSIER_LANDING_STREAM = DOSSIER_DATA / "landing" / "stream"
DOSSIER_BRONZE_STREAM = DOSSIER_DATA / "bronze" / "stream"
FLUX_ID_STREAM = "stream"


def maintenant_utc() -> str:
    """Horodatage UTC ISO-8601 à la seconde."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ------------------------------------------------------------------------------
# Logging structuré
# ------------------------------------------------------------------------------
class _FormatJSON(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        donnees = {
            "ts": maintenant_utc(),
            "niveau": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        donnees.update(getattr(record, "champs", {}))
        return json.dumps(donnees, ensure_ascii=False)


def obtenir_logger(nom: str = "dataops") -> logging.Logger:
    """Logger JSON (une ligne par événement), sans handler dupliqué."""
    logger = logging.getLogger(nom)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(_FormatJSON())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def journaliser(logger: logging.Logger, message: str, niveau: int = logging.INFO, **champs) -> None:
    """Écrit un événement avec des champs structurés (ex: lot_id=..., nb_lignes=...)."""
    logger.log(niveau, message, extra={"champs": champs})


# ------------------------------------------------------------------------------
# Écriture atomique
# ------------------------------------------------------------------------------
def ecrire_json_atomique(chemin: Path | str, donnees: dict) -> Path:
    """Écrit un JSON dans un fichier temporaire puis le renomme (jamais de fichier à moitié écrit)."""
    chemin = Path(chemin)
    chemin.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=chemin.parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(donnees, f, indent=2, ensure_ascii=False)
        os.replace(tmp, chemin)
    except Exception:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise
    return chemin


# ------------------------------------------------------------------------------
# Tables techniques DataOps
# ------------------------------------------------------------------------------
def creer_tables_dataops(connexion: sqlite3.Connection) -> None:
    """Crée `pipeline_runs` et `checkpoint_stream` si elles n'existent pas."""
    with connexion:
        connexion.execute(
            """
            CREATE TABLE IF NOT EXISTS pipeline_runs (
                run_id TEXT NOT NULL,
                dag_id TEXT NOT NULL,
                date_debut TEXT NOT NULL,
                date_fin TEXT,
                statut TEXT NOT NULL,
                duree_s REAL,
                nb_lignes INTEGER,
                details TEXT,
                PRIMARY KEY (run_id, dag_id)
            )
            """
        )
        connexion.execute(
            """
            CREATE TABLE IF NOT EXISTS checkpoint_stream (
                lot_id TEXT PRIMARY KEY,
                flux_id TEXT NOT NULL,
                sha256_lot TEXT NOT NULL,
                statut TEXT NOT NULL,
                nb_lignes INTEGER NOT NULL,
                udi_min INTEGER,
                udi_max INTEGER,
                run_id TEXT,
                date_traitement TEXT NOT NULL
            )
            """
        )


def initialiser_dataops(chemin_bd: Path | str = CHEMIN_BD_DEFAUT) -> Path:
    """Crée les dossiers du flux stream et les tables DataOps. Idempotent."""
    for dossier in (DOSSIER_LANDING_STREAM, DOSSIER_BRONZE_STREAM):
        dossier.mkdir(parents=True, exist_ok=True)
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_tables_dataops(connexion)
    finally:
        connexion.close()
    return Path(chemin_bd)