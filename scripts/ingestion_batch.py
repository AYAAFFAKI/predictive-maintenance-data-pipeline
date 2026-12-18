"""
Phase 2 - Étape 2 : Ingestion Batch multisource (CSV, TXT, JSON).

Ce module fournit des fonctions simples, réutilisables et idempotentes pour :
1. Lister les fichiers Batch autorisés dans data/source/.
2. Déposer les fichiers dans data/landing/batch/ sans modifier la source.
3. Archiver les fichiers bruts à l'identique dans data/bronze/batch/<format>/.
4. Générer un fichier JSON de métadonnées de provenance séparé par archive.
5. Gérer les relances (sans doublon) et les conflits de contenu (versionnement SHA-256).

L'import de ce module ne déclenche aucun traitement : l'exécution démonstrative
est placée sous `if __name__ == "__main__":`.
"""

import csv
import hashlib
import json
import os
import shutil
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path


# ==============================================================================
# 1. Configuration par défaut (chemins portables Windows / conteneurs Airflow)
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent

DOSSIER_SOURCE_DEFAUT = RACINE_PROJET / "data" / "source"
DOSSIER_LANDING_BATCH_DEFAUT = RACINE_PROJET / "data" / "landing" / "batch"
DOSSIER_BRONZE_BATCH_DEFAUT = RACINE_PROJET / "data" / "bronze" / "batch"

# Liste explicite des 9 fichiers Batch autorisés (3 valides + 6 fichiers de test)
FICHIERS_BATCH_AUTORISES = (
    "releves.csv",
    "releves.txt",
    "releves.json",
    "vide.csv",
    "mauvais.csv",
    "casse.json",
    "schema_drift.csv",
    "types_invalides.csv",
    "valeurs_manquantes.csv",
)

FICHIERS_SOURCE_IGNORES = ("ai4i2020.csv",)

FORMATS_SUPPORTES = {
    ".csv": "CSV",
    ".txt": "TXT",
    ".json": "JSON",
}

COLONNES_ATTENDUES = (
    "UDI",
    "Product ID",
    "Type",
    "Air temperature [K]",
    "Process temperature [K]",
    "Rotational speed [rpm]",
    "Torque [Nm]",
    "Tool wear [min]",
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
    "machine_id",
    "date_mesure",
)


# ==============================================================================
# 2. Fonctions utilitaires et fonctions réutilisables d'ingestion Batch
# ==============================================================================
def decouvrir_fichiers_batch_source(
    dossier_source: Path = DOSSIER_SOURCE_DEFAUT,
    fichiers_ignores: tuple[str, ...] = FICHIERS_SOURCE_IGNORES,
) -> list[Path]:
    """
    Découvre dynamiquement tous les fichiers Batch supportés (.csv, .txt, .json)
    dans `dossier_source`, en excluant les fichiers techniques et les bruts historiques
    explicitement ignorés (comme ai4i2020.csv).
    """
    dossier_source = Path(dossier_source)
    if not dossier_source.is_dir():
        return []
    decouverts = []
    for chemin in sorted(dossier_source.iterdir(), key=lambda p: p.name):
        if not chemin.is_file():
            continue
        if _est_fichier_technique_ou_exclu(chemin):
            continue
        if chemin.name in fichiers_ignores:
            continue
        if chemin.suffix.lower() not in FORMATS_SUPPORTES:
            continue
        decouverts.append(chemin)
    return decouverts


def lister_sources(
    dossier_source: Path = DOSSIER_SOURCE_DEFAUT,
    fichiers_autorises: tuple[str, ...] | None = None,
    retourner_chaines: bool = False,
) -> list[Path] | list[str]:
    """
    Retourne la liste des chemins des fichiers Batch à ingérer.

    Si `fichiers_autorises` est None, découvre dynamiquement les sources Batch
    présentes dans `dossier_source` sans se limiter aux 9 noms initiaux.
    """
    dossier_source = Path(dossier_source)
    if fichiers_autorises is None:
        chemins = decouvrir_fichiers_batch_source(dossier_source)
    else:
        chemins = [dossier_source / nom for nom in fichiers_autorises]
    if retourner_chaines:
        return [str(chemin) for chemin in chemins]
    return chemins


def calculer_sha256(chemin_fichier: Path) -> str:
    """Calcule l'empreinte SHA-256 d'un fichier en lecture binaire par blocs."""
    hash_obj = hashlib.sha256()
    with open(chemin_fichier, "rb") as fichier:
        for bloc in iter(lambda: fichier.read(65536), b""):
            hash_obj.update(bloc)
    return hash_obj.hexdigest()


def _detecter_format(chemin_fichier: Path) -> str:
    """Détermine le format (CSV, TXT ou JSON) à partir de l'extension du fichier."""
    extension = chemin_fichier.suffix.lower()
    if extension not in FORMATS_SUPPORTES:
        raise ValueError(
            f"Format non supporté pour '{chemin_fichier.name}'. "
            f"Extensions attendues : {', '.join(FORMATS_SUPPORTES)}"
        )
    return FORMATS_SUPPORTES[extension]


def _chemin_relatif(chemin: Path, dossier_racine: Path) -> str:
    """Convertit un chemin en chemin POSIX relatif au projet lorsque c'est possible."""
    chemin_resolu = Path(chemin).resolve()
    racine_resolue = Path(dossier_racine).resolve()
    try:
        return chemin_resolu.relative_to(racine_resolue).as_posix()
    except ValueError:
        return chemin_resolu.as_posix()


def _nom_versionne(nom_fichier: str, sha256_fichier: str) -> str:
    """Construit un nom de fichier versionné avec les 8 premiers caractères du SHA-256."""
    chemin = Path(nom_fichier)
    return f"{chemin.stem}__v_{sha256_fichier[:8]}{chemin.suffix}"


def _chemin_metadonnees_pour_archive(chemin_archive: Path) -> Path:
    """Retourne le chemin du fichier JSON de métadonnées associé à une archive."""
    return chemin_archive.parent / f"{chemin_archive.stem}_metadata.json"


def _dossier_registre_landing(dossier_landing: Path) -> Path:
    """Retourne le dossier contenant un fichier d'arrivée par (nom, SHA-256)."""
    return dossier_landing.parent / f".{dossier_landing.name}_arrivees"


def _chemin_entree_registre_landing(
    dossier_landing: Path,
    nom_fichier_landing: str,
    sha256_fichier: str,
) -> Path:
    """Retourne le chemin individuel d'enregistrement de date d'arrivée."""
    return _dossier_registre_landing(dossier_landing) / f"{nom_fichier_landing}__{sha256_fichier}.json"


def _chemin_ancien_registre_landing(dossier_landing: Path) -> Path:
    """Retourne le chemin de l'ancien registre unique (pour migration compatible)."""
    return dossier_landing.parent / f".{dossier_landing.name}_arrivees.json"


def _publier_atomique_sans_ecrasement(chemin_temp: Path, chemin_cible: Path) -> bool:
    """
    Publie `chemin_temp` vers `chemin_cible` sans jamais écraser un fichier existant.

    1. Tente d'abord `os.link` (atomique sur Windows NTFS et Linux).
    2. Si `os.link` n'est pas pris en charge (OSError hors FileExistsError),
       utilise un fichier verrou exclusif (`O_CREAT | O_EXCL`) avant de vérifier
       l'existence puis publier via `os.replace`.

    Retourne True si ce appel a créé `chemin_cible`, False si `chemin_cible` existait déjà.
    """
    try:
        os.link(chemin_temp, chemin_cible)
        return True
    except FileExistsError:
        return False
    except OSError:
        chemin_verrou = chemin_cible.parent / f".{chemin_cible.name}.lock"
        fin_attente = time.monotonic() + 5.0
        verrou_acquis = False

        while not verrou_acquis:
            try:
                lock_fd = os.open(
                    chemin_verrou, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666
                )
                os.close(lock_fd)
                verrou_acquis = True
            except FileExistsError:
                if time.monotonic() >= fin_attente:
                    raise TimeoutError(
                        f"Délai dépassé en attente du verrou atomique pour '{chemin_cible}'."
                    )
                time.sleep(0.01)

        try:
            if chemin_cible.exists():
                return False
            os.replace(chemin_temp, chemin_cible)
            return True
        finally:
            chemin_verrou.unlink(missing_ok=True)


def _ecriture_atomique_exclusive_json(chemin_cible: Path, donnees: dict) -> None:
    """
    Écrit un JSON atomiquement sans écraser un fichier déjà créé concurremment.
    Si une autre tâche a déjà créé `chemin_cible`, on conserve le premier fichier.
    """
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=".json",
        dir=str(chemin_cible.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fichier_temp:
            json.dump(donnees, fichier_temp, indent=2, ensure_ascii=False)
        _publier_atomique_sans_ecrasement(Path(chemin_temp), chemin_cible)
    finally:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)


def _copie_atomique_protegee(
    chemin_source: Path,
    chemin_cible: Path,
    sha256_attendu: str,
) -> str:
    """
    Copie un fichier via un fichier temporaire puis publication atomique.

    Retourne 'cree' si la cible a été créée, ou 'existant_identique' si un accès
    concurrent a déjà créé exactement le même contenu. Lève FileExistsError si
    la cible existe avec un contenu différent.
    """
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=chemin_cible.suffix,
        dir=str(chemin_cible.parent),
    )
    os.close(fd)
    try:
        shutil.copy2(chemin_source, chemin_temp)
        if _publier_atomique_sans_ecrasement(Path(chemin_temp), chemin_cible):
            return "cree"
        if calculer_sha256(chemin_cible) == sha256_attendu:
            return "existant_identique"
        raise FileExistsError(
            f"Conflit concurrent détecté sur '{chemin_cible}' : "
            f"un fichier différent a déjà été créé."
        )
    finally:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)


def _lire_date_landing(
    dossier_landing: Path,
    nom_fichier_landing: str,
    sha256_fichier: str,
) -> str | None:
    """
    Lit la date initiale de réception depuis le registre individuel, ou depuis
    l'ancien registre unique (avec migration sans suppression de l'ancien fichier).
    """
    chemin_entree = _chemin_entree_registre_landing(
        dossier_landing, nom_fichier_landing, sha256_fichier
    )
    if chemin_entree.is_file():
        with open(chemin_entree, "r", encoding="utf-8") as fichier:
            return json.load(fichier).get("date_arrivee")

    ancien_registre = _chemin_ancien_registre_landing(dossier_landing)
    if ancien_registre.is_file():
        with open(ancien_registre, "r", encoding="utf-8") as fichier:
            donnees = json.load(fichier)
        if isinstance(donnees, dict):
            date_historique = donnees.get(f"{nom_fichier_landing}::{sha256_fichier}")
            if date_historique is not None:
                _ecriture_atomique_exclusive_json(
                    chemin_entree,
                    {
                        "nom_fichier": nom_fichier_landing,
                        "sha256": sha256_fichier,
                        "date_arrivee": date_historique,
                    },
                )
                return date_historique

    return None


def _enregistrer_date_landing(
    dossier_landing: Path,
    nom_fichier_landing: str,
    sha256_fichier: str,
    date_utc: str,
) -> str:
    """
    Persiste de façon sûre la date initiale d'arrivée dans un fichier individuel
    dédié à (nom_fichier, sha256) et retourne la date retenue.
    """
    date_existante = _lire_date_landing(dossier_landing, nom_fichier_landing, sha256_fichier)
    if date_existante is not None:
        return date_existante

    chemin_entree = _chemin_entree_registre_landing(
        dossier_landing, nom_fichier_landing, sha256_fichier
    )
    _ecriture_atomique_exclusive_json(
        chemin_entree,
        {
            "nom_fichier": nom_fichier_landing,
            "sha256": sha256_fichier,
            "date_arrivee": date_utc,
        },
    )
    return _lire_date_landing(dossier_landing, nom_fichier_landing, sha256_fichier) or date_utc


def deposer_landing(
    chemin_source: Path | str,
    dossier_landing: Path = DOSSIER_LANDING_BATCH_DEFAUT,
) -> dict:
    """
    Copie un fichier source vers la zone Landing sans modifier la source.

    - Utilise une copie atomique protégée et un enregistrement d'arrivée individuel
      par (nom_fichier, SHA-256) pour éviter toute perte sous accès concurrents.
    - En cas de conflit de contenu sur le même nom : versionnement SHA-256 avec
      détection explicite de collision.
    """
    chemin_source = Path(chemin_source)
    dossier_landing = Path(dossier_landing)
    if not chemin_source.is_file():
        raise FileNotFoundError(f"Fichier source introuvable : {chemin_source}")

    dossier_landing.mkdir(parents=True, exist_ok=True)
    sha256_source = calculer_sha256(chemin_source)
    chemin_cible = dossier_landing / chemin_source.name
    conflit_versionne = False

    if chemin_cible.exists():
        sha256_existant = calculer_sha256(chemin_cible)
        if sha256_existant == sha256_source:
            statut_landing = "deja_present"
            date_reception_utc = _lire_date_landing(
                dossier_landing, chemin_cible.name, sha256_source
            )
        else:
            conflit_versionne = True
            chemin_cible = dossier_landing / _nom_versionne(chemin_source.name, sha256_source)
            if chemin_cible.exists():
                if calculer_sha256(chemin_cible) != sha256_source:
                    raise FileExistsError(
                        f"Collision détectée dans Landing sur '{chemin_cible}' : "
                        f"un fichier versionné existe déjà avec une empreinte SHA-256 différente."
                    )
                statut_landing = "deja_present"
                date_reception_utc = _lire_date_landing(
                    dossier_landing, chemin_cible.name, sha256_source
                )
            else:
                etat_copie = _copie_atomique_protegee(chemin_source, chemin_cible, sha256_source)
                if etat_copie == "cree":
                    statut_landing = "depose_versionne"
                    date_courante = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    date_reception_utc = _enregistrer_date_landing(
                        dossier_landing, chemin_cible.name, sha256_source, date_courante
                    )
                else:
                    statut_landing = "deja_present"
                    date_reception_utc = _lire_date_landing(
                        dossier_landing, chemin_cible.name, sha256_source
                    )
                    for _ in range(4):
                        if date_reception_utc is not None:
                            break
                        time.sleep(0.05)
                        date_reception_utc = _lire_date_landing(
                            dossier_landing, chemin_cible.name, sha256_source
                        )
    else:
        etat_copie = _copie_atomique_protegee(chemin_source, chemin_cible, sha256_source)
        if etat_copie == "cree":
            statut_landing = "depose"
            date_courante = datetime.now(timezone.utc).isoformat(timespec="seconds")
            date_reception_utc = _enregistrer_date_landing(
                dossier_landing, chemin_cible.name, sha256_source, date_courante
            )
        else:
            statut_landing = "deja_present"
            date_reception_utc = _lire_date_landing(
                dossier_landing, chemin_cible.name, sha256_source
            )
            for _ in range(4):
                if date_reception_utc is not None:
                    break
                time.sleep(0.05)
                date_reception_utc = _lire_date_landing(
                    dossier_landing, chemin_cible.name, sha256_source
                )

    return {
        "chemin_landing": chemin_cible,
        "sha256": sha256_source,
        "date_arrivee": date_reception_utc,
        "statut_landing": statut_landing,
        "conflit_versionne": conflit_versionne,
    }


def archiver_bronze(
    chemin_landing: Path,
    format_source: str,
    dossier_bronze: Path = DOSSIER_BRONZE_BATCH_DEFAUT,
    nom_original: str | None = None,
) -> dict:
    """
    Archive un fichier depuis Landing vers Bronze/<format>/ sans altérer son contenu.

    - Première archive : copie binaire exacte.
    - Relance avec contenu identique et métadonnées présentes : statut 'deja_archive'.
    - Relance avec contenu identique mais métadonnées manquantes : erreur explicite
      (aucune date d'arrivée n'est inventée).
    - Fichier portant le même nom avec contenu différent : création d'une version
      distincte identifiée par son empreinte SHA-256 sans écraser l'historique.
    """
    chemin_landing = Path(chemin_landing)
    dossier_bronze = Path(dossier_bronze)
    if not chemin_landing.is_file():
        raise FileNotFoundError(f"Fichier Landing introuvable : {chemin_landing}")

    sous_dossier_format = dossier_bronze / format_source.lower()
    sous_dossier_format.mkdir(parents=True, exist_ok=True)

    sha256_landing = calculer_sha256(chemin_landing)
    nom_base = nom_original or chemin_landing.name
    chemin_archive = sous_dossier_format / nom_base
    chemin_meta = _chemin_metadonnees_pour_archive(chemin_archive)
    conflit_versionne = False

    if chemin_archive.exists():
        sha256_existant = calculer_sha256(chemin_archive)
        if sha256_existant == sha256_landing:
            for _ in range(4):
                if chemin_meta.is_file():
                    break
                time.sleep(0.05)
            if not chemin_meta.is_file():
                raise FileNotFoundError(
                    f"Incohérence détectée : l'archive Bronze '{chemin_archive}' existe "
                    f"sans fichier de métadonnées associé ({chemin_meta}). "
                    f"Aucune date d'arrivée n'est inventée."
                )
            return {
                "chemin_bronze": chemin_archive,
                "chemin_metadonnees": chemin_meta,
                "sha256": sha256_landing,
                "statut": "deja_archive",
                "conflit_versionne": False,
            }

        # Même nom mais contenu différent : on conserve l'archive historique et on versionne
        conflit_versionne = True
        chemin_archive = sous_dossier_format / _nom_versionne(nom_base, sha256_landing)
        chemin_meta = _chemin_metadonnees_pour_archive(chemin_archive)

        if chemin_archive.exists():
            if calculer_sha256(chemin_archive) != sha256_landing:
                raise FileExistsError(
                    f"Collision inattendue sur l'archive versionnée '{chemin_archive}'."
                )
            if not chemin_meta.is_file():
                raise FileNotFoundError(
                    f"Incohérence détectée : l'archive versionnée '{chemin_archive}' existe "
                    f"sans métadonnées ({chemin_meta})."
                )
            return {
                "chemin_bronze": chemin_archive,
                "chemin_metadonnees": chemin_meta,
                "sha256": sha256_landing,
                "statut": "deja_archive",
                "conflit_versionne": True,
            }

    # Copie binaire atomique et protégée vers Bronze
    etat_copie = _copie_atomique_protegee(chemin_landing, chemin_archive, sha256_landing)
    if etat_copie == "existant_identique":
        for _ in range(4):
            if chemin_meta.is_file():
                break
            time.sleep(0.05)
        if not chemin_meta.is_file():
            raise FileNotFoundError(
                f"Incohérence détectée : l'archive Bronze '{chemin_archive}' existe "
                f"sans fichier de métadonnées associé ({chemin_meta})."
            )
        return {
            "chemin_bronze": chemin_archive,
            "chemin_metadonnees": chemin_meta,
            "sha256": sha256_landing,
            "statut": "deja_archive",
            "conflit_versionne": conflit_versionne,
        }
    date_archivage_utc = datetime.now(timezone.utc).isoformat(timespec="seconds")

    return {
        "chemin_bronze": chemin_archive,
        "chemin_metadonnees": chemin_meta,
        "sha256": sha256_landing,
        "date_archivage": date_archivage_utc,
        "statut": "archive",
        "conflit_versionne": conflit_versionne,
    }


def creer_metadonnees(
    nom_fichier: str,
    format_source: str,
    date_arrivee: str,
    date_archivage: str,
    chemin_source: Path,
    chemin_landing: Path,
    chemin_bronze: Path,
    chemin_metadonnees: Path,
    sha256_fichier: str,
    dossier_racine: Path = RACINE_PROJET,
    conflit_versionne: bool = False,
) -> dict:
    """Crée et enregistre atomiquement le fichier JSON de métadonnées pour une archive."""
    metadonnees = {
        "nom_fichier": nom_fichier,
        "source": format_source,
        "mode_ingestion": "batch",
        "date_arrivee": date_arrivee,
        "date_archivage": date_archivage,
        "taille_octets": Path(chemin_bronze).stat().st_size,
        "chemin_source": _chemin_relatif(chemin_source, dossier_racine),
        "chemin_landing": _chemin_relatif(chemin_landing, dossier_racine),
        "chemin_bronze": _chemin_relatif(chemin_bronze, dossier_racine),
        "empreinte_sha256": sha256_fichier,
        "conflit_versionne": conflit_versionne,
    }
    _ecriture_atomique_exclusive_json(chemin_metadonnees, metadonnees)
    with open(chemin_metadonnees, "r", encoding="utf-8") as fichier_meta:
        return json.load(fichier_meta)


def _verifier_integrite_archive(
    nom_fichier: str,
    format_source: str,
    chemin_source: Path,
    chemin_landing: Path,
    chemin_bronze: Path,
    chemin_metadonnees: Path,
    dossier_racine: Path,
) -> tuple[str, int]:
    """Vérifie l'égalité SHA-256/taille des 3 copies et toute la cohérence des métadonnées."""
    sha_source = calculer_sha256(chemin_source)
    sha_landing = calculer_sha256(chemin_landing)
    sha_bronze = calculer_sha256(chemin_bronze)

    taille_source = chemin_source.stat().st_size
    taille_landing = chemin_landing.stat().st_size
    taille_bronze = chemin_bronze.stat().st_size

    assert sha_source == sha_landing == sha_bronze, (
        f"Empreintes SHA-256 différentes pour {nom_fichier}"
    )
    assert taille_source == taille_landing == taille_bronze, (
        f"Tailles différentes pour {nom_fichier}"
    )
    assert chemin_metadonnees.is_file(), (
        f"Fichier de métadonnées introuvable : {chemin_metadonnees}"
    )

    with open(chemin_metadonnees, "r", encoding="utf-8") as f_meta:
        meta = json.load(f_meta)

    cles_requises = {
        "nom_fichier",
        "source",
        "mode_ingestion",
        "date_arrivee",
        "date_archivage",
        "taille_octets",
        "chemin_source",
        "chemin_landing",
        "chemin_bronze",
        "empreinte_sha256",
    }
    assert cles_requises.issubset(meta.keys()), (
        f"Clés manquantes dans les métadonnées de {nom_fichier}"
    )
    assert meta["nom_fichier"] == nom_fichier, (
        f"nom_fichier incohérent dans les métadonnées de {nom_fichier}"
    )
    assert meta["source"] == format_source, (
        f"source incohérente dans les métadonnées de {nom_fichier}"
    )
    assert meta["mode_ingestion"] == "batch", (
        f"mode_ingestion incohérent dans les métadonnées de {nom_fichier}"
    )
    assert meta["chemin_source"] == _chemin_relatif(chemin_source, dossier_racine), (
        f"chemin_source incohérent dans les métadonnées de {nom_fichier}"
    )
    assert meta["chemin_landing"] == _chemin_relatif(chemin_landing, dossier_racine), (
        f"chemin_landing incohérent dans les métadonnées de {nom_fichier}"
    )
    assert meta["chemin_bronze"] == _chemin_relatif(chemin_bronze, dossier_racine), (
        f"chemin_bronze incohérent dans les métadonnées de {nom_fichier}"
    )
    assert meta["empreinte_sha256"] == sha_bronze, (
        f"SHA-256 incohérent dans les métadonnées de {nom_fichier}"
    )
    assert meta["taille_octets"] == taille_bronze, (
        f"Taille incohérente dans les métadonnées de {nom_fichier}"
    )

    date_arrivee = datetime.fromisoformat(meta["date_arrivee"])
    date_archivage = datetime.fromisoformat(meta["date_archivage"])
    assert date_arrivee.tzinfo is not None, (
        f"date_arrivee sans fuseau horaire pour {nom_fichier}"
    )
    assert date_archivage.tzinfo is not None, (
        f"date_archivage sans fuseau horaire pour {nom_fichier}"
    )
    assert date_arrivee <= date_archivage, (
        f"date_arrivee postérieure à date_archivage pour {nom_fichier}"
    )

    return sha_bronze, taille_bronze


def _est_fichier_technique_ou_exclu(chemin: Path) -> bool:
    """Exclut métadonnées, temporaires, registres cachés et fichiers de démo."""
    nom = chemin.name
    return (
        nom.startswith(".")
        or nom.startswith("~")
        or nom.endswith("_metadata.json")
        or nom.endswith(".tmp")
        or "demo_csv" in chemin.parts
    )


def detecter_fichiers_landing(
    dossier_landing: Path = DOSSIER_LANDING_BATCH_DEFAUT,
    dossier_source: Path = DOSSIER_SOURCE_DEFAUT,
    dossier_bronze: Path = DOSSIER_BRONZE_BATCH_DEFAUT,
    fichiers_autorises: tuple[str, ...] | None = None,
    dossier_racine: Path = RACINE_PROJET,
) -> dict:
    """
    Vérifie pour le Sensor Airflow la présence dans Landing des fichiers attendus.

    - Exclut métadonnées, fichiers temporaires, registres techniques, démo et Bronze.
    - Ne considère pas un ancien fichier obsolète (SHA-256 différent de la source
      sans version correspondante) comme un arrivage valide.
    - Distingue les nouveaux arrivages des fichiers déjà archivés en Bronze
      afin de rester compatible avec une relance idempotente et avec l'arrivée de
      nouveaux fichiers sources.
    """
    dossier_landing = Path(dossier_landing)
    dossier_source = Path(dossier_source)
    dossier_bronze = Path(dossier_bronze)

    if fichiers_autorises is None:
        noms_attendus = tuple(
            p.name for p in decouvrir_fichiers_batch_source(dossier_source)
        )
    else:
        noms_attendus = tuple(fichiers_autorises)

    if not dossier_landing.is_dir():
        return {
            "pret": False,
            "nb_attendus": len(noms_attendus),
            "nb_trouves": 0,
            "nb_nouveaux": 0,
            "nb_deja_archives": 0,
            "fichiers": [],
        }

    entrees_valides = []
    nb_nouveaux = 0
    nb_deja_archives = 0

    for nom in noms_attendus:
        chemin_source = dossier_source / nom
        if not chemin_source.is_file():
            continue

        format_source = _detecter_format(chemin_source)
        sha_source = calculer_sha256(chemin_source)

        candidat_principal = dossier_landing / nom
        candidat_versionne = dossier_landing / _nom_versionne(nom, sha_source)
        chemin_landing_retenu = None

        if (
            candidat_principal.is_file()
            and not _est_fichier_technique_ou_exclu(candidat_principal)
            and calculer_sha256(candidat_principal) == sha_source
        ):
            chemin_landing_retenu = candidat_principal
        elif (
            candidat_versionne.is_file()
            and not _est_fichier_technique_ou_exclu(candidat_versionne)
            and calculer_sha256(candidat_versionne) == sha_source
        ):
            chemin_landing_retenu = candidat_versionne

        if chemin_landing_retenu is None:
            # Fichier attendu absent ou ancien fichier obsolète non correspondant
            continue

        # Vérifie si cette empreinte est déjà archivée avec ses métadonnées dans Bronze
        sous_dossier_bronze = dossier_bronze / format_source.lower()
        archive_principale = sous_dossier_bronze / nom
        archive_versionnee = sous_dossier_bronze / _nom_versionne(nom, sha_source)

        deja_archive = False
        for archive_cand in (archive_principale, archive_versionnee):
            meta_cand = _chemin_metadonnees_pour_archive(archive_cand)
            if (
                archive_cand.is_file()
                and meta_cand.is_file()
                and calculer_sha256(archive_cand) == sha_source
            ):
                deja_archive = True
                break

        if deja_archive:
            nb_deja_archives += 1
        else:
            nb_nouveaux += 1

        entrees_valides.append({
            "nom_fichier": nom,
            "format": format_source,
            "chemin_source": _chemin_relatif(chemin_source, dossier_racine),
            "chemin_landing": _chemin_relatif(chemin_landing_retenu, dossier_racine),
            "sha256": sha_source,
            "nouvel_arrivage": not deja_archive,
        })

    pret = len(noms_attendus) > 0 and len(entrees_valides) == len(noms_attendus)
    return {
        "pret": pret,
        "nb_attendus": len(noms_attendus),
        "nb_trouves": len(entrees_valides),
        "nb_nouveaux": nb_nouveaux,
        "nb_deja_archives": nb_deja_archives,
        "fichiers": entrees_valides,
    }


def archiver_depuis_landing(
    chemin_source: Path | str,
    chemin_landing: Path | str,
    dossier_landing: Path = DOSSIER_LANDING_BATCH_DEFAUT,
    dossier_bronze: Path = DOSSIER_BRONZE_BATCH_DEFAUT,
    dossier_racine: Path = RACINE_PROJET,
    conflit_versionne_landing: bool = False,
    date_arrivee_connue: str | None = None,
    lever_si_erreur: bool = False,
) -> dict:
    """
    Archive un fichier déjà présent dans Landing vers Bronze et valide ses métadonnées.
    Permet de séparer l'étape dépôt Landing du traitement dynamique Bronze.
    """
    chemin_source = Path(chemin_source)
    chemin_landing = Path(chemin_landing)
    dossier_landing = Path(dossier_landing)
    dossier_bronze = Path(dossier_bronze)
    nom_fichier = chemin_source.name

    try:
        format_source = _detecter_format(chemin_source)
    except Exception as exc:
        if lever_si_erreur:
            raise RuntimeError(f"Erreur d'archivage pour '{nom_fichier}' : {exc}") from exc
        return {
            "nom_fichier": nom_fichier,
            "format": None,
            "statut": "erreur",
            "chemin_bronze": None,
            "chemin_metadonnees": None,
            "empreinte_sha256": None,
            "taille_octets": None,
            "date_arrivee": None,
            "conflit_versionne": False,
            "erreur": str(exc),
        }

    try:
        info_bronze = archiver_bronze(
            chemin_landing,
            format_source=format_source,
            dossier_bronze=dossier_bronze,
            nom_original=nom_fichier,
        )

        chemin_bronze = info_bronze["chemin_bronze"]
        chemin_meta = info_bronze["chemin_metadonnees"]
        conflit_versionne = bool(
            conflit_versionne_landing or info_bronze["conflit_versionne"]
        )

        if info_bronze["statut"] == "archive":
            date_arrivee = date_arrivee_connue or _lire_date_landing(
                dossier_landing, chemin_landing.name, info_bronze["sha256"]
            )
            if date_arrivee is None:
                raise ValueError(
                    f"Date initiale de réception en Landing introuvable pour '{nom_fichier}' "
                    f"(aucune date n'est inventée)."
                )
            meta = creer_metadonnees(
                nom_fichier=nom_fichier,
                format_source=format_source,
                date_arrivee=date_arrivee,
                date_archivage=info_bronze["date_archivage"],
                chemin_source=chemin_source,
                chemin_landing=chemin_landing,
                chemin_bronze=chemin_bronze,
                chemin_metadonnees=chemin_meta,
                sha256_fichier=info_bronze["sha256"],
                dossier_racine=dossier_racine,
                conflit_versionne=conflit_versionne,
            )
            date_arrivee_finale = meta["date_arrivee"]
        else:
            # Relance : lecture des métadonnées existantes sans modifier date_arrivee
            with open(chemin_meta, "r", encoding="utf-8") as f_meta:
                meta = json.load(f_meta)
            date_arrivee_finale = meta["date_arrivee"]

        sha_verifie, taille_verifiee = _verifier_integrite_archive(
            nom_fichier=nom_fichier,
            format_source=format_source,
            chemin_source=chemin_source,
            chemin_landing=chemin_landing,
            chemin_bronze=chemin_bronze,
            chemin_metadonnees=chemin_meta,
            dossier_racine=dossier_racine,
        )

        return {
            "nom_fichier": nom_fichier,
            "format": format_source,
            "statut": info_bronze["statut"],
            "chemin_bronze": _chemin_relatif(chemin_bronze, dossier_racine),
            "chemin_metadonnees": _chemin_relatif(chemin_meta, dossier_racine),
            "empreinte_sha256": sha_verifie,
            "taille_octets": taille_verifiee,
            "date_arrivee": date_arrivee_finale,
            "conflit_versionne": conflit_versionne,
            "erreur": None,
        }

    except Exception as exc:
        if lever_si_erreur:
            raise RuntimeError(f"Erreur d'archivage pour '{nom_fichier}' : {exc}") from exc
        return {
            "nom_fichier": nom_fichier,
            "format": format_source,
            "statut": "erreur",
            "chemin_bronze": None,
            "chemin_metadonnees": None,
            "empreinte_sha256": None,
            "taille_octets": None,
            "date_arrivee": None,
            "conflit_versionne": False,
            "erreur": str(exc),
        }


def ingerer_fichier(
    chemin_source: Path | str,
    dossier_landing: Path = DOSSIER_LANDING_BATCH_DEFAUT,
    dossier_bronze: Path = DOSSIER_BRONZE_BATCH_DEFAUT,
    dossier_racine: Path = RACINE_PROJET,
    lever_si_erreur: bool = False,
) -> dict:
    """
    Exécute l'ingestion complète d'un fichier (Source -> Landing -> Bronze + métadonnées)
    et retourne un dictionnaire récapitulatif sérialisable en JSON.
    """
    chemin_source = Path(chemin_source)
    nom_fichier = chemin_source.name

    try:
        format_source = _detecter_format(chemin_source)
        info_landing = deposer_landing(chemin_source, dossier_landing=dossier_landing)
    except Exception as exc:
        if lever_si_erreur:
            raise RuntimeError(f"Erreur d'ingestion pour '{nom_fichier}' : {exc}") from exc
        return {
            "nom_fichier": nom_fichier,
            "format": FORMATS_SUPPORTES.get(chemin_source.suffix.lower()),
            "statut": "erreur",
            "chemin_bronze": None,
            "chemin_metadonnees": None,
            "empreinte_sha256": None,
            "taille_octets": None,
            "date_arrivee": None,
            "conflit_versionne": False,
            "erreur": str(exc),
        }

    return archiver_depuis_landing(
        chemin_source=chemin_source,
        chemin_landing=info_landing["chemin_landing"],
        dossier_landing=dossier_landing,
        dossier_bronze=dossier_bronze,
        dossier_racine=dossier_racine,
        conflit_versionne_landing=info_landing["conflit_versionne"],
        date_arrivee_connue=info_landing["date_arrivee"],
        lever_si_erreur=lever_si_erreur,
    )


def ingerer_batch(
    sources: list[Path] | None = None,
    dossier_source: Path = DOSSIER_SOURCE_DEFAUT,
    dossier_landing: Path = DOSSIER_LANDING_BATCH_DEFAUT,
    dossier_bronze: Path = DOSSIER_BRONZE_BATCH_DEFAUT,
    dossier_racine: Path = RACINE_PROJET,
) -> list[dict]:
    """Ingère une liste de fichiers Batch et retourne tous les résultats."""
    liste_sources = sources if sources is not None else lister_sources(dossier_source=dossier_source)
    resultats = []
    for chemin_fichier in liste_sources:
        resultat = ingerer_fichier(
            chemin_source=chemin_fichier,
            dossier_landing=dossier_landing,
            dossier_bronze=dossier_bronze,
            dossier_racine=dossier_racine,
        )
        resultats.append(resultat)
    return resultats


# ==============================================================================
# 3. Contrôles de lecture uniquement sur les 3 fichiers valides (tests)
# ==============================================================================
def verifier_fichiers_valides_bronze(
    dossier_bronze: Path = DOSSIER_BRONZE_BATCH_DEFAUT,
) -> dict:
    """
    Vérifie à des fins de test uniquement les 3 archives valides (CSV, TXT, JSON)
    sans modifier les fichiers et sans tenter de parser les 6 fichiers invalides.
    """
    chemin_csv = dossier_bronze / "csv" / "releves.csv"
    chemin_txt = dossier_bronze / "txt" / "releves.txt"
    chemin_json = dossier_bronze / "json" / "releves.json"

    colonnes_attendues = list(COLONNES_ATTENDUES)

    # 1) Lecture CSV (séparateur ',')
    with open(chemin_csv, "r", encoding="utf-8", newline="") as f_csv:
        lecteur_csv = csv.DictReader(f_csv, delimiter=",")
        colonnes_csv = list(lecteur_csv.fieldnames or [])
        lignes_csv = list(lecteur_csv)
    assert len(lignes_csv) == 4000 and colonnes_csv == colonnes_attendues

    # 2) Lecture TXT (séparateur '|')
    with open(chemin_txt, "r", encoding="utf-8", newline="") as f_txt:
        lecteur_txt = csv.DictReader(f_txt, delimiter="|")
        colonnes_txt = list(lecteur_txt.fieldnames or [])
        lignes_txt = list(lecteur_txt)
    assert len(lignes_txt) == 2000 and colonnes_txt == colonnes_attendues

    # 3) Lecture JSON (liste d'objets) et vérification des 16 clés de CHAQUE objet
    with open(chemin_json, "r", encoding="utf-8") as f_json:
        lignes_json = json.load(f_json)
    assert isinstance(lignes_json, list) and len(lignes_json) == 2000
    for indice, objet in enumerate(lignes_json):
        assert isinstance(objet, dict), f"Objet JSON invalide à l'index {indice}"
        assert len(objet) == 16 and list(objet.keys()) == colonnes_attendues, (
            f"Schéma JSON inattendu à l'index {indice} : {list(objet.keys())}"
        )

    # 4) Unicité globale et absence de chevauchement des UDI (8 000 relevés)
    udis_csv = {int(ligne["UDI"]) for ligne in lignes_csv}
    udis_txt = {int(ligne["UDI"]) for ligne in lignes_txt}
    udis_json = {int(ligne["UDI"]) for ligne in lignes_json}

    assert len(udis_csv) == 4000
    assert len(udis_txt) == 2000
    assert len(udis_json) == 2000
    assert udis_csv.isdisjoint(udis_txt)
    assert udis_csv.isdisjoint(udis_json)
    assert udis_txt.isdisjoint(udis_json)

    udis_tous = udis_csv | udis_txt | udis_json
    assert len(udis_tous) == 8000

    return {
        "csv_releves": len(lignes_csv),
        "csv_colonnes": len(colonnes_csv),
        "txt_releves": len(lignes_txt),
        "txt_colonnes": len(colonnes_txt),
        "json_releves": len(lignes_json),
        "json_cles": len(lignes_json[0].keys()),
        "total_releves": len(lignes_csv) + len(lignes_txt) + len(lignes_json),
        "udi_uniques": len(udis_tous),
        "chevauchement": False,
    }


# ==============================================================================
# 4. Point d'entrée principal (aucune exécution à l'import)
# ==============================================================================
if __name__ == "__main__":
    print("=" * 80)
    print("PHASE 2 - ÉTAPE 2 : INGESTION BATCH MULTISOURCE (CSV, TXT, JSON)")
    print("=" * 80)

    resultats_ingestion = ingerer_batch()

    for res in resultats_ingestion:
        print(
            f"- {res['nom_fichier']:<24} | {str(res['format']):<4} | "
            f"statut={res['statut']:<12} | taille={res['taille_octets']} o | "
            f"sha256={str(res['empreinte_sha256'])[:12]}..."
        )
        if res["erreur"] is not None:
            print(f"  ERREUR : {res['erreur']}")

    nb_erreurs = sum(1 for r in resultats_ingestion if r["statut"] == "erreur")
    assert nb_erreurs == 0, f"{nb_erreurs} erreur(s) rencontrée(s) pendant l'ingestion Batch"

    resume_valides = verifier_fichiers_valides_bronze()
    print("\n--- Contrôle des 3 sources valides archivées dans Bronze ---")
    print(
        f"CSV  : {resume_valides['csv_releves']} relevés, {resume_valides['csv_colonnes']} colonnes\n"
        f"TXT  : {resume_valides['txt_releves']} relevés, {resume_valides['txt_colonnes']} colonnes\n"
        f"JSON : {resume_valides['json_releves']} relevés, {resume_valides['json_cles']} clés\n"
        f"Total : {resume_valides['total_releves']} relevés | "
        f"UDI uniques : {resume_valides['udi_uniques']} | "
        f"Chevauchement : {resume_valides['chevauchement']}"
    )
