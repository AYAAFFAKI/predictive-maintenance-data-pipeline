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
import shutil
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
def lister_sources(
    dossier_source: Path = DOSSIER_SOURCE_DEFAUT,
    fichiers_autorises: tuple[str, ...] = FICHIERS_BATCH_AUTORISES,
    retourner_chaines: bool = False,
) -> list[Path] | list[str]:
    """
    Retourne la liste des chemins des fichiers Batch autorisés.

    L'option `retourner_chaines=True` facilite le passage via XCom pour le
    Dynamic Task Mapping dans Airflow.
    """
    dossier_source = Path(dossier_source)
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


def _chemin_registre_landing(dossier_landing: Path) -> Path:
    """Retourne le chemin du registre persistant des dates de réception Landing."""
    return dossier_landing.parent / f".{dossier_landing.name}_arrivees.json"


def _charger_registre_landing(chemin_registre: Path) -> dict[str, str]:
    """Charge le registre des dates de réception Landing s'il existe."""
    if not chemin_registre.is_file():
        return {}
    with open(chemin_registre, "r", encoding="utf-8") as fichier:
        donnees = json.load(fichier)
    if not isinstance(donnees, dict):
        raise ValueError(f"Registre Landing invalide : {chemin_registre}")
    return donnees


def _enregistrer_date_landing(
    chemin_registre: Path,
    nom_fichier_landing: str,
    sha256_fichier: str,
    date_utc: str,
) -> None:
    """Persiste la date initiale de réception en Landing pour un fichier et son SHA-256."""
    registre = _charger_registre_landing(chemin_registre)
    cle = f"{nom_fichier_landing}::{sha256_fichier}"
    if cle not in registre:
        registre[cle] = date_utc
        with open(chemin_registre, "w", encoding="utf-8") as fichier:
            json.dump(registre, fichier, indent=2, ensure_ascii=False)


def deposer_landing(
    chemin_source: Path | str,
    dossier_landing: Path = DOSSIER_LANDING_BATCH_DEFAUT,
) -> dict:
    """
    Copie un fichier source vers la zone Landing sans modifier la source.

    - Si le fichier n'existe pas encore dans Landing : copie directe et enregistrement
      persistant de sa date initiale de réception.
    - S'il existe déjà avec la même empreinte SHA-256 : aucun écrasement et
      réutilisation de la date de réception persistée (ou None si absente).
    - S'il existe déjà avec un contenu différent : versionnement par préfixe SHA-256,
      avec détection explicite de collision si le fichier versionné cible existe
      déjà avec une empreinte différente (aucun écrasement).
    """
    chemin_source = Path(chemin_source)
    dossier_landing = Path(dossier_landing)
    if not chemin_source.is_file():
        raise FileNotFoundError(f"Fichier source introuvable : {chemin_source}")

    dossier_landing.mkdir(parents=True, exist_ok=True)
    chemin_registre = _chemin_registre_landing(dossier_landing)
    registre = _charger_registre_landing(chemin_registre)

    sha256_source = calculer_sha256(chemin_source)
    chemin_cible = dossier_landing / chemin_source.name
    conflit_versionne = False

    if chemin_cible.exists():
        sha256_existant = calculer_sha256(chemin_cible)
        if sha256_existant == sha256_source:
            statut_landing = "deja_present"
            date_reception_utc = registre.get(f"{chemin_cible.name}::{sha256_source}")
        else:
            # Conflit de nom avec contenu différent : versionnement déterministe par SHA-256
            conflit_versionne = True
            chemin_cible = dossier_landing / _nom_versionne(chemin_source.name, sha256_source)
            if chemin_cible.exists():
                sha256_version_existante = calculer_sha256(chemin_cible)
                if sha256_version_existante != sha256_source:
                    raise FileExistsError(
                        f"Collision détectée dans Landing sur '{chemin_cible}' : "
                        f"un fichier versionné existe déjà avec une empreinte SHA-256 différente."
                    )
                statut_landing = "deja_present"
                date_reception_utc = registre.get(f"{chemin_cible.name}::{sha256_source}")
            else:
                shutil.copy2(chemin_source, chemin_cible)
                statut_landing = "depose_versionne"
                date_reception_utc = datetime.now(timezone.utc).isoformat(timespec="seconds")
                _enregistrer_date_landing(
                    chemin_registre, chemin_cible.name, sha256_source, date_reception_utc
                )
    else:
        shutil.copy2(chemin_source, chemin_cible)
        statut_landing = "depose"
        date_reception_utc = datetime.now(timezone.utc).isoformat(timespec="seconds")
        _enregistrer_date_landing(
            chemin_registre, chemin_cible.name, sha256_source, date_reception_utc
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

    # Copie binaire exacte vers Bronze
    shutil.copy2(chemin_landing, chemin_archive)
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
    """Crée et enregistre le fichier JSON de métadonnées séparé pour une archive Bronze."""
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
    with open(chemin_metadonnees, "w", encoding="utf-8") as fichier_meta:
        json.dump(metadonnees, fichier_meta, indent=2, ensure_ascii=False)
    return metadonnees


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

    Pour une tâche Airflow en Dynamic Task Mapping avec Retry, passer
    `lever_si_erreur=True` afin qu'une erreur technique fasse échouer la tâche.
    """
    chemin_source = Path(chemin_source)
    nom_fichier = chemin_source.name

    try:
        format_source = _detecter_format(chemin_source)
    except Exception as exc:
        if lever_si_erreur:
            raise RuntimeError(f"Erreur d'ingestion pour '{nom_fichier}' : {exc}") from exc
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
        info_landing = deposer_landing(chemin_source, dossier_landing=dossier_landing)
        info_bronze = archiver_bronze(
            info_landing["chemin_landing"],
            format_source=format_source,
            dossier_bronze=dossier_bronze,
            nom_original=nom_fichier,
        )

        chemin_bronze = info_bronze["chemin_bronze"]
        chemin_meta = info_bronze["chemin_metadonnees"]
        conflit_versionne = bool(
            info_landing["conflit_versionne"] or info_bronze["conflit_versionne"]
        )

        if info_bronze["statut"] == "archive":
            if info_landing["date_arrivee"] is None:
                raise ValueError(
                    f"Date initiale de réception en Landing introuvable pour '{nom_fichier}' "
                    f"(aucune date n'est inventée)."
                )
            meta = creer_metadonnees(
                nom_fichier=nom_fichier,
                format_source=format_source,
                date_arrivee=info_landing["date_arrivee"],
                date_archivage=info_bronze["date_archivage"],
                chemin_source=chemin_source,
                chemin_landing=info_landing["chemin_landing"],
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
            chemin_landing=info_landing["chemin_landing"],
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
            raise RuntimeError(f"Erreur d'ingestion pour '{nom_fichier}' : {exc}") from exc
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
