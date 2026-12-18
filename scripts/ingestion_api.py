"""
Phase 2 - Étape 3 : Ingestion API REST (serveur Flask mock-api).

Ce module fournit des fonctions simples, réutilisables et idempotentes pour :
1. Vérifier la disponibilité du serveur Flask via GET /health.
2. Récupérer les pages paginées via GET /releves?page=<n>.
3. Conserver les corps de réponses HTTP bruts (à l'octet près) dans data/landing/api/.
4. Archiver ces réponses brutes dans data/bronze/api/ avec écritures atomiques.
5. Générer des métadonnées de provenance séparées (UTC, chemins relatifs, HTTP).

L'import de ce module ne déclenche aucune requête HTTP ni aucune ingestion :
l'exécution démonstrative est placée sous `if __name__ == "__main__":`.
"""

import hashlib
import json
import os
import shutil
import socket
import tempfile
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.ingestion_batch import (
        COLONNES_ATTENDUES,
        _chemin_relatif,
        _nom_versionne,
        calculer_sha256,
    )
except ModuleNotFoundError:
    from ingestion_batch import (
        COLONNES_ATTENDUES,
        _chemin_relatif,
        _nom_versionne,
        calculer_sha256,
    )


# ==============================================================================
# 1. Configuration par défaut (chemins et URL configurables)
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent

DOSSIER_LANDING_API_DEFAUT = RACINE_PROJET / "data" / "landing" / "api"
DOSSIER_BRONZE_API_DEFAUT = RACINE_PROJET / "data" / "bronze" / "api"

PAGES_API_DEFAUT = (1, 2, 3)
URL_API_DEFAUT = "http://localhost:5000"
TIMEOUT_API_DEFAUT = 5.0


# ==============================================================================
# 2. Fonctions utilitaires internes (SHA-256, écriture atomique, registre API)
# ==============================================================================
def _calculer_sha256_octets(contenu_octets: bytes) -> str:
    """Calcule l'empreinte SHA-256 d'un flux d'octets en mémoire."""
    return hashlib.sha256(contenu_octets).hexdigest()


def _resoudre_url_api(base_url: str | None = None) -> str:
    """Retourne l'URL de base de l'API (paramètre > variable MOCK_API_URL > défaut)."""
    url = base_url or os.environ.get("MOCK_API_URL", URL_API_DEFAUT)
    return url.rstrip("/")


def _ecriture_atomique_octets(chemin_cible: Path, contenu_octets: bytes) -> None:
    """Écrit des octets dans un fichier temporaire avant remplacement atomique."""
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=chemin_cible.suffix,
        dir=str(chemin_cible.parent),
    )
    try:
        with os.fdopen(fd, "wb") as fichier_temp:
            fichier_temp.write(contenu_octets)
        os.replace(chemin_temp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise


def _ecriture_atomique_copie(chemin_source: Path, chemin_cible: Path) -> None:
    """Copie un fichier vers un fichier temporaire puis remplace la cible atomiquement."""
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=chemin_cible.suffix,
        dir=str(chemin_cible.parent),
    )
    os.close(fd)
    try:
        shutil.copy2(chemin_source, chemin_temp)
        os.replace(chemin_temp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise


def _chemin_registre_api(dossier_landing: Path) -> Path:
    """Retourne un registre persistant distinct pour les arrivées API dans Landing."""
    return dossier_landing.parent / f".{dossier_landing.name}_arrivees.json"


def _charger_registre_api(chemin_registre: Path) -> dict[str, str]:
    """Charge le registre des dates de réception API s'il existe."""
    if not chemin_registre.is_file():
        return {}
    with open(chemin_registre, "r", encoding="utf-8") as fichier:
        donnees = json.load(fichier)
    if not isinstance(donnees, dict):
        raise ValueError(f"Registre API invalide : {chemin_registre}")
    return donnees


def _enregistrer_date_api(
    chemin_registre: Path,
    nom_fichier: str,
    sha256_fichier: str,
    date_utc: str,
) -> None:
    """Persiste la date initiale de réception API en Landing."""
    registre = _charger_registre_api(chemin_registre)
    cle = f"{nom_fichier}::{sha256_fichier}"
    if cle not in registre:
        registre[cle] = date_utc
        _ecriture_atomique_octets(
            chemin_registre,
            json.dumps(registre, indent=2, ensure_ascii=False).encode("utf-8"),
        )


def _chemin_metadonnees_api(chemin_archive: Path) -> Path:
    """Retourne le chemin du fichier JSON de métadonnées associé à une archive API."""
    return chemin_archive.parent / f"{chemin_archive.stem}_metadata.json"


# ==============================================================================
# 3. Fonctions principales d'ingestion API REST
# ==============================================================================
def verifier_api(
    base_url: str | None = None,
    timeout: float = TIMEOUT_API_DEFAUT,
) -> dict:
    """Vérifie la disponibilité du serveur REST Flask via GET /health."""
    url_base = _resoudre_url_api(base_url)
    url_health = f"{url_base}/health"

    try:
        with urllib.request.urlopen(url_health, timeout=timeout) as reponse:
            code_http = int(reponse.status)
            contenu = reponse.read().decode("utf-8")
            corps = json.loads(contenu)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"Échec /health ({url_health}) : HTTP {exc.code}") from exc
    except (urllib.error.URLError, TimeoutError, socket.timeout) as exc:
        raise ConnectionError(f"API inaccessible sur {url_health} : {exc}") from exc

    if code_http != 200 or corps.get("status") != "ok":
        raise RuntimeError(f"Réponse /health inattendue ({code_http}) : {corps}")

    return {"url": url_health, "code_http": code_http, "reponse": corps}


def recuperer_page(
    numero_page: int,
    base_url: str | None = None,
    mode: str = "normal",
    timeout: float = TIMEOUT_API_DEFAUT,
) -> dict:
    """
    Effectue un GET HTTP vers /releves et retourne les octets exacts de la réponse.

    Gère explicitement HTTP 400/404/500/503, Timeout et erreurs de connexion.
    """
    url_base = _resoudre_url_api(base_url)
    if mode and mode != "normal":
        url = f"{url_base}/releves?page={numero_page}&mode={mode}"
    else:
        url = f"{url_base}/releves?page={numero_page}"

    try:
        with urllib.request.urlopen(url, timeout=timeout) as reponse:
            contenu_octets = reponse.read()
            code_http = int(reponse.status)
            content_type = reponse.headers.get("Content-Type", "application/json")
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8", errors="replace")
        except Exception:
            detail = str(exc.reason)
        if exc.code == 503:
            raise RuntimeError(
                f"HTTP 503 Service Unavailable sur {url} : {detail}"
            ) from exc
        if exc.code in (400, 404, 500):
            raise RuntimeError(
                f"HTTP {exc.code} reçu sur {url} : {detail}"
            ) from exc
        raise RuntimeError(f"Erreur HTTP {exc.code} sur {url} : {detail}") from exc
    except (TimeoutError, socket.timeout) as exc:
        raise TimeoutError(
            f"Délai maximal ({timeout}s) dépassé lors de l'appel à {url}"
        ) from exc
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, (TimeoutError, socket.timeout)):
            raise TimeoutError(
                f"Délai maximal ({timeout}s) dépassé lors de l'appel à {url}"
            ) from exc
        raise ConnectionError(
            f"Erreur de connexion lors de l'appel à {url} : {exc.reason}"
        ) from exc

    if code_http != 200:
        raise RuntimeError(f"Code HTTP inattendu {code_http} sur {url}")

    return {
        "numero_page": numero_page,
        "url_source": url,
        "code_http": code_http,
        "content_type": content_type,
        "contenu_octets": contenu_octets,
        "sha256": _calculer_sha256_octets(contenu_octets),
        "taille_octets": len(contenu_octets),
    }


def deposer_page_landing(
    numero_page: int,
    contenu_octets: bytes,
    dossier_landing: Path = DOSSIER_LANDING_API_DEFAUT,
) -> dict:
    """
    Dépose la réponse HTTP brute (sans reformatage) dans data/landing/api/.

    Préserve la date initiale de réception via un registre dédié (.api_arrivees.json)
    et protège contre tout écrasement en cas de contenu différent ou de collision.
    """
    dossier_landing = Path(dossier_landing)
    dossier_landing.mkdir(parents=True, exist_ok=True)

    nom_fichier = f"page_{numero_page}.json"
    chemin_cible = dossier_landing / nom_fichier
    chemin_registre = _chemin_registre_api(dossier_landing)
    registre = _charger_registre_api(chemin_registre)

    sha256_reponse = _calculer_sha256_octets(contenu_octets)
    conflit_versionne = False

    if chemin_cible.exists():
        sha256_existant = calculer_sha256(chemin_cible)
        if sha256_existant == sha256_reponse:
            statut_landing = "deja_present"
            date_arrivee = registre.get(f"{chemin_cible.name}::{sha256_reponse}")
        else:
            conflit_versionne = True
            chemin_cible = dossier_landing / _nom_versionne(nom_fichier, sha256_reponse)
            if chemin_cible.exists():
                if calculer_sha256(chemin_cible) != sha256_reponse:
                    raise FileExistsError(
                        f"Collision détectée dans Landing API sur '{chemin_cible}' : "
                        f"un fichier versionné existe déjà avec un SHA-256 différent."
                    )
                statut_landing = "deja_present"
                date_arrivee = registre.get(f"{chemin_cible.name}::{sha256_reponse}")
            else:
                _ecriture_atomique_octets(chemin_cible, contenu_octets)
                statut_landing = "depose_versionne"
                date_arrivee = datetime.now(timezone.utc).isoformat(timespec="seconds")
                _enregistrer_date_api(
                    chemin_registre, chemin_cible.name, sha256_reponse, date_arrivee
                )
    else:
        _ecriture_atomique_octets(chemin_cible, contenu_octets)
        statut_landing = "depose"
        date_arrivee = datetime.now(timezone.utc).isoformat(timespec="seconds")
        _enregistrer_date_api(
            chemin_registre, chemin_cible.name, sha256_reponse, date_arrivee
        )

    return {
        "nom_fichier": nom_fichier,
        "chemin_landing": chemin_cible,
        "sha256": sha256_reponse,
        "date_arrivee": date_arrivee,
        "statut_landing": statut_landing,
        "conflit_versionne": conflit_versionne,
    }


def archiver_page_bronze(
    chemin_landing: Path,
    numero_page: int,
    dossier_bronze: Path = DOSSIER_BRONZE_API_DEFAUT,
) -> dict:
    """
    Archive le fichier reçu dans data/bronze/api/ par écriture atomique.

    Gère l'idempotence, le versionnement en cas de conflit de contenu et la
    détection d'une archive orpheline sans fichier de métadonnées.
    """
    chemin_landing = Path(chemin_landing)
    dossier_bronze = Path(dossier_bronze)
    if not chemin_landing.is_file():
        raise FileNotFoundError(f"Fichier Landing API introuvable : {chemin_landing}")

    dossier_bronze.mkdir(parents=True, exist_ok=True)
    nom_base = f"page_{numero_page}.json"
    sha256_landing = calculer_sha256(chemin_landing)
    chemin_archive = dossier_bronze / nom_base
    chemin_meta = _chemin_metadonnees_api(chemin_archive)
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

        conflit_versionne = True
        chemin_archive = dossier_bronze / _nom_versionne(nom_base, sha256_landing)
        chemin_meta = _chemin_metadonnees_api(chemin_archive)

        if chemin_archive.exists():
            if calculer_sha256(chemin_archive) != sha256_landing:
                raise FileExistsError(
                    f"Collision inattendue sur l'archive API versionnée '{chemin_archive}'."
                )
            if not chemin_meta.is_file():
                raise FileNotFoundError(
                    f"Incohérence détectée : l'archive API versionnée '{chemin_archive}' "
                    f"existe sans métadonnées ({chemin_meta})."
                )
            return {
                "chemin_bronze": chemin_archive,
                "chemin_metadonnees": chemin_meta,
                "sha256": sha256_landing,
                "statut": "deja_archive",
                "conflit_versionne": True,
            }

    _ecriture_atomique_copie(chemin_landing, chemin_archive)
    date_archivage_utc = datetime.now(timezone.utc).isoformat(timespec="seconds")

    return {
        "chemin_bronze": chemin_archive,
        "chemin_metadonnees": chemin_meta,
        "sha256": sha256_landing,
        "date_archivage": date_archivage_utc,
        "statut": "archive",
        "conflit_versionne": conflit_versionne,
    }


def creer_metadonnees_api(
    nom_fichier: str,
    date_arrivee: str,
    date_archivage: str,
    chemin_landing: Path,
    chemin_bronze: Path,
    chemin_metadonnees: Path,
    sha256_fichier: str,
    url_source: str,
    numero_page: int,
    code_http: int,
    content_type: str,
    dossier_racine: Path = RACINE_PROJET,
    conflit_versionne: bool = False,
) -> dict:
    """Crée et écrit atomiquement le fichier JSON de métadonnées pour une page API."""
    metadonnees = {
        "nom_fichier": nom_fichier,
        "source": "API",
        "mode_ingestion": "api",
        "date_arrivee": date_arrivee,
        "date_archivage": date_archivage,
        "taille_octets": Path(chemin_bronze).stat().st_size,
        "chemin_landing": _chemin_relatif(chemin_landing, dossier_racine),
        "chemin_bronze": _chemin_relatif(chemin_bronze, dossier_racine),
        "empreinte_sha256": sha256_fichier,
        "url_source": url_source,
        "numero_page": numero_page,
        "code_http": code_http,
        "content_type": content_type,
        "conflit_versionne": conflit_versionne,
    }
    _ecriture_atomique_octets(
        chemin_metadonnees,
        json.dumps(metadonnees, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    return metadonnees


def _verifier_integrite_archive_api(
    nom_fichier: str,
    numero_page: int,
    sha256_http: str,
    taille_http: int,
    chemin_landing: Path,
    chemin_bronze: Path,
    chemin_metadonnees: Path,
    dossier_racine: Path,
) -> None:
    """Vérifie SHA-256 (HTTP = Landing = Bronze), tailles et cohérence des métadonnées."""
    sha_landing = calculer_sha256(chemin_landing)
    sha_bronze = calculer_sha256(chemin_bronze)
    taille_landing = chemin_landing.stat().st_size
    taille_bronze = chemin_bronze.stat().st_size

    assert sha256_http == sha_landing == sha_bronze, (
        f"Empreintes SHA-256 différentes pour {nom_fichier}"
    )
    assert taille_http == taille_landing == taille_bronze, (
        f"Tailles différentes pour {nom_fichier}"
    )
    assert chemin_metadonnees.is_file(), (
        f"Métadonnées manquantes : {chemin_metadonnees}"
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
        "chemin_landing",
        "chemin_bronze",
        "empreinte_sha256",
        "url_source",
        "numero_page",
        "code_http",
        "content_type",
    }
    assert cles_requises.issubset(meta.keys()), (
        f"Clés manquantes dans les métadonnées de {nom_fichier}"
    )
    assert meta["nom_fichier"] == nom_fichier
    assert meta["source"] == "API"
    assert meta["mode_ingestion"] == "api"
    assert meta["numero_page"] == numero_page
    assert meta["code_http"] == 200
    assert meta["chemin_landing"] == _chemin_relatif(chemin_landing, dossier_racine)
    assert meta["chemin_bronze"] == _chemin_relatif(chemin_bronze, dossier_racine)
    assert meta["taille_octets"] == taille_bronze
    assert meta["empreinte_sha256"] == sha_bronze

    dt_arrivee = datetime.fromisoformat(meta["date_arrivee"])
    dt_archivage = datetime.fromisoformat(meta["date_archivage"])
    assert dt_arrivee.tzinfo is not None and dt_archivage.tzinfo is not None
    assert dt_arrivee <= dt_archivage


def ingerer_page(
    numero_page: int,
    base_url: str | None = None,
    mode: str = "normal",
    timeout: float = TIMEOUT_API_DEFAUT,
    dossier_landing: Path = DOSSIER_LANDING_API_DEFAUT,
    dossier_bronze: Path = DOSSIER_BRONZE_API_DEFAUT,
    dossier_racine: Path = RACINE_PROJET,
    lever_si_erreur: bool = False,
) -> dict:
    """
    Récupère une page HTTP depuis l'API Flask, la dépose dans Landing, l'archive
    brute dans Bronze avec ses métadonnées et vérifie la validité du JSON archivé.
    """
    nom_fichier = f"page_{numero_page}.json"
    chemin_bronze_rel = None
    chemin_meta_rel = None
    sha_archive = None
    taille_archive = None
    date_arrivee_finale = None
    code_http = None
    conflit_versionne = False

    try:
        reponse_http = recuperer_page(
            numero_page=numero_page,
            base_url=base_url,
            mode=mode,
            timeout=timeout,
        )
        code_http = reponse_http["code_http"]

        info_landing = deposer_page_landing(
            numero_page=numero_page,
            contenu_octets=reponse_http["contenu_octets"],
            dossier_landing=dossier_landing,
        )
        info_bronze = archiver_page_bronze(
            chemin_landing=info_landing["chemin_landing"],
            numero_page=numero_page,
            dossier_bronze=dossier_bronze,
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
            meta = creer_metadonnees_api(
                nom_fichier=nom_fichier,
                date_arrivee=info_landing["date_arrivee"],
                date_archivage=info_bronze["date_archivage"],
                chemin_landing=info_landing["chemin_landing"],
                chemin_bronze=chemin_bronze,
                chemin_metadonnees=chemin_meta,
                sha256_fichier=info_bronze["sha256"],
                url_source=reponse_http["url_source"],
                numero_page=numero_page,
                code_http=code_http,
                content_type=reponse_http["content_type"],
                dossier_racine=dossier_racine,
                conflit_versionne=conflit_versionne,
            )
            date_arrivee_finale = meta["date_arrivee"]
        else:
            with open(chemin_meta, "r", encoding="utf-8") as f_meta:
                meta = json.load(f_meta)
            date_arrivee_finale = meta["date_arrivee"]

        _verifier_integrite_archive_api(
            nom_fichier=nom_fichier,
            numero_page=numero_page,
            sha256_http=reponse_http["sha256"],
            taille_http=reponse_http["taille_octets"],
            chemin_landing=info_landing["chemin_landing"],
            chemin_bronze=chemin_bronze,
            chemin_metadonnees=chemin_meta,
            dossier_racine=dossier_racine,
        )

        chemin_bronze_rel = _chemin_relatif(chemin_bronze, dossier_racine)
        chemin_meta_rel = _chemin_relatif(chemin_meta, dossier_racine)
        sha_archive = info_bronze["sha256"]
        taille_archive = reponse_http["taille_octets"]

        # Si HTTP 200 contient un JSON mal formé, l'archive brute reste conservée
        # dans Bronze pour les contrats de données, mais la vérification échoue.
        try:
            donnees_json = json.loads(reponse_http["contenu_octets"].decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(
                f"Réponse HTTP 200 archivée brute dans Bronze mais JSON mal formé : {exc}"
            ) from exc

        nb_releves = len(donnees_json) if isinstance(donnees_json, list) else 0

        return {
            "nom_fichier": nom_fichier,
            "numero_page": numero_page,
            "source": "API",
            "statut": info_bronze["statut"],
            "code_http": code_http,
            "nb_releves": nb_releves,
            "chemin_bronze": chemin_bronze_rel,
            "chemin_metadonnees": chemin_meta_rel,
            "empreinte_sha256": sha_archive,
            "taille_octets": taille_archive,
            "date_arrivee": date_arrivee_finale,
            "conflit_versionne": conflit_versionne,
            "erreur": None,
        }

    except Exception as exc:
        if lever_si_erreur:
            raise RuntimeError(f"Erreur ingestion API ({nom_fichier}) : {exc}") from exc
        return {
            "nom_fichier": nom_fichier,
            "numero_page": numero_page,
            "source": "API",
            "statut": "erreur",
            "code_http": code_http,
            "nb_releves": 0,
            "chemin_bronze": chemin_bronze_rel,
            "chemin_metadonnees": chemin_meta_rel,
            "empreinte_sha256": sha_archive,
            "taille_octets": taille_archive,
            "date_arrivee": date_arrivee_finale,
            "conflit_versionne": conflit_versionne,
            "erreur": str(exc),
        }


def ingerer_api(
    pages: tuple[int, ...] | list[int] = PAGES_API_DEFAUT,
    base_url: str | None = None,
    mode: str = "normal",
    timeout: float = TIMEOUT_API_DEFAUT,
    dossier_landing: Path = DOSSIER_LANDING_API_DEFAUT,
    dossier_bronze: Path = DOSSIER_BRONZE_API_DEFAUT,
    dossier_racine: Path = RACINE_PROJET,
    verifier_sante: bool = True,
    lever_si_erreur: bool = False,
) -> list[dict]:
    """Vérifie l'API (/health) puis ingère toutes les pages demandées."""
    if verifier_sante:
        try:
            verifier_api(base_url=base_url, timeout=timeout)
        except Exception as exc:
            if lever_si_erreur:
                raise RuntimeError(f"Serveur API indisponible : {exc}") from exc
            return [
                {
                    "nom_fichier": f"page_{p}.json",
                    "numero_page": p,
                    "source": "API",
                    "statut": "erreur",
                    "code_http": None,
                    "nb_releves": 0,
                    "chemin_bronze": None,
                    "chemin_metadonnees": None,
                    "empreinte_sha256": None,
                    "taille_octets": None,
                    "date_arrivee": None,
                    "conflit_versionne": False,
                    "erreur": str(exc),
                }
                for p in pages
            ]

    resultats = []
    for numero_page in pages:
        resultat = ingerer_page(
            numero_page=numero_page,
            base_url=base_url,
            mode=mode,
            timeout=timeout,
            dossier_landing=dossier_landing,
            dossier_bronze=dossier_bronze,
            dossier_racine=dossier_racine,
            lever_si_erreur=lever_si_erreur,
        )
        resultats.append(resultat)
    return resultats


# ==============================================================================
# 4. Vérification des archives API dans Bronze
# ==============================================================================
def verifier_archives_api(
    dossier_bronze: Path = DOSSIER_BRONZE_API_DEFAUT,
    pages: tuple[int, ...] | list[int] = PAGES_API_DEFAUT,
) -> dict:
    """
    Vérifie les archives JSON stockées dans data/bronze/api/ :
    nombre de relevés par page, 16 clés exactes sur chaque objet, 2 000 UDI uniques
    compris entre 8001 et 10000 et absence de chevauchement.
    """
    dossier_bronze = Path(dossier_bronze)
    colonnes_attendues = list(COLONNES_ATTENDUES)
    attendus_par_page = {1: 1000, 2: 500, 3: 500}

    ensembles_udi = []
    releves_par_page = {}

    for numero_page in pages:
        chemin_archive = dossier_bronze / f"page_{numero_page}.json"
        chemin_meta = _chemin_metadonnees_api(chemin_archive)

        assert chemin_archive.is_file(), f"Archive Bronze absente : {chemin_archive}"
        assert chemin_meta.is_file(), f"Métadonnées absentes : {chemin_meta}"

        with open(chemin_archive, "r", encoding="utf-8") as f_page:
            objets = json.load(f_page)

        assert isinstance(objets, list), f"{chemin_archive.name} doit contenir une liste JSON"
        if numero_page in attendus_par_page:
            assert len(objets) == attendus_par_page[numero_page], (
                f"{chemin_archive.name} : {len(objets)} relevés au lieu de {attendus_par_page[numero_page]}"
            )

        udis_page = set()
        for indice, objet in enumerate(objets):
            assert isinstance(objet, dict), f"{chemin_archive.name}[{indice}] doit être un objet"
            assert len(objet) == 16 and list(objet.keys()) == colonnes_attendues, (
                f"{chemin_archive.name}[{indice}] : schéma incorrect"
            )
            udis_page.add(int(objet["UDI"]))

        assert len(udis_page) == len(objets), f"Doublons UDI détectés dans {chemin_archive.name}"
        ensembles_udi.append(udis_page)
        releves_par_page[f"page_{numero_page}"] = len(objets)

    # Vérification d'absence de chevauchement entre pages
    udis_total = set().union(*ensembles_udi)
    total_releves = sum(releves_par_page.values())
    assert len(udis_total) == total_releves, "Chevauchement d'UDI entre les pages API"
    assert total_releves == 2000, f"Total relevés API = {total_releves} au lieu de 2000"
    assert min(udis_total) == 8001 and max(udis_total) == 10000, (
        f"Plage UDI inattendue : [{min(udis_total)}, {max(udis_total)}]"
    )

    return {
        "releves_par_page": releves_par_page,
        "total_releves": total_releves,
        "udi_uniques": len(udis_total),
        "udi_min": min(udis_total),
        "udi_max": max(udis_total),
        "chevauchement": False,
    }


# ==============================================================================
# 5. Point d'entrée principal (aucune requête HTTP à l'import)
# ==============================================================================
if __name__ == "__main__":
    print("=" * 80)
    print("PHASE 2 - ÉTAPE 3 : INGESTION API REST (MOCK-API)")
    print("=" * 80)

    url_cible = _resoudre_url_api()
    print(f"URL API utilisée : {url_cible}")

    resultats_api = ingerer_api(base_url=url_cible)
    for res in resultats_api:
        print(
            f"- {res['nom_fichier']:<12} | page={res['numero_page']} | "
            f"HTTP={res['code_http']} | statut={res['statut']:<12} | "
            f"releves={res['nb_releves']:<4} | taille={res['taille_octets']} o | "
            f"sha256={str(res['empreinte_sha256'])[:12]}..."
        )
        if res["erreur"] is not None:
            print(f"  ERREUR : {res['erreur']}")

    nb_erreurs = sum(1 for r in resultats_api if r["statut"] == "erreur")
    assert nb_erreurs == 0, f"{nb_erreurs} erreur(s) rencontrée(s) pendant l'ingestion API"

    bilan_api = verifier_archives_api()
    print("\n--- Contrôle des archives API dans Bronze ---")
    print(
        f"Relevés par page : {bilan_api['releves_par_page']}\n"
        f"Total            : {bilan_api['total_releves']} relevés | "
        f"UDI uniques : {bilan_api['udi_uniques']} "
        f"({bilan_api['udi_min']}..{bilan_api['udi_max']}) | "
        f"Chevauchement : {bilan_api['chevauchement']}"
    )
