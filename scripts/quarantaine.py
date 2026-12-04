"""
Phase 3 - Étape 5 : Mise en quarantaine des fichiers invalides.

Ce module copie les fichiers rejetés depuis Bronze vers data/quarantine/ en
conservant exactement leur contenu binaire original (sans jamais déplacer ou
supprimer les archives Bronze), vérifie leur empreinte SHA-256 et génère un
rapport lisible en français (<nom>.erreurs.txt) avec gestion idempotente et
versionnement sûr en cas de changement de contenu ou de version de contrat.
"""

import os
import re
import shutil
import tempfile
from pathlib import Path

try:
    from scripts.ingestion_batch import (
        _nom_versionne,
        _publier_atomique_sans_ecrasement,
        calculer_sha256,
    )
except ModuleNotFoundError:
    from ingestion_batch import (
        _nom_versionne,
        _publier_atomique_sans_ecrasement,
        calculer_sha256,
    )


# ==============================================================================
# 1. Configuration par défaut
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
DOSSIER_QUARANTAINE_DEFAUT = RACINE_PROJET / "data" / "quarantine"


# ==============================================================================
# 2. Génération du rapport d'erreurs (.erreurs.txt)
# ==============================================================================
def construire_rapport_erreurs(resultat_validation: dict) -> str:
    """Construit un rapport lisible en français expliquant le rejet du fichier."""
    lignes = [
        "================================================================================",
        "RAPPORT DE QUARANTAINE - VIOLATION DU CONTRAT DE DONNÉES",
        "================================================================================",
        f"Nom du fichier      : {resultat_validation['nom_fichier']}",
        f"Source              : {resultat_validation['source']}",
        f"Chemin Bronze       : {resultat_validation['chemin_bronze']}",
        f"Empreinte SHA-256   : {resultat_validation['sha256']}",
        f"Version du contrat  : {resultat_validation['version_contrat']}",
        f"Date de validation  : {resultat_validation['date_validation']}",
        f"Catégorie principale: {resultat_validation['categorie_principale']}",
        f"Nombre d'erreurs    : {resultat_validation.get('nb_erreurs_total', len(resultat_validation['erreurs']))}",
        "",
    ]

    drift = resultat_validation.get("schema_drift")
    if drift and drift.get("drift_detecte"):
        lignes.extend([
            "--- Détails Schema Drift ---",
            f"Colonnes attendues  : {drift['colonnes_attendues']}",
            f"Colonnes observées  : {drift['colonnes_observees']}",
            f"Manquantes          : {drift['manquantes']}",
            f"Supplémentaires     : {drift['supplementaires']}",
            f"Dupliquées          : {drift['dupliquees']}",
            f"Renommées probables : {drift['renommees']}",
            "",
        ])

    lignes.append("--- Motifs précis du rejet ---")
    for err in resultat_validation.get("erreurs", []):
        ligne_txt = f"ligne {err['ligne']}" if err.get("ligne") is not None else "fichier entier"
        col_txt = f"colonne '{err['colonne']}'" if err.get("colonne") is not None else "schéma/structure"
        lignes.append(f"- [{ligne_txt} | {col_txt}] {err['motif']}")

    nb_total = resultat_validation.get("nb_erreurs_total", len(resultat_validation.get("erreurs", [])))
    nb_affichees = len(resultat_validation.get("erreurs", []))
    if nb_total > nb_affichees:
        lignes.append(f"... ({nb_total - nb_affichees} erreur(s) supplémentaire(s) non affichée(s))")

    lignes.append("")
    return "\n".join(lignes)


def _ecrire_rapport_atomique_sans_ecrasement(chemin_rapport: Path, contenu: str) -> str:
    """Écrit le rapport texte atomiquement sans écraser un rapport déjà présent."""
    chemin_rapport.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_rapport.stem}_",
        suffix=".txt",
        dir=str(chemin_rapport.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fichier_temp:
            fichier_temp.write(contenu)
        if _publier_atomique_sans_ecrasement(Path(chemin_temp), chemin_rapport):
            return "cree"
        return "existant"
    finally:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)


def _extraire_meta_rapport(chemin_rapport: Path) -> tuple[str | None, str | None]:
    """Extrait l'empreinte SHA-256 et la version du contrat depuis un rapport existant."""
    if not chemin_rapport.is_file():
        return None, None
    texte = chemin_rapport.read_text(encoding="utf-8")
    match_sha = re.search(r"^Empreinte SHA-256\s*:\s*(\S+)", texte, flags=re.MULTILINE)
    match_ver = re.search(r"^Version du contrat\s*:\s*(\S+)", texte, flags=re.MULTILINE)
    return (
        match_sha.group(1) if match_sha else None,
        match_ver.group(1) if match_ver else None,
    )


# ==============================================================================
# 3. Mise en quarantaine idempotente et versionnée
# ==============================================================================
def mettre_en_quarantaine(
    resultat_validation: dict,
    dossier_quarantaine: Path = DOSSIER_QUARANTAINE_DEFAUT,
    dossier_racine: Path = RACINE_PROJET,
) -> dict:
    """
    Copie un fichier invalide de Bronze vers data/quarantine/ et écrit son
    rapport .erreurs.txt sans jamais modifier ou supprimer le fichier Bronze.

    - Même contenu (SHA-256) et même version de contrat : idempotent ('deja_en_quarantaine').
    - Contenu différent ou version de contrat différente : versionnement distinct
      sans écraser les archives historiques de quarantaine.
    """
    if resultat_validation.get("valide", False):
        raise ValueError(
            f"Le fichier '{resultat_validation.get('nom_fichier')}' est valide : "
            f"il ne doit pas être mis en quarantaine."
        )

    dossier_quarantaine = Path(dossier_quarantaine)
    dossier_racine = Path(dossier_racine)
    dossier_quarantaine.mkdir(parents=True, exist_ok=True)

    chemin_bronze = dossier_racine / resultat_validation["chemin_bronze"]
    if not chemin_bronze.is_file():
        raise FileNotFoundError(f"Archive Bronze absente : {chemin_bronze}")

    nom_fichier = resultat_validation["nom_fichier"]
    sha256_bronze = calculer_sha256(chemin_bronze)
    version_contrat = resultat_validation["version_contrat"]

    chemin_cible = dossier_quarantaine / nom_fichier
    chemin_rapport = dossier_quarantaine / f"{Path(nom_fichier).stem}.erreurs.txt"

    # Vérification de l'existence éventuelle dans Quarantaine (idempotence / versionnement)
    version_suffixe = f"__v_{sha256_bronze[:8]}_c{version_contrat.replace('.', '_')}"
    if chemin_cible.exists() or chemin_rapport.exists():
        sha_existant = calculer_sha256(chemin_cible) if chemin_cible.is_file() else None
        sha_rapport, ver_rapport = _extraire_meta_rapport(chemin_rapport)

        if (
            sha_existant == sha256_bronze
            and sha_rapport == sha256_bronze
            and ver_rapport == version_contrat
        ):
            # Même fichier et même contrat déjà présents : idempotence stricte
            return _resultat_quarantaine(
                nom_fichier=nom_fichier,
                statut="deja_en_quarantaine",
                chemin_quarantaine=chemin_cible,
                chemin_rapport=chemin_rapport,
                sha256_fichier=sha256_bronze,
                version_contrat=version_contrat,
                categorie=resultat_validation["categorie_principale"],
                dossier_racine=dossier_racine,
            )

        # Contenu ou contrat différent : versionnement distinct sans écrasement
        chemin_base_ver = Path(_nom_versionne(nom_fichier, sha256_bronze))
        nom_ver = f"{Path(nom_fichier).stem}{version_suffixe}{Path(nom_fichier).suffix}"
        chemin_cible = dossier_quarantaine / nom_ver
        chemin_rapport = dossier_quarantaine / f"{Path(nom_fichier).stem}{version_suffixe}.erreurs.txt"

        if chemin_cible.exists() and chemin_rapport.exists():
            sha_ver = calculer_sha256(chemin_cible)
            sha_rap_ver, ver_rap_ver = _extraire_meta_rapport(chemin_rapport)
            if sha_ver == sha256_bronze and sha_rap_ver == sha256_bronze and ver_rap_ver == version_contrat:
                return _resultat_quarantaine(
                    nom_fichier=nom_fichier,
                    statut="deja_en_quarantaine",
                    chemin_quarantaine=chemin_cible,
                    chemin_rapport=chemin_rapport,
                    sha256_fichier=sha256_bronze,
                    version_contrat=version_contrat,
                    categorie=resultat_validation["categorie_principale"],
                    dossier_racine=dossier_racine,
                )

    # Copie binaire atomique vers Quarantaine (Bronze reste intact)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=chemin_cible.suffix,
        dir=str(dossier_quarantaine),
    )
    os.close(fd)
    try:
        shutil.copy2(chemin_bronze, chemin_temp)
        _publier_atomique_sans_ecrasement(Path(chemin_temp), chemin_cible)
    finally:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)

    # Vérification stricte SHA-256 entre Bronze et Quarantaine
    sha256_quarantaine = calculer_sha256(chemin_cible)
    if sha256_quarantaine != sha256_bronze:
        raise ValueError(
            f"Intégrité SHA-256 rompue lors de la mise en quarantaine de '{nom_fichier}'"
        )

    # Écriture atomique du rapport d'erreurs (.erreurs.txt)
    contenu_rapport = construire_rapport_erreurs(resultat_validation)
    _ecrire_rapport_atomique_sans_ecrasement(chemin_rapport, contenu_rapport)

    return _resultat_quarantaine(
        nom_fichier=nom_fichier,
        statut="quarantaine",
        chemin_quarantaine=chemin_cible,
        chemin_rapport=chemin_rapport,
        sha256_fichier=sha256_quarantaine,
        version_contrat=version_contrat,
        categorie=resultat_validation["categorie_principale"],
        dossier_racine=dossier_racine,
    )


def _resultat_quarantaine(
    nom_fichier: str,
    statut: str,
    chemin_quarantaine: Path,
    chemin_rapport: Path,
    sha256_fichier: str,
    version_contrat: str,
    categorie: str,
    dossier_racine: Path,
) -> dict:
    """Construit un résumé léger sérialisable en JSON pour XCom."""
    try:
        rel_q = chemin_quarantaine.resolve().relative_to(dossier_racine.resolve()).as_posix()
        rel_r = chemin_rapport.resolve().relative_to(dossier_racine.resolve()).as_posix()
    except ValueError:
        rel_q = chemin_quarantaine.resolve().as_posix()
        rel_r = chemin_rapport.resolve().as_posix()

    return {
        "nom_fichier": nom_fichier,
        "statut": statut,
        "chemin_quarantaine": rel_q,
        "chemin_rapport": rel_r,
        "empreinte_sha256": sha256_fichier,
        "version_contrat": version_contrat,
        "categorie": categorie,
    }
