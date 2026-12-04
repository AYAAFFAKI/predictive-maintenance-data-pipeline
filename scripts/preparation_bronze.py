"""
Phase 2 - Étape 1 : Préparation de la structure Landing et Bronze.

Ce script crée les dossiers de l'architecture Medallion (bronze, silver, gold),
puis démontre le cheminement d'un fichier valide (data/source/releves.csv) de
la zone Source vers un sous-dossier dédié de Landing, puis vers la couche
Bronze avec conservation exacte du contenu binaire et génération d'un fichier
séparé de métadonnées de provenance.
"""

import csv
import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path


# ==============================================================================
# 1. Définition des chemins relatifs portables
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent

DOSSIER_DATA = RACINE_PROJET / "data"
DOSSIER_BRONZE = DOSSIER_DATA / "bronze"
DOSSIER_SILVER = DOSSIER_DATA / "silver"
DOSSIER_GOLD = DOSSIER_DATA / "gold"

# Sous-dossiers dédiés à la démonstration (séparés des futures zones surveillées)
DOSSIER_LANDING_DEMO = DOSSIER_DATA / "landing" / "demo_csv"
DOSSIER_BRONZE_DEMO = DOSSIER_BRONZE / "demo_csv"

CHEMIN_SOURCE = DOSSIER_DATA / "source" / "releves.csv"
CHEMIN_LANDING = DOSSIER_LANDING_DEMO / "releves.csv"
CHEMIN_BRONZE = DOSSIER_BRONZE_DEMO / "releves.csv"
CHEMIN_META_BRONZE = DOSSIER_BRONZE_DEMO / "releves_metadata.json"


def calculer_sha256(chemin_fichier: Path) -> str:
    """Calcule l'empreinte SHA-256 d'un fichier en lecture binaire par blocs."""
    hash_obj = hashlib.sha256()
    with open(chemin_fichier, "rb") as fichier:
        for bloc in iter(lambda: fichier.read(65536), b""):
            hash_obj.update(bloc)
    return hash_obj.hexdigest()


def compter_lignes_et_colonnes_csv(chemin_fichier: Path) -> tuple[int, list[str]]:
    """Lit l'en-tête et compte les lignes de données d'un fichier CSV UTF-8."""
    with open(chemin_fichier, "r", encoding="utf-8", newline="") as fichier:
        lecteur = csv.reader(fichier)
        en_tete = next(lecteur)
        nb_releves = sum(1 for _ in lecteur)
    return nb_releves, en_tete


# ==============================================================================
# 2. Préparation des dossiers Medallion (Bronze, Silver, Gold)
# ==============================================================================
print("=" * 80)
print("A. PRÉPARATION DES DOSSIERS MEDALLION")
print("=" * 80)

for dossier in (DOSSIER_BRONZE, DOSSIER_SILVER, DOSSIER_GOLD):
    dossier.mkdir(parents=True, exist_ok=True)
    fichier_gitkeep = dossier / ".gitkeep"
    if not fichier_gitkeep.exists():
        fichier_gitkeep.touch()
    print(f"Dossier prêt : {dossier.relative_to(RACINE_PROJET).as_posix()}/")


# ==============================================================================
# 3. Démonstration Source -> Landing
# ==============================================================================
print("\n" + "=" * 80)
print("B. DÉMONSTRATION SOURCE -> LANDING")
print("=" * 80)

assert CHEMIN_SOURCE.is_file(), f"Fichier source introuvable : {CHEMIN_SOURCE}"
sha256_source_avant = calculer_sha256(CHEMIN_SOURCE)
taille_source_avant = CHEMIN_SOURCE.stat().st_size

DOSSIER_LANDING_DEMO.mkdir(parents=True, exist_ok=True)
# Copie sans modifier ni déplacer le fichier source
shutil.copy2(CHEMIN_SOURCE, CHEMIN_LANDING)
print(f"Source vérifiée : {CHEMIN_SOURCE.relative_to(RACINE_PROJET).as_posix()}")
print(f"Copie Landing   : {CHEMIN_LANDING.relative_to(RACINE_PROJET).as_posix()}")


# ==============================================================================
# 4. Démonstration Landing -> Bronze (conservation brute sans écrasement destructif)
# ==============================================================================
print("\n" + "=" * 80)
print("C. DÉMONSTRATION LANDING -> BRONZE")
print("=" * 80)

DOSSIER_BRONZE_DEMO.mkdir(parents=True, exist_ok=True)
sha256_landing = calculer_sha256(CHEMIN_LANDING)

archive_deja_identique = False
if CHEMIN_BRONZE.exists():
    sha256_existant = calculer_sha256(CHEMIN_BRONZE)
    if sha256_existant != sha256_landing:
        raise FileExistsError(
            f"Refus d'écraser l'archive Bronze existante ({CHEMIN_BRONZE}) : "
            f"contenu différent du fichier reçu en Landing."
        )
    archive_deja_identique = True
    print(
        f"Archive Bronze déjà présente et identique : "
        f"{CHEMIN_BRONZE.relative_to(RACINE_PROJET).as_posix()} (aucun écrasement)"
    )
else:
    shutil.copy2(CHEMIN_LANDING, CHEMIN_BRONZE)
    print(
        f"Archive Bronze créée : "
        f"{CHEMIN_BRONZE.relative_to(RACINE_PROJET).as_posix()}"
    )


# ==============================================================================
# 5. Génération ou préservation des métadonnées de provenance
# ==============================================================================
print("\n" + "=" * 80)
print("D. MÉTADONNÉES DE PROVENANCE (FICHIER JSON SÉPARÉ)")
print("=" * 80)

if archive_deja_identique and CHEMIN_META_BRONZE.is_file():
    # Lors d'une relance sur une archive identique, on conserve la date_arrivee initiale
    with open(CHEMIN_META_BRONZE, "r", encoding="utf-8") as f_meta:
        metadonnees = json.load(f_meta)
    print("Métadonnées déjà présentes pour cette archive identique : date_arrivee initiale conservée.")
else:
    # Date et heure réelles de réception avec fuseau horaire explicite
    date_arrivee = datetime.now().astimezone().isoformat(timespec="seconds")
    metadonnees = {
        "nom_fichier": CHEMIN_BRONZE.name,
        "source": "CSV",
        "date_arrivee": date_arrivee,
        "taille_octets": CHEMIN_BRONZE.stat().st_size,
        "chemin_bronze": CHEMIN_BRONZE.relative_to(RACINE_PROJET).as_posix(),
        "empreinte_sha256": calculer_sha256(CHEMIN_BRONZE),
    }
    with open(CHEMIN_META_BRONZE, "w", encoding="utf-8") as f_meta:
        json.dump(metadonnees, f_meta, indent=2, ensure_ascii=False)
    print(f"Métadonnées écrites : {CHEMIN_META_BRONZE.relative_to(RACINE_PROJET).as_posix()}")

print(json.dumps(metadonnees, indent=2, ensure_ascii=False))


# ==============================================================================
# 6. Vérifications d'intégrité (SHA-256, taille, lignes, colonnes, métadonnées)
# ==============================================================================
print("\n" + "=" * 80)
print("E. VÉRIFICATIONS D'INTÉGRITÉ")
print("=" * 80)

sha256_source_apres = calculer_sha256(CHEMIN_SOURCE)
sha256_bronze = calculer_sha256(CHEMIN_BRONZE)

taille_source_apres = CHEMIN_SOURCE.stat().st_size
taille_landing = CHEMIN_LANDING.stat().st_size
taille_bronze = CHEMIN_BRONZE.stat().st_size

# 1. Empreintes SHA-256 et tailles identiques
assert sha256_source_avant == sha256_source_apres, "Le fichier source a été modifié !"
assert sha256_source_apres == sha256_landing == sha256_bronze, (
    "Les empreintes SHA-256 Source / Landing / Bronze diffèrent !"
)
assert taille_source_avant == taille_source_apres == taille_landing == taille_bronze, (
    "Les tailles des fichiers Source / Landing / Bronze diffèrent !"
)

# 2. Conservation des 4 000 relevés et des 16 colonnes dans Source et Bronze
nb_source, cols_source = compter_lignes_et_colonnes_csv(CHEMIN_SOURCE)
nb_landing, cols_landing = compter_lignes_et_colonnes_csv(CHEMIN_LANDING)
nb_bronze, cols_bronze = compter_lignes_et_colonnes_csv(CHEMIN_BRONZE)

assert nb_source == nb_landing == nb_bronze == 4000, (
    f"Nombre de relevés inattendu : Source={nb_source}, Landing={nb_landing}, Bronze={nb_bronze}"
)
assert len(cols_source) == 16 and cols_source == cols_landing == cols_bronze, (
    "Les 16 colonnes originales n'ont pas été conservées à l'identique !"
)

# 3. Validité du fichier JSON de métadonnées
with open(CHEMIN_META_BRONZE, "r", encoding="utf-8") as f_meta:
    meta_relue = json.load(f_meta)

cles_requises = {
    "nom_fichier",
    "source",
    "date_arrivee",
    "taille_octets",
    "chemin_bronze",
    "empreinte_sha256",
}
assert cles_requises.issubset(meta_relue.keys()), "Clés manquantes dans les métadonnées JSON"
assert meta_relue["taille_octets"] == taille_bronze, "taille_octets incohérente dans les métadonnées"
assert meta_relue["empreinte_sha256"] == sha256_bronze, "empreinte_sha256 incohérente dans les métadonnées"

print(f"SHA-256 Source  : {sha256_source_apres}")
print(f"SHA-256 Landing : {sha256_landing}")
print(f"SHA-256 Bronze  : {sha256_bronze}")
print(f"Taille vérifiée : {taille_bronze} octets (Source = Landing = Bronze)")
print(f"Relevés / Cols  : {nb_bronze} relevés x {len(cols_bronze)} colonnes")
print("Métadonnées JSON valides et cohérentes.")
print("Tous les contrôles d'intégrité ont réussi.")
