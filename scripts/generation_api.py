"""
Phase 1 - Étape 3 : Préparation des pages JSON de l'API REST Flask.

Ce script charge data/staging/releves_api.csv (UDI 8001 à 10000), vérifie son
intégrité, le répartit de manière déterministe en trois pages JSON (page_1.json,
page_2.json, page_3.json) dans data/api/, puis relit et valide chaque page avant
de comparer le dataset reconstitué avec releves_api.csv.
"""

import json
import subprocess
import sys
from pathlib import Path
import pandas as pd


# Configuration de l'affichage pandas dans le terminal
pd.set_option("display.max_columns", None)
pd.set_option("display.width", 1000)

# ==============================================================================
# 1. Définition des chemins relatifs portables
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_GENERATION_SOURCES = RACINE_PROJET / "scripts" / "generation_sources.py"
CHEMIN_RELEVES_API = RACINE_PROJET / "data" / "staging" / "releves_api.csv"

DOSSIER_API = RACINE_PROJET / "data" / "api"
CHEMIN_PAGE_1 = DOSSIER_API / "page_1.json"
CHEMIN_PAGE_2 = DOSSIER_API / "page_2.json"
CHEMIN_PAGE_3 = DOSSIER_API / "page_3.json"


# ==============================================================================
# 2. Chargement et vérification de releves_api.csv
# ==============================================================================
print("=" * 80)
print("A. CHARGEMENT ET VÉRIFICATION DE RELEVES_API.CSV")
print("=" * 80)

# Régénération uniquement si releves_api.csv est absent
if not CHEMIN_RELEVES_API.exists():
    print(f"Fichier absent : {CHEMIN_RELEVES_API}")
    print("Régénération via scripts/generation_sources.py...")
    subprocess.run([sys.executable, str(CHEMIN_GENERATION_SOURCES)], check=True)

df_api = pd.read_csv(CHEMIN_RELEVES_API, encoding="utf-8")
print(f"Fichier chargé : {CHEMIN_RELEVES_API}")
print(f"Dimensions     : {df_api.shape[0]} lignes x {df_api.shape[1]} colonnes")

# Contrôles d'intégrité initiaux
assert df_api.shape == (2000, 16), (
    f"Dimensions inattendues : {df_api.shape} au lieu de (2000, 16)"
)
assert int(df_api.isna().sum().sum()) == 0, "Des valeurs manquantes ont été détectées dans releves_api.csv"
assert df_api["UDI"].is_unique, "La colonne UDI n'est pas unique dans releves_api.csv"
assert "machine_id" in df_api.columns, "La colonne 'machine_id' est absente"
assert "date_mesure" in df_api.columns, "La colonne 'date_mesure' est absente"
assert int(df_api["UDI"].min()) == 8001 and int(df_api["UDI"].max()) == 10000, (
    f"Plage UDI inattendue : [{df_api['UDI'].min()}, {df_api['UDI'].max()}] au lieu de [8001, 10000]"
)

# Tri par UDI pour garantir un découpage déterministe et reproductible
df_api = df_api.sort_values("UDI").reset_index(drop=True)
colonnes_attendues = list(df_api.columns)
print("Contrôles initiaux réussis (2 000 lignes, 16 colonnes, UDI de 8001 à 10000 uniques).")


# ==============================================================================
# 3. Répartition déterministe des relevés en 3 pages API
# ==============================================================================
print("\n" + "=" * 80)
print("B. RÉPARTITION DES RELEVÉS EN 3 PAGES JSON")
print("=" * 80)

# Choix de simulation pédagogique (déterministe et reproductible) :
# - page_1.json : UDI 8001 à 9000 (1 000 relevés)
# - page_2.json : UDI 9001 à 9500 (500 relevés)
# - page_3.json : UDI 9501 à 10000 (500 relevés)
df_page_1 = df_api[(df_api["UDI"] >= 8001) & (df_api["UDI"] <= 9000)].copy()
df_page_2 = df_api[(df_api["UDI"] >= 9001) & (df_api["UDI"] <= 9500)].copy()
df_page_3 = df_api[(df_api["UDI"] >= 9501) & (df_api["UDI"] <= 10000)].copy()

print(f"page_1.json (UDI 8001 à 9000)  : {len(df_page_1)} relevés")
print(f"page_2.json (UDI 9001 à 9500)  : {len(df_page_2)} relevés")
print(f"page_3.json (UDI 9501 à 10000) : {len(df_page_3)} relevés")
print(f"Total réparti                  : {len(df_page_1) + len(df_page_2) + len(df_page_3)} relevés")


# ==============================================================================
# 4. Génération des pages JSON dans data/api/
# ==============================================================================
print("\n" + "=" * 80)
print("C. GÉNÉRATION DES PAGES JSON")
print("=" * 80)

DOSSIER_API.mkdir(parents=True, exist_ok=True)

pages_a_generer = [
    (CHEMIN_PAGE_1, df_page_1),
    (CHEMIN_PAGE_2, df_page_2),
    (CHEMIN_PAGE_3, df_page_3),
]

for chemin_page, df_page in pages_a_generer:
    # orient="records" produit une liste d'objets JSON (un objet par relevé)
    # indent=2 indente sur 2 espaces, force_ascii=False préserve l'UTF-8
    df_page.to_json(
        chemin_page,
        orient="records",
        indent=2,
        force_ascii=False,
    )
    print(f"Fichier généré : {chemin_page}")


# ==============================================================================
# 5. Relecture et contrôles de validation des 3 pages JSON
# ==============================================================================
print("\n" + "=" * 80)
print("D. RELECTURE ET VALIDATION DES PAGES JSON")
print("=" * 80)

colonnes_entieres = [
    "UDI",
    "Rotational speed [rpm]",
    "Tool wear [min]",
    "Machine failure",
    "TWF",
    "HDF",
    "PWF",
    "OSF",
    "RNF",
]
colonnes_flottantes = [
    "Air temperature [K]",
    "Process temperature [K]",
    "Torque [Nm]",
]
colonnes_texte = [
    "Product ID",
    "Type",
    "machine_id",
    "date_mesure",
]

configuration_pages = [
    ("data/api/page_1.json", CHEMIN_PAGE_1, 1000, 8001, 9000),
    ("data/api/page_2.json", CHEMIN_PAGE_2, 500, 9001, 9500),
    ("data/api/page_3.json", CHEMIN_PAGE_3, 500, 9501, 10000),
]

dataframes_relus = []
ensembles_udi = []
resume_pages = []
apercus_json = {}

for nom_relatif, chemin_page, nb_attendu, udi_min_attendu, udi_max_attendu in configuration_pages:
    # 1. Validité syntaxique JSON et structure de liste d'objets
    with open(chemin_page, "r", encoding="utf-8") as f:
        donnees_json = json.load(f)

    assert isinstance(donnees_json, list), f"{nom_relatif} : le JSON doit être une liste"
    assert len(donnees_json) == nb_attendu, (
        f"{nom_relatif} : {len(donnees_json)} objets trouvés au lieu de {nb_attendu}"
    )

    # Contrôle objet par objet sur les clés, l'absence de None et les types JSON natifs
    for indice, objet in enumerate(donnees_json):
        assert isinstance(objet, dict), f"{nom_relatif} [index {indice}] : doit être un objet JSON"
        assert list(objet.keys()) == colonnes_attendues, (
            f"{nom_relatif} [index {indice}] : noms ou ordre des clés incorrects"
        )
        for cle, valeur in objet.items():
            assert valeur is not None, f"{nom_relatif} [index {indice}] : valeur nulle pour '{cle}'"
        for col in colonnes_entieres:
            assert type(objet[col]) is int, (
                f"{nom_relatif} [index {indice}] : '{col}' doit être un int (trouvé : {type(objet[col]).__name__})"
            )
        for col in colonnes_flottantes:
            assert isinstance(objet[col], (int, float)) and not isinstance(objet[col], bool), (
                f"{nom_relatif} [index {indice}] : '{col}' doit être numérique"
            )
        for col in colonnes_texte:
            assert isinstance(objet[col], str), (
                f"{nom_relatif} [index {indice}] : '{col}' doit être une chaîne"
            )

    apercus_json[nom_relatif] = donnees_json[0]

    # 2. Relecture via pandas sans conversion automatique des dates
    df_lu = pd.read_json(chemin_page, orient="records", encoding="utf-8", convert_dates=False)
    assert df_lu.shape == (nb_attendu, 16), (
        f"{nom_relatif} : dimensions {df_lu.shape} != ({nb_attendu}, 16)"
    )
    assert list(df_lu.columns) == colonnes_attendues, (
        f"{nom_relatif} : colonnes différentes de releves_api.csv"
    )
    assert int(df_lu.isna().sum().sum()) == 0, f"{nom_relatif} : valeurs manquantes détectées"

    # Vérification stricte des types entiers côté pandas (sans cast masquant des décimales)
    for col in colonnes_entieres:
        assert pd.api.types.is_integer_dtype(df_lu[col]), (
            f"{nom_relatif} : la colonne '{col}' n'a pas un type entier ({df_lu[col].dtype})"
        )

    # 3. Unicité et plage d'UDI
    assert df_lu["UDI"].is_unique, f"{nom_relatif} : UDI non unique"
    udi_min = int(df_lu["UDI"].min())
    udi_max = int(df_lu["UDI"].max())
    assert udi_min == udi_min_attendu and udi_max == udi_max_attendu, (
        f"{nom_relatif} : plage UDI [{udi_min}, {udi_max}] != [{udi_min_attendu}, {udi_max_attendu}]"
    )
    ensembles_udi.append(set(df_lu["UDI"].tolist()))

    # 4. Présence des 20 machines (M001 à M020)
    nb_machines = int(df_lu["machine_id"].nunique())
    assert nb_machines == 20, f"{nom_relatif} : {nb_machines} machines trouvées au lieu de 20"

    # 5. Conservation des dates de mesure au format YYYY-MM-DD HH:MM:SS
    dates_parsees = pd.to_datetime(df_lu["date_mesure"], format="%Y-%m-%d %H:%M:%S", errors="raise")
    assert len(dates_parsees) == nb_attendu, f"{nom_relatif} : dates invalides"
    date_min = str(df_lu["date_mesure"].min())
    date_max = str(df_lu["date_mesure"].max())

    dataframes_relus.append(df_lu)
    resume_pages.append({
        "Fichier": nom_relatif,
        "Releves": len(df_lu),
        "Colonnes": df_lu.shape[1],
        "Machines": nb_machines,
        "UDI_min": udi_min,
        "UDI_max": udi_max,
        "Date_min": date_min,
        "Date_max": date_max,
        "Validation": "OK",
    })

# Contrôle d'absence de chevauchement entre pages et conservation des 2 000 relevés
udi_total = set().union(*ensembles_udi)
somme_releves = sum(len(s) for s in ensembles_udi)
assert somme_releves == 2000, f"Total des relevés incorrect : {somme_releves} au lieu de 2000"
assert len(udi_total) == 2000, (
    f"Chevauchement ou perte d'UDI détecté : {len(udi_total)} UDI distincts sur {somme_releves}"
)

print("\n--- Tableau récapitulatif des 3 pages JSON ---")
df_resume = pd.DataFrame(resume_pages)
print(df_resume.to_string(index=False))
print(f"\nTotal des relevés conservés : {somme_releves} (UDI distincts : {len(udi_total)})")


# ==============================================================================
# 6. Reconstitution en mémoire et comparaison avec releves_api.csv
# ==============================================================================
print("\n" + "=" * 80)
print("E. COMPARAISON ENTRE PAGES RECONSTITUÉES ET RELEVES_API.CSV")
print("=" * 80)

df_reconstitue = pd.concat(dataframes_relus, ignore_index=True)
df_reconstitue = df_reconstitue.sort_values("UDI").reset_index(drop=True)

assert df_reconstitue.shape == df_api.shape, (
    f"Dimensions reconstituées {df_reconstitue.shape} != {df_api.shape}"
)
assert list(df_reconstitue.columns) == list(df_api.columns), (
    "Les colonnes reconstituées diffèrent de releves_api.csv"
)

# Vérification des colonnes entières SANS conversion susceptible de masquer des décimales
for col in colonnes_entieres:
    assert pd.api.types.is_integer_dtype(df_reconstitue[col]), (
        f"La colonne entière '{col}' a perdu son type entier"
    )
    assert (df_reconstitue[col] == df_api[col]).all(), (
        f"Différence détectée sur la colonne entière '{col}'"
    )

# Vérification des colonnes texte
for col in colonnes_texte:
    assert (df_reconstitue[col] == df_api[col]).all(), (
        f"Différence détectée sur la colonne texte '{col}'"
    )

# Vérification des colonnes flottantes avec tolérance négligeable liée au format JSON
ecart_max_global = 0.0
for col in colonnes_flottantes:
    ecart_max = float((df_reconstitue[col] - df_api[col]).abs().max())
    ecart_max_global = max(ecart_max_global, ecart_max)
    assert ecart_max < 1e-9, (
        f"Écart numérique trop élevé sur '{col}' : {ecart_max}"
    )

print(f"Dimensions comparées         : {df_reconstitue.shape} == {df_api.shape}")
print(f"Colonnes entières identiques : {len(colonnes_entieres)}/{len(colonnes_entieres)} (sans conversion)")
print(f"Colonnes texte identiques    : {len(colonnes_texte)}/{len(colonnes_texte)}")
print(f"Écart maximal sur flottants  : {ecart_max_global:.2e} (seuil < 1e-9)")
print("Résultat : Les 3 pages reconstituent exactement releves_api.csv.")


# ==============================================================================
# 7. Aperçu JSON de chaque page générée
# ==============================================================================
print("\n" + "=" * 80)
print("F. APERÇU JSON DE CHAQUE PAGE (premier objet de chaque fichier)")
print("=" * 80)

for nom_relatif, premier_objet in apercus_json.items():
    print(f"\n--- {nom_relatif} ---")
    print(json.dumps(premier_objet, indent=2, ensure_ascii=False))
