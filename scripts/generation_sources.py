"""
Phase 1 - Étape 2 : Préparation et génération des sources de données industrielles.

Ce script vérifie la présence du dataset enrichi (data/staging/ai4i2020_enrichi.csv),
le répartit de manière déterministe en 4 sources indépendantes (CSV, TXT, JSON et
fichier staging réservé à la future API REST Flask), puis relit et valide chaque
fichier généré en le comparant au dataset enrichi complet.
"""

import json
import subprocess
import sys
from pathlib import Path
import pandas as pd


# Configuration de l'affichage pandas pour une lecture claire dans le terminal
pd.set_option("display.max_columns", None)
pd.set_option("display.width", 1000)

# ==============================================================================
# 1. Définition des chemins relatifs portables
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_PREPARATION = RACINE_PROJET / "scripts" / "preparation_donnees.py"
CHEMIN_ENRICHI = RACINE_PROJET / "data" / "staging" / "ai4i2020_enrichi.csv"

# Chemins des 4 fichiers cibles à générer
CHEMIN_SOURCE_CSV = RACINE_PROJET / "data" / "source" / "releves.csv"
CHEMIN_SOURCE_TXT = RACINE_PROJET / "data" / "source" / "releves.txt"
CHEMIN_SOURCE_JSON = RACINE_PROJET / "data" / "source" / "releves.json"
CHEMIN_STAGING_API = RACINE_PROJET / "data" / "staging" / "releves_api.csv"


# ==============================================================================
# 2. Vérification de l'existant (dataset enrichi)
# ==============================================================================
print("=" * 80)
print("A. VÉRIFICATION DU DATASET ENRICHI EXISTANT")
print("=" * 80)

# Si le dataset enrichi est absent, on le régénère avec le script de l'étape 1
if not CHEMIN_ENRICHI.exists():
    print(f"Fichier absent : {CHEMIN_ENRICHI}")
    print("Régénération via scripts/preparation_donnees.py...")
    subprocess.run([sys.executable, str(CHEMIN_PREPARATION)], check=True)

df_enrichi = pd.read_csv(CHEMIN_ENRICHI, encoding="utf-8")
print(f"Fichier chargé : {CHEMIN_ENRICHI}")
print(f"Dimensions     : {df_enrichi.shape[0]} lignes x {df_enrichi.shape[1]} colonnes")

# Contrôles d'intégrité sur le dataset enrichi avant répartition
assert df_enrichi.shape == (10000, 16), (
    f"Dimensions inattendues : {df_enrichi.shape} au lieu de (10000, 16)"
)
assert df_enrichi["UDI"].is_unique, "La colonne UDI n'est pas unique dans ai4i2020_enrichi.csv"
assert "machine_id" in df_enrichi.columns, "Colonne 'machine_id' manquante"
assert "date_mesure" in df_enrichi.columns, "Colonne 'date_mesure' manquante"
assert int(df_enrichi.isna().sum().sum()) == 0, "Des valeurs manquantes ont été détectées"

colonnes_attendues = list(df_enrichi.columns)
print("Contrôles initiaux réussis (10 000 lignes, 16 colonnes, UDI unique, aucune valeur manquante).")


# ==============================================================================
# 3. Répartition déterministe des données par plage d'UDI
# ==============================================================================
print("\n" + "=" * 80)
print("B. RÉPARTITION DES DONNÉES ENTRE LES 4 SOURCES")
print("=" * 80)

# Tri par UDI pour garantir un découpage strictement déterministe et reproductible
df_trie = df_enrichi.sort_values("UDI").reset_index(drop=True)

# Choix de simulation pédagogique (et non une caractéristique du dataset original) :
# chaque relevé est affecté à une seule source initiale selon son UDI.
df_csv = df_trie[(df_trie["UDI"] >= 1) & (df_trie["UDI"] <= 4000)].copy()
df_txt = df_trie[(df_trie["UDI"] >= 4001) & (df_trie["UDI"] <= 6000)].copy()
df_json = df_trie[(df_trie["UDI"] >= 6001) & (df_trie["UDI"] <= 8000)].copy()
df_api = df_trie[(df_trie["UDI"] >= 8001) & (df_trie["UDI"] <= 10000)].copy()

print(f"Source CSV  (UDI 1 à 4000)      : {len(df_csv)} relevés")
print(f"Source TXT  (UDI 4001 à 6000)   : {len(df_txt)} relevés")
print(f"Source JSON (UDI 6001 à 8000)   : {len(df_json)} relevés")
print(f"Source API  (UDI 8001 à 10000)  : {len(df_api)} relevés")
print(f"Total réparti                   : {len(df_csv) + len(df_txt) + len(df_json) + len(df_api)} relevés")


# ==============================================================================
# 4. Génération des 4 fichiers cibles
# ==============================================================================
print("\n" + "=" * 80)
print("C. GÉNÉRATION DES FICHIERS SOURCES ET STAGING API")
print("=" * 80)

# Création des dossiers cibles si nécessaire
CHEMIN_SOURCE_CSV.parent.mkdir(parents=True, exist_ok=True)
CHEMIN_STAGING_API.parent.mkdir(parents=True, exist_ok=True)

# 1) Source CSV : séparateur virgule, UTF-8, en-tête, sans index
df_csv.to_csv(CHEMIN_SOURCE_CSV, sep=",", index=False, encoding="utf-8")
print(f"Fichier généré : {CHEMIN_SOURCE_CSV}")

# 2) Source TXT : fichier plat avec séparateur |, UTF-8, en-tête, sans index
df_txt.to_csv(CHEMIN_SOURCE_TXT, sep="|", index=False, encoding="utf-8")
print(f"Fichier généré : {CHEMIN_SOURCE_TXT}")

# 3) Source JSON : liste d'objets JSON (orient="records") indentée et lisible
df_json.to_json(
    CHEMIN_SOURCE_JSON,
    orient="records",
    indent=2,
    force_ascii=False,
)
print(f"Fichier généré : {CHEMIN_SOURCE_JSON}")

# 4) Données préparées pour la future API REST Flask (staging)
df_api.to_csv(CHEMIN_STAGING_API, sep=",", index=False, encoding="utf-8")
print(f"Fichier généré : {CHEMIN_STAGING_API}")


# ==============================================================================
# 5. Relecture et vérification de la qualité des sources générées
# ==============================================================================
print("\n" + "=" * 80)
print("D. RELECTURE ET VALIDATION DES SOURCES GÉNÉRÉES")
print("=" * 80)

# --- Vérification spécifique du séparateur '|' dans le fichier TXT ---
with open(CHEMIN_SOURCE_TXT, "r", encoding="utf-8") as f_txt:
    premiere_ligne_txt = f_txt.readline().rstrip("\r\n")
    deuxieme_ligne_txt = f_txt.readline().rstrip("\r\n")

assert premiere_ligne_txt.count("|") == 15, (
    f"L'en-tête TXT devrait contenir 15 séparateurs '|' (trouvé : {premiere_ligne_txt.count('|')})"
)
assert deuxieme_ligne_txt.count("|") == 15, (
    f"La première ligne de données TXT devrait contenir 15 '|' (trouvé : {deuxieme_ligne_txt.count('|')})"
)

# --- Vérification spécifique de la validité du format JSON ---
with open(CHEMIN_SOURCE_JSON, "r", encoding="utf-8") as f_json:
    contenu_json = json.load(f_json)

assert isinstance(contenu_json, list), "Le fichier JSON doit contenir une liste d'objets"
assert len(contenu_json) == 2000, f"Le JSON doit contenir 2000 objets (trouvé : {len(contenu_json)})"
assert isinstance(contenu_json[0], dict), "Chaque élément JSON doit être un objet (dict)"
assert isinstance(contenu_json[0]["UDI"], int), "UDI doit rester un entier en JSON"
assert isinstance(contenu_json[0]["Air temperature [K]"], (int, float)), (
    "Air temperature [K] doit rester un type numérique en JSON"
)
assert isinstance(contenu_json[0]["date_mesure"], str) and len(contenu_json[0]["date_mesure"]) == 19, (
    "date_mesure doit rester au format chaîne YYYY-MM-DD HH:MM:SS en JSON"
)

# --- Relecture avec pandas selon le format de chaque fichier ---
df_csv_lu = pd.read_csv(CHEMIN_SOURCE_CSV, sep=",", encoding="utf-8")
df_txt_lu = pd.read_csv(CHEMIN_SOURCE_TXT, sep="|", encoding="utf-8")
df_json_lu = pd.read_json(CHEMIN_SOURCE_JSON, orient="records", encoding="utf-8", convert_dates=False)
df_api_lu = pd.read_csv(CHEMIN_STAGING_API, sep=",", encoding="utf-8")

sources_relues = [
    ("data/source/releves.csv", "CSV (,)", df_csv_lu, 4000, 1, 4000),
    ("data/source/releves.txt", "TXT (|)", df_txt_lu, 2000, 4001, 6000),
    ("data/source/releves.json", "JSON (records)", df_json_lu, 2000, 6001, 8000),
    ("data/staging/releves_api.csv", "CSV (,)", df_api_lu, 2000, 8001, 10000),
]

ensembles_udi = []
resume_sources = []

for nom_fichier, format_fichier, df_source, nb_attendu, udi_min_attendu, udi_max_attendu in sources_relues:
    # 1. Nombre de lignes et colonnes
    assert len(df_source) == nb_attendu, (
        f"{nom_fichier} : {len(df_source)} relevés au lieu de {nb_attendu}"
    )
    assert list(df_source.columns) == colonnes_attendues, (
        f"{nom_fichier} : colonnes différentes de ai4i2020_enrichi.csv"
    )

    # 2. Valeurs manquantes
    nb_na = int(df_source.isna().sum().sum())
    assert nb_na == 0, f"{nom_fichier} : {nb_na} valeurs manquantes détectées"

    # 3. Unicité et plage des UDI
    assert df_source["UDI"].is_unique, f"{nom_fichier} : UDI non unique"
    udi_min = int(df_source["UDI"].min())
    udi_max = int(df_source["UDI"].max())
    assert udi_min == udi_min_attendu and udi_max == udi_max_attendu, (
        f"{nom_fichier} : plage UDI [{udi_min}, {udi_max}] != [{udi_min_attendu}, {udi_max_attendu}]"
    )
    ensembles_udi.append(set(df_source["UDI"].tolist()))

    # 4. Présence des 20 machines (M001 à M020)
    nb_machines = int(df_source["machine_id"].nunique())
    assert nb_machines == 20, f"{nom_fichier} : {nb_machines} machines au lieu de 20"

    # 5. Conservation et format des dates de mesure
    dates_parsees = pd.to_datetime(df_source["date_mesure"], format="%Y-%m-%d %H:%M:%S", errors="raise")
    assert len(dates_parsees) == nb_attendu, f"{nom_fichier} : dates invalides"
    date_min = str(df_source["date_mesure"].min())
    date_max = str(df_source["date_mesure"].max())

    resume_sources.append({
        "Fichier": nom_fichier,
        "Format": format_fichier,
        "Releves": len(df_source),
        "Colonnes": df_source.shape[1],
        "Machines": nb_machines,
        "UDI_min": udi_min,
        "UDI_max": udi_max,
        "Date_min": date_min,
        "Date_max": date_max,
        "Validation": "OK",
    })

# Vérification de l'absence de chevauchement entre les sources et de la conservation des 10 000 relevés
udi_total = set().union(*ensembles_udi)
somme_lignes = sum(len(s) for s in ensembles_udi)
assert somme_lignes == 10000, f"Nombre total de relevés incorrect : {somme_lignes}"
assert len(udi_total) == 10000, (
    f"Chevauchement ou perte d'UDI détecté : {len(udi_total)} UDI distincts sur {somme_lignes} relevés"
)

print("\n--- Tableau récapitulatif des 4 fichiers générés ---")
df_resume = pd.DataFrame(resume_sources)
print(df_resume.to_string(index=False))
print(f"\nTotal des relevés conservés : {somme_lignes} (UDI distincts : {len(udi_total)})")


# ==============================================================================
# 6. Reconstitution temporaire et comparaison avec ai4i2020_enrichi.csv
# ==============================================================================
print("\n" + "=" * 80)
print("E. COMPARAISON ENTRE DATASET RECONSTITUÉ ET DATASET ENRICHI")
print("=" * 80)

df_reconstitue = pd.concat(
    [df_csv_lu, df_txt_lu, df_json_lu, df_api_lu],
    ignore_index=True,
)
df_reconstitue = df_reconstitue.sort_values("UDI").reset_index(drop=True)

assert df_reconstitue.shape == df_trie.shape, (
    f"Dimensions reconstituées {df_reconstitue.shape} != {df_trie.shape}"
)
assert list(df_reconstitue.columns) == list(df_trie.columns), (
    "Les colonnes du dataset reconstitué diffèrent du dataset enrichi"
)

# Comparaison colonne par colonne en tenant compte des conversions de types CSV/TXT/JSON
colonnes_texte = ["Product ID", "Type", "machine_id", "date_mesure"]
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

for col in colonnes_texte:
    identique = (df_reconstitue[col].astype(str) == df_trie[col].astype(str)).all()
    assert identique, f"Différence détectée sur la colonne texte '{col}'"

for col in colonnes_entieres:
    identique = (df_reconstitue[col].astype("int64") == df_trie[col].astype("int64")).all()
    assert identique, f"Différence détectée sur la colonne entière '{col}'"

ecart_max_global = 0.0
for col in colonnes_flottantes:
    ecart_max = float((df_reconstitue[col].astype(float) - df_trie[col].astype(float)).abs().max())
    ecart_max_global = max(ecart_max_global, ecart_max)
    assert ecart_max < 1e-9, (
        f"Écart numérique trop élevé sur '{col}' : {ecart_max}"
    )

print(f"Dimensions comparées         : {df_reconstitue.shape} == {df_trie.shape}")
print(f"Colonnes texte identiques    : {len(colonnes_texte)}/{len(colonnes_texte)}")
print(f"Colonnes entières identiques : {len(colonnes_entieres)}/{len(colonnes_entieres)}")
print(f"Écart maximal sur flottants  : {ecart_max_global:.2e} (seuil < 1e-9)")
print("Résultat : Reconstitution 100 % conforme à ai4i2020_enrichi.csv (aucune perte ni altération).")


# ==============================================================================
# 7. Aperçu de chaque source générée
# ==============================================================================
print("\n" + "=" * 80)
print("F. APERÇU DE CHAQUE SOURCE GÉNÉRÉE (3 premières lignes)")
print("=" * 80)

print("\n--- 1. data/source/releves.csv ---")
print(df_csv_lu.head(3))

print("\n--- 2. data/source/releves.txt (et extrait brut avec séparateur '|') ---")
print(f"En-tête brut : {premiere_ligne_txt}")
print(f"Ligne 1 brute: {deuxieme_ligne_txt}")
print(df_txt_lu.head(3))

print("\n--- 3. data/source/releves.json (et premier objet JSON) ---")
print("Premier objet JSON :")
print(json.dumps(contenu_json[0], indent=2, ensure_ascii=False))
print(df_json_lu.head(3))

print("\n--- 4. data/staging/releves_api.csv ---")
print(df_api_lu.head(3))
