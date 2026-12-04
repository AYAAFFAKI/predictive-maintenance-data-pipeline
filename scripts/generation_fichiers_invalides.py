"""
Phase 1 - Étape 4 : Création des fichiers invalides et simulation des problèmes
de qualité des données.

Ce script génère six fichiers de test dans data/source/ à partir d'un petit
échantillon de 5 relevés valides issus de data/staging/ai4i2020_enrichi.csv.
Chaque fichier simule un défaut précis (fichier vide, colonne manquante, JSON
mal formé, schema drift, type invalide, valeurs manquantes) afin de tester
ultérieurement les contrats de données et la mise en quarantaine.
"""

import json
from pathlib import Path
import pandas as pd


# Configuration de l'affichage pandas dans le terminal
pd.set_option("display.max_columns", None)
pd.set_option("display.width", 1000)

# ==============================================================================
# 1. Définition des chemins relatifs portables
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_ENRICHI = RACINE_PROJET / "data" / "staging" / "ai4i2020_enrichi.csv"
DOSSIER_SOURCE = RACINE_PROJET / "data" / "source"

CHEMIN_VIDE = DOSSIER_SOURCE / "vide.csv"
CHEMIN_MAUVAIS = DOSSIER_SOURCE / "mauvais.csv"
CHEMIN_CASSE = DOSSIER_SOURCE / "casse.json"
CHEMIN_SCHEMA_DRIFT = DOSSIER_SOURCE / "schema_drift.csv"
CHEMIN_TYPES_INVALIDES = DOSSIER_SOURCE / "types_invalides.csv"
CHEMIN_VALEURS_MANQUANTES = DOSSIER_SOURCE / "valeurs_manquantes.csv"


# ==============================================================================
# 2. Chargement du dataset enrichi et sélection de 5 relevés valides
# ==============================================================================
print("=" * 80)
print("A. CHARGEMENT DU DATASET ENRICHI ET PRÉPARATION DE L'ÉCHANTILLON")
print("=" * 80)

assert CHEMIN_ENRICHI.exists(), f"Dataset enrichi introuvable : {CHEMIN_ENRICHI}"
df_enrichi = pd.read_csv(CHEMIN_ENRICHI, encoding="utf-8")

assert df_enrichi.shape == (10000, 16), (
    f"Dimensions inattendues : {df_enrichi.shape} au lieu de (10000, 16)"
)
colonnes_officielles = list(df_enrichi.columns)

# Échantillon déterministe de 5 relevés valides (UDI 1 à 5)
df_echantillon = df_enrichi.sort_values("UDI").head(5).reset_index(drop=True).copy()
print(f"Dataset enrichi chargé : {df_enrichi.shape[0]} lignes x {df_enrichi.shape[1]} colonnes")
print(f"Échantillon de base    : {len(df_echantillon)} relevés (UDI {df_echantillon['UDI'].min()} à {df_echantillon['UDI'].max()})")

DOSSIER_SOURCE.mkdir(parents=True, exist_ok=True)


# ==============================================================================
# 3. Génération des 6 scénarios de fichiers invalides
# ==============================================================================
print("\n" + "=" * 80)
print("B. GÉNÉRATION DES 6 FICHIERS DE TEST INVALIDES")
print("=" * 80)

# --- Scénario 1 : Fichier vide (0 octet) ---
CHEMIN_VIDE.write_bytes(b"")
print(f"[1] Fichier vide généré            : {CHEMIN_VIDE}")

# --- Scénario 2 : Colonne obligatoire manquante (suppression de UDI) ---
df_mauvais = df_echantillon.drop(columns=["UDI"]).copy()
df_mauvais.to_csv(CHEMIN_MAUVAIS, sep=",", index=False, encoding="utf-8")
print(f"[2] Colonne manquante généré       : {CHEMIN_MAUVAIS}")

# --- Scénario 3 : JSON mal formé (crochet de fermeture manquant) ---
premier_releve = df_echantillon.iloc[0].to_dict()
json_valide = json.dumps([premier_releve], indent=2, ensure_ascii=False)
# Suppression volontaire du dernier caractère ']' pour casser la syntaxe JSON
json_casse = json_valide.rstrip()[:-1] + "\n"
CHEMIN_CASSE.write_text(json_casse, encoding="utf-8")
print(f"[3] JSON mal formé généré          : {CHEMIN_CASSE}")

# --- Scénario 4 : Schema Drift (ajout de la colonne inattendue 'nouveau_capteur') ---
df_drift = df_echantillon.copy()
df_drift["nouveau_capteur"] = [1.25, 1.30, 1.28, 1.35, 1.22]
df_drift.to_csv(CHEMIN_SCHEMA_DRIFT, sep=",", index=False, encoding="utf-8")
print(f"[4] Schema Drift généré            : {CHEMIN_SCHEMA_DRIFT}")

# --- Scénario 5 : Types de données invalides ('ERREUR' dans Torque [Nm]) ---
df_types = df_echantillon.copy()
# Conversion en object pour insérer une chaîne sans modifier les autres nombres
df_types["Torque [Nm]"] = df_types["Torque [Nm]"].astype(object)
df_types.loc[2, "Torque [Nm]"] = "ERREUR"
df_types.to_csv(CHEMIN_TYPES_INVALIDES, sep=",", index=False, encoding="utf-8")
print(f"[5] Types invalides généré         : {CHEMIN_TYPES_INVALIDES}")

# --- Scénario 6 : Valeurs manquantes (machine_id et date_mesure sur 2 lignes) ---
df_manquants = df_echantillon.copy()
df_manquants.loc[1, "machine_id"] = None
df_manquants.loc[3, "date_mesure"] = None
df_manquants.to_csv(CHEMIN_VALEURS_MANQUANTES, sep=",", index=False, encoding="utf-8")
print(f"[6] Valeurs manquantes généré      : {CHEMIN_VALEURS_MANQUANTES}")


# ==============================================================================
# 4. Relecture et validation des défauts attendus dans chaque fichier
# ==============================================================================
print("\n" + "=" * 80)
print("C. VALIDATION DES DÉFAUTS SIMULÉS (RELECTURE SUR DISQUE)")
print("=" * 80)

# 1. Vérification de vide.csv (exactement 0 octet)
taille_vide = CHEMIN_VIDE.stat().st_size
assert taille_vide == 0, f"vide.csv doit faire 0 octet (trouvé : {taille_vide})"
print(f"[OK] vide.csv : taille vérifiée = {taille_vide} octet")

# 2. Vérification de mauvais.csv (15 colonnes, sans UDI)
df_mauvais_lu = pd.read_csv(CHEMIN_MAUVAIS, encoding="utf-8")
assert df_mauvais_lu.shape == (5, 15), (
    f"mauvais.csv : dimensions {df_mauvais_lu.shape} au lieu de (5, 15)"
)
assert "UDI" not in df_mauvais_lu.columns, "mauvais.csv ne doit pas contenir la colonne UDI"
assert list(df_mauvais_lu.columns) == [c for c in colonnes_officielles if c != "UDI"], (
    "mauvais.csv : les 15 autres colonnes ne correspondent pas au schéma officiel"
)
print(f"[OK] mauvais.csv : {df_mauvais_lu.shape[0]} lignes x {df_mauvais_lu.shape[1]} colonnes ('UDI' absente)")

# 3. Vérification de casse.json (doit déclencher json.JSONDecodeError)
erreur_json_detectee = None
try:
    with open(CHEMIN_CASSE, "r", encoding="utf-8") as f:
        json.load(f)
except json.JSONDecodeError as exc:
    erreur_json_detectee = str(exc)

assert erreur_json_detectee is not None, "casse.json aurait dû déclencher une JSONDecodeError"
print(f"[OK] casse.json : JSONDecodeError déclenchée comme prévu ({erreur_json_detectee})")

# 4. Vérification de schema_drift.csv (17 colonnes dont nouveau_capteur)
df_drift_lu = pd.read_csv(CHEMIN_SCHEMA_DRIFT, encoding="utf-8")
assert df_drift_lu.shape == (5, 17), (
    f"schema_drift.csv : dimensions {df_drift_lu.shape} au lieu de (5, 17)"
)
assert "nouveau_capteur" in df_drift_lu.columns, "schema_drift.csv doit contenir 'nouveau_capteur'"
assert list(df_drift_lu.columns) == colonnes_officielles + ["nouveau_capteur"], (
    "schema_drift.csv : colonnes inattendues"
)
assert pd.api.types.is_numeric_dtype(df_drift_lu["nouveau_capteur"]), (
    "'nouveau_capteur' doit être numérique"
)
print(f"[OK] schema_drift.csv : {df_drift_lu.shape[0]} lignes x {df_drift_lu.shape[1]} colonnes (colonne 'nouveau_capteur' présente)")

# 5. Vérification de types_invalides.csv ('ERREUR' dans Torque [Nm])
df_types_lu = pd.read_csv(CHEMIN_TYPES_INVALIDES, encoding="utf-8")
assert df_types_lu.shape == (5, 16), (
    f"types_invalides.csv : dimensions {df_types_lu.shape} au lieu de (5, 16)"
)
assert df_types_lu.loc[2, "Torque [Nm]"] == "ERREUR", (
    "types_invalides.csv : la valeur 'ERREUR' attendue à l'index 2 est absente"
)
nb_non_numeriques = int(pd.to_numeric(df_types_lu["Torque [Nm]"], errors="coerce").isna().sum())
assert nb_non_numeriques == 1, (
    f"types_invalides.csv : {nb_non_numeriques} valeur(s) non numérique(s) au lieu de 1"
)
print(f"[OK] types_invalides.csv : {df_types_lu.shape[0]} lignes x {df_types_lu.shape[1]} colonnes (1 valeur 'ERREUR' dans 'Torque [Nm]')")

# 6. Vérification de valeurs_manquantes.csv (exactement 2 valeurs manquantes)
df_manquants_lu = pd.read_csv(CHEMIN_VALEURS_MANQUANTES, encoding="utf-8")
assert df_manquants_lu.shape == (5, 16), (
    f"valeurs_manquantes.csv : dimensions {df_manquants_lu.shape} au lieu de (5, 16)"
)
na_machine = int(df_manquants_lu["machine_id"].isna().sum())
na_date = int(df_manquants_lu["date_mesure"].isna().sum())
na_total = int(df_manquants_lu.isna().sum().sum())
assert na_machine == 1 and na_date == 1 and na_total == 2, (
    f"valeurs_manquantes.csv : NaN attendus (1 machine_id, 1 date_mesure, 2 total), "
    f"trouvés ({na_machine}, {na_date}, {na_total})"
)
assert pd.isna(df_manquants_lu.loc[1, "machine_id"]) and pd.isna(df_manquants_lu.loc[3, "date_mesure"]), (
    "Les deux valeurs manquantes doivent être sur deux relevés différents (index 1 et 3)"
)
print(f"[OK] valeurs_manquantes.csv : {df_manquants_lu.shape[0]} lignes x {df_manquants_lu.shape[1]} colonnes (2 NaN : 1 dans 'machine_id', 1 dans 'date_mesure')")


# ==============================================================================
# 5. Aperçu du contenu de chaque fichier invalide
# ==============================================================================
print("\n" + "=" * 80)
print("D. APERÇU DE CHAQUE FICHIER DE TEST GÉNÉRÉ")
print("=" * 80)

print("\n--- 1. data/source/vide.csv ---")
print(f"(Fichier vide : {taille_vide} octet)")

print("\n--- 2. data/source/mauvais.csv ---")
print(df_mauvais_lu)

print("\n--- 3. data/source/casse.json (contenu brut) ---")
print(CHEMIN_CASSE.read_text(encoding="utf-8"))

print("\n--- 4. data/source/schema_drift.csv ---")
print(df_drift_lu)

print("\n--- 5. data/source/types_invalides.csv ---")
print(df_types_lu)

print("\n--- 6. data/source/valeurs_manquantes.csv ---")
print(df_manquants_lu)
