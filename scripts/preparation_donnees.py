"""
Phase 1 - Étape 1 : Exploration, analyse et enrichissement du dataset AI4I 2020.

Ce script charge le fichier source ai4i2020.csv sans le modifier, réalise une
exploration complète des données, identifie d'éventuels problèmes de qualité,
puis ajoute deux colonnes simulées (machine_id et date_mesure) avant de
sauvegarder le résultat dans data/staging/ai4i2020_enrichi.csv.
"""

from pathlib import Path
import pandas as pd


# Configuration de l'affichage pandas pour voir toutes les colonnes dans le terminal
pd.set_option("display.max_columns", None)
pd.set_option("display.width", 1000)

# ==============================================================================
# 1. Définition des chemins relatifs portables
# ==============================================================================
# Racine du projet = dossier parent du dossier "scripts"
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_SOURCE = RACINE_PROJET / "data" / "source" / "ai4i2020.csv"
CHEMIN_STAGING = RACINE_PROJET / "data" / "staging" / "ai4i2020_enrichi.csv"


# ==============================================================================
# 2. Chargement du dataset original (lecture seule, sans modification)
# ==============================================================================
print("=" * 80)
print("A. EXPLORATION ET ANALYSE DES DONNÉES")
print("=" * 80)

# Chargement avec utf-8-sig pour gérer le caractère BOM éventuel en début de fichier
df = pd.read_csv(CHEMIN_SOURCE, encoding="utf-8-sig")
print(f"\nFichier chargé : {CHEMIN_SOURCE}")

# Affichage des cinq premières lignes
print("\n--- 1. Cinq premières lignes ---")
print(df.head())

# Affichage des dimensions (nombre de lignes et de colonnes)
nb_lignes, nb_colonnes = df.shape
print(f"\n--- 2. Dimensions du dataset ---")
print(f"Nombre de lignes   : {nb_lignes}")
print(f"Nombre de colonnes : {nb_colonnes}")

# Affichage des noms et des types de colonnes
print("\n--- 3. Noms et types des colonnes ---")
print(df.dtypes)

# Vérification des valeurs manquantes
print("\n--- 4. Valeurs manquantes par colonne ---")
valeurs_manquantes = df.isna().sum()
print(valeurs_manquantes)
print(f"Total de valeurs manquantes : {valeurs_manquantes.sum()}")

# Vérification des doublons
print("\n--- 5. Vérification des doublons ---")
nb_doublons_lignes = df.duplicated().sum()
nb_doublons_product_id = df["Product ID"].duplicated().sum()
print(f"Nombre de lignes entièrement dupliquées : {nb_doublons_lignes}")
print(f"Nombre de doublons sur 'Product ID'    : {nb_doublons_product_id}")

# Vérification de l'unicité de la colonne UDI
print("\n--- 6. Unicité de la colonne UDI ---")
udi_unique = df["UDI"].is_unique
nb_udi_distincts = df["UDI"].nunique()
print(f"La colonne UDI est unique : {udi_unique}")
print(f"Nombre de valeurs UDI distinctes : {nb_udi_distincts} / {nb_lignes}")

# Statistiques descriptives des variables numériques
print("\n--- 7. Statistiques descriptives des variables numériques ---")
print(df.describe().round(3))

# Distribution des types de produits L, M et H
print("\n--- 8. Distribution des types (L, M, H) ---")
dist_types = df["Type"].value_counts()
pct_types = (df["Type"].value_counts(normalize=True) * 100).round(2)
tableau_types = pd.DataFrame({"Nombre": dist_types, "Pourcentage (%)": pct_types})
print(tableau_types)

# Nombre et pourcentage de relevés avec et sans panne
print("\n--- 9. Distribution de 'Machine failure' (0 = sans panne, 1 = avec panne) ---")
dist_pannes = df["Machine failure"].value_counts().sort_index()
pct_pannes = (df["Machine failure"].value_counts(normalize=True).sort_index() * 100).round(2)
tableau_pannes = pd.DataFrame({"Nombre": dist_pannes, "Pourcentage (%)": pct_pannes})
print(tableau_pannes)

# Distribution des 5 modes de panne
print("\n--- 10. Distribution des modes de panne (TWF, HDF, PWF, OSF, RNF) ---")
modes_panne = ["TWF", "HDF", "PWF", "OSF", "RNF"]
for mode in modes_panne:
    nb_cas = int((df[mode] == 1).sum())
    pct_cas = (nb_cas / nb_lignes) * 100
    print(f"{mode} : {nb_cas} relevés ({pct_cas:.2f}%)")

# Identification des incohérences entre Machine failure et les 5 modes de panne
print("\n--- 11. Incohérences entre 'Machine failure' et les modes de panne ---")
somme_modes = df[modes_panne].sum(axis=1)

# Cas A : Machine failure = 1 mais aucun mode de panne actif (somme == 0)
panne_sans_mode = df[(df["Machine failure"] == 1) & (somme_modes == 0)]

# Cas B : Machine failure = 0 mais au moins un mode de panne actif (somme > 0)
mode_sans_panne = df[(df["Machine failure"] == 0) & (somme_modes > 0)]

# Cas C (informatif) : plusieurs modes de panne simultanés (somme > 1)
pannes_multiples = df[somme_modes > 1]

print(f"Relevés avec Machine failure = 1 et aucun mode = 1 : {len(panne_sans_mode)}")
if len(panne_sans_mode) > 0:
    print("  Exemples UDI :", panne_sans_mode["UDI"].head(10).tolist())

print(f"Relevés avec Machine failure = 0 et au moins un mode = 1 : {len(mode_sans_panne)}")
if len(mode_sans_panne) > 0:
    print("  Détail des modes actifs quand Machine failure = 0 :")
    print(mode_sans_panne[modes_panne].sum())
    print("  Exemples UDI :", mode_sans_panne["UDI"].head(10).tolist())

print(f"Relevés avec plusieurs modes de panne simultanés : {len(pannes_multiples)}")

# Identification des problèmes potentiels de qualité des données (sans modification)
print("\n--- 12. Problèmes potentiels de qualité des données (constat uniquement) ---")
# 1) Vérification des noms de colonnes (espaces et crochets gênants pour SQL/API)
cols_speciales = [c for c in df.columns if " " in c or "[" in c or "]" in c]
print(f"Colonnes avec espaces ou crochets ({len(cols_speciales)}) : {cols_speciales}")

# 2) Vérification de la cohérence entre le préfixe de Product ID et la colonne Type
prefixe_product_id = df["Product ID"].str[0]
nb_incoherences_type = int((prefixe_product_id != df["Type"]).sum())
print(f"Incohérences entre préfixe de 'Product ID' et 'Type' : {nb_incoherences_type}")

# 3) Vérification de valeurs extrêmes ou particulières (ex : usure outil nulle, températures inversées)
nb_usure_nulle = int((df["Tool wear [min]"] == 0).sum())
nb_temp_air_sup_process = int((df["Air temperature [K]"] >= df["Process temperature [K]"]).sum())
nb_vitesse_nulle_ou_neg = int((df["Rotational speed [rpm]"] <= 0).sum())
nb_couple_nul_ou_neg = int((df["Torque [Nm]"] <= 0).sum())
print(f"Relevés avec Tool wear [min] == 0               : {nb_usure_nulle}")
print(f"Relevés avec Air temp >= Process temp            : {nb_temp_air_sup_process}")
print(f"Relevés avec Rotational speed <= 0               : {nb_vitesse_nulle_ou_neg}")
print(f"Relevés avec Torque <= 0                         : {nb_couple_nul_ou_neg}")
print("Absence d'identifiant machine et d'horodatage dans le fichier source (d'où l'enrichissement suivant).")


# ==============================================================================
# 3. Enrichissement du dataset (colonnes simulées)
# ==============================================================================
print("\n" + "=" * 80)
print("B. ENRICHISSEMENT DU DATASET")
print("=" * 80)

# Copie du DataFrame original pour ne pas altérer les données d'origine en mémoire
df_enrichi = df.copy()

# IMPORTANT : Les deux colonnes ci-dessous (machine_id et date_mesure) sont SIMULÉES,
# car elles n'existent pas dans le dataset original AI4I 2020.

# --- 1) Colonne simulée : machine_id ---
# Répartition déterministe et reproductible sur 20 machines (M001 à M020)
# grâce au modulo sur UDI : UDI=1 -> M001, ..., UDI=20 -> M020, UDI=21 -> M001.
numeros_machines = ((df_enrichi["UDI"] - 1) % 20) + 1
df_enrichi["machine_id"] = "M" + numeros_machines.astype(str).str.zfill(3)

print("\n--- Vérification de la colonne simulée 'machine_id' ---")
nb_machines_distinctes = df_enrichi["machine_id"].nunique()
repartition_machines = df_enrichi["machine_id"].value_counts().sort_index()
print(f"Nombre de machines distinctes : {nb_machines_distinctes}")
print("Nombre de relevés par machine :")
print(repartition_machines)

# --- 2) Colonne simulée : date_mesure ---
# Horodatages simulés à partir du 1er janvier 2025 à 00:00:00, avec un pas de 1 heure
# basé sur UDI : UDI=1 -> 2025-01-01 00:00:00, UDI=2 -> 2025-01-01 01:00:00, etc.
date_depart = pd.Timestamp("2025-01-01 00:00:00")
horodatages = date_depart + pd.to_timedelta(df_enrichi["UDI"] - 1, unit="h")
df_enrichi["date_mesure"] = horodatages.dt.strftime("%Y-%m-%d %H:%M:%S")

print("\n--- Vérification de la colonne simulée 'date_mesure' ---")
print(f"Date minimale : {df_enrichi['date_mesure'].min()}")
print(f"Date maximale : {df_enrichi['date_mesure'].max()}")

# Vérification de la cohérence des dates générées (écart constant d'1 heure si trié par UDI)
dates_triees = pd.to_datetime(df_enrichi.sort_values("UDI")["date_mesure"])
ecarts_heures = dates_triees.diff().dropna().dt.total_seconds() / 3600
tous_ecarts_1h = bool((ecarts_heures == 1.0).all())
nb_dates_uniques = df_enrichi["date_mesure"].nunique()
print(f"Nombre de dates distinctes             : {nb_dates_uniques} / {len(df_enrichi)}")
print(f"Intervalle constant de 1h entre relevés: {tous_ecarts_1h}")


# ==============================================================================
# 4. Sauvegarde et vérification du dataset enrichi
# ==============================================================================
print("\n" + "=" * 80)
print("C. SAUVEGARDE ET VÉRIFICATION DU DATASET ENRICHI")
print("=" * 80)

# Création du dossier de destination s'il n'existe pas encore
CHEMIN_STAGING.parent.mkdir(parents=True, exist_ok=True)

# Sauvegarde dans data/staging/ai4i2020_enrichi.csv sans écraser le fichier original
df_enrichi.to_csv(CHEMIN_STAGING, index=False, encoding="utf-8")
print(f"\nDataset enrichi sauvegardé dans : {CHEMIN_STAGING}")

# Relecture du fichier sauvegardé pour contrôler le résultat réel sur disque
df_verif = pd.read_csv(CHEMIN_STAGING, encoding="utf-8")
nb_lignes_enrichi, nb_colonnes_enrichi = df_verif.shape

print(f"\n--- Contrôles après sauvegarde ---")
print(f"Dimensions du fichier enrichi : {nb_lignes_enrichi} lignes x {nb_colonnes_enrichi} colonnes")
print(f"Dimensions attendues (10000 x 16) conformes : {nb_lignes_enrichi == 10000 and nb_colonnes_enrichi == 16}")

# Vérification de l'absence de valeurs manquantes dans les deux nouvelles colonnes
manquants_machine_id = int(df_verif["machine_id"].isna().sum())
manquants_date_mesure = int(df_verif["date_mesure"].isna().sum())
print(f"Valeurs manquantes dans 'machine_id'  : {manquants_machine_id}")
print(f"Valeurs manquantes dans 'date_mesure' : {manquants_date_mesure}")

# Vérification que les 14 colonnes originales sont restées strictement inchangées
colonnes_originales = list(df.columns)
valeurs_identiques = df[colonnes_originales].equals(df_verif[colonnes_originales])
print(f"Colonnes originales strictement inchangées : {valeurs_identiques}")

# Aperçu du dataset enrichi
print("\n--- Aperçu du dataset enrichi (5 premières lignes) ---")
print(df_verif.head())
print("\n--- Aperçu du dataset enrichi (5 dernières lignes) ---")
print(df_verif.tail())
