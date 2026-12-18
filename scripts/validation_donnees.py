"""
Phase 3 - Étapes 2 et 3 : Validation des données et détection du Schema Drift.

Ce module charge le contrat centralisé (config/contrat_donnees.json), lit les
fichiers bruts archivés dans Bronze (CSV, TXT '|', JSON Batch et JSON API) sans
jamais les modifier, détecte explicitement le Schema Drift, vérifie les types,
les valeurs manquantes, les contraintes métier et l'unicité des UDI (intra et
inter-fichiers) selon une politique de rejet complet du fichier non conforme.
"""

import csv
import difflib
import json
import math
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.ingestion_batch import calculer_sha256
except ModuleNotFoundError:
    from ingestion_batch import calculer_sha256


# ==============================================================================
# 1. Configuration par défaut
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_CONTRAT_DEFAUT = RACINE_PROJET / "config" / "contrat_donnees.json"

VALEURS_MANQUANTES_TEXTE = {"", "na", "nan", "null", "none", "n/a"}
PRIORITE_SOURCES = {"CSV": 1, "TXT": 2, "JSON": 3, "API": 4}
MAX_DETAILS_ERREURS = 50


# ==============================================================================
# 2. Chargement du contrat de données
# ==============================================================================
def charger_contrat_donnees(chemin_contrat: Path = CHEMIN_CONTRAT_DEFAUT) -> dict:
    """Charge et valide la structure minimale du contrat de données JSON."""
    chemin_contrat = Path(chemin_contrat)
    if not chemin_contrat.is_file():
        raise FileNotFoundError(f"Contrat de données introuvable : {chemin_contrat}")

    with open(chemin_contrat, "r", encoding="utf-8") as fichier:
        contrat = json.load(fichier)

    if "version" not in contrat or "colonnes" not in contrat:
        raise ValueError(f"Contrat de données invalide : {chemin_contrat}")
    return contrat


# ==============================================================================
# 3. Détection explicite du Schema Drift
# ==============================================================================
def detecter_schema_drift(
    nom_fichier: str,
    colonnes_observees: list[str],
    colonnes_attendues: list[str],
    variations_json: list[dict] | None = None,
) -> dict:
    """
    Analyse les différences entre le schéma observé et le schéma officiel du contrat :
    colonnes manquantes, supplémentaires, dupliquées, renommages probables et
    variations de clés entre objets JSON.
    """
    compteur = Counter(colonnes_observees)
    dupliquees = [col for col, nb in compteur.items() if nb > 1]

    ensemble_attendues = set(colonnes_attendues)
    ensemble_observees = set(colonnes_observees)

    manquantes = [col for col in colonnes_attendues if col not in ensemble_observees]
    supplementaires = [col for col in colonnes_observees if col not in ensemble_attendues]

    # Identification des renommages probables (similarité textuelle ou même position)
    renommees = []
    if manquantes and supplementaires:
        restantes_supp = list(supplementaires)
        for col_manquante in manquantes:
            correspondances = difflib.get_close_matches(
                col_manquante, restantes_supp, n=1, cutoff=0.55
            )
            if correspondances:
                cible = correspondances[0]
                renommees.append({"attendue": col_manquante, "observee": cible})
                restantes_supp.remove(cible)
            elif len(manquantes) == len(supplementaires) == 1:
                cible = restantes_supp[0]
                renommees.append({"attendue": col_manquante, "observee": cible})
                restantes_supp.remove(cible)

    ordre_different = (
        not dupliquees
        and not manquantes
        and not supplementaires
        and colonnes_observees != colonnes_attendues
    )

    drift_detecte = bool(
        dupliquees or manquantes or supplementaires or ordre_different or variations_json
    )

    motifs = []
    if dupliquees:
        motifs.append(f"Colonnes dupliquées détectées : {dupliquees}")
    if manquantes:
        motifs.append(f"Colonnes obligatoires manquantes : {manquantes}")
    if supplementaires:
        motifs.append(f"Colonnes supplémentaires inattendues : {supplementaires}")
    if renommees:
        details_renom = [f"'{r['attendue']}' -> '{r['observee']}'" for r in renommees]
        motifs.append(f"Colonnes probablement renommées : {', '.join(details_renom)}")
    if ordre_different:
        motifs.append("Ordre des colonnes différent du contrat officiel.")
    if variations_json:
        motifs.append(
            f"Variations de clés détectées entre objets JSON ({len(variations_json)} objet(s))."
        )

    return {
        "fichier": nom_fichier,
        "drift_detecte": drift_detecte,
        "colonnes_attendues": colonnes_attendues,
        "colonnes_observees": colonnes_observees,
        "manquantes": manquantes,
        "supplementaires": supplementaires,
        "dupliquees": dupliquees,
        "renommees": renommees,
        "ordre_different": ordre_different,
        "variations_json": variations_json or [],
        "motifs": motifs,
    }


# ==============================================================================
# 4. Lecture brute des fichiers (CSV, TXT '|', JSON Batch/API)
# ==============================================================================
def _lire_fichier_brut(
    chemin_fichier: Path,
    format_source: str,
    colonnes_attendues: list[str],
) -> tuple[list[str], list[dict], dict | None]:
    """
    Lit un fichier brut sans jamais le modifier.
    Retourne `(colonnes_observees, lignes_dicts, erreur_structure_ou_None)`.
    """
    if chemin_fichier.stat().st_size == 0:
        return [], [], {
            "categorie": "fichier_vide",
            "erreurs": [{
                "ligne": None,
                "colonne": None,
                "motif": f"Le fichier '{chemin_fichier.name}' est vide (0 octet).",
            }],
        }

    fmt = format_source.upper()
    if fmt in ("CSV", "TXT"):
        separateur = "," if fmt == "CSV" else "|"
        try:
            with open(chemin_fichier, "r", encoding="utf-8", newline="") as fichier:
                lecteur = csv.reader(fichier, delimiter=separateur)
                lignes_brutes = list(lecteur)
        except UnicodeDecodeError as exc:
            return [], [], {
                "categorie": "erreur_syntaxe",
                "erreurs": [{
                    "ligne": None,
                    "colonne": None,
                    "motif": f"Erreur d'encodage UTF-8 dans '{chemin_fichier.name}' : {exc}",
                }],
            }

        if not lignes_brutes or not any(c.strip() for c in lignes_brutes[0]):
            return [], [], {
                "categorie": "fichier_vide",
                "erreurs": [{
                    "ligne": 1,
                    "colonne": None,
                    "motif": f"Le fichier '{chemin_fichier.name}' ne contient aucun en-tête valide.",
                }],
            }

        colonnes_observees = lignes_brutes[0]
        if len(lignes_brutes) == 1:
            return colonnes_observees, [], {
                "categorie": "fichier_vide",
                "erreurs": [{
                    "ligne": None,
                    "colonne": None,
                    "motif": f"Le fichier '{chemin_fichier.name}' contient un en-tête mais aucun relevé.",
                }],
            }

        # Vérification des longueurs de lignes avant transformation en dict
        lignes_dicts = []
        erreurs_syntaxe = []
        nb_cols_entete = len(colonnes_observees)
        for num_ligne, valeurs in enumerate(lignes_brutes[1:], start=2):
            if len(valeurs) != nb_cols_entete:
                erreurs_syntaxe.append({
                    "ligne": num_ligne,
                    "colonne": None,
                    "motif": (
                        f"Nombre de champs incorrect à la ligne {num_ligne} : "
                        f"{len(valeurs)} au lieu de {nb_cols_entete}."
                    ),
                })
                if len(erreurs_syntaxe) >= MAX_DETAILS_ERREURS:
                    break
            else:
                lignes_dicts.append(dict(zip(colonnes_observees, valeurs)))

        if erreurs_syntaxe:
            return colonnes_observees, [], {
                "categorie": "erreur_syntaxe",
                "erreurs": erreurs_syntaxe,
            }

        return colonnes_observees, lignes_dicts, None

    if fmt in ("JSON", "API"):
        try:
            with open(chemin_fichier, "r", encoding="utf-8") as fichier:
                donnees = json.load(fichier)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return [], [], {
                "categorie": "syntaxe_json",
                "erreurs": [{
                    "ligne": getattr(exc, "lineno", None),
                    "colonne": None,
                    "motif": f"Syntaxe JSON invalide dans '{chemin_fichier.name}' : {exc}",
                }],
            }

        if not isinstance(donnees, list):
            return [], [], {
                "categorie": "syntaxe_json",
                "erreurs": [{
                    "ligne": 1,
                    "colonne": None,
                    "motif": f"Le fichier JSON '{chemin_fichier.name}' doit contenir une liste d'objets.",
                }],
            }

        if len(donnees) == 0:
            return [], [], {
                "categorie": "fichier_vide",
                "erreurs": [{
                    "ligne": None,
                    "colonne": None,
                    "motif": f"Le fichier JSON '{chemin_fichier.name}' contient une liste vide ([]).",
                }],
            }

        if not isinstance(donnees[0], dict):
            return [], [], {
                "categorie": "syntaxe_json",
                "erreurs": [{
                    "ligne": 1,
                    "colonne": None,
                    "motif": "Le premier élément JSON n'est pas un objet (dict).",
                }],
            }

        colonnes_observees = list(donnees[0].keys())
        variations = []
        for idx, obj in enumerate(donnees):
            if not isinstance(obj, dict):
                variations.append({
                    "index": idx,
                    "motif": f"Élément JSON à l'index {idx} n'est pas un objet.",
                })
            else:
                cles_obj = list(obj.keys())
                if cles_obj != colonnes_observees:
                    variations.append({
                        "index": idx,
                        "cles_observees": cles_obj,
                    })
            if len(variations) >= MAX_DETAILS_ERREURS:
                break

        if variations:
            drift = detecter_schema_drift(
                nom_fichier=chemin_fichier.name,
                colonnes_observees=colonnes_observees,
                colonnes_attendues=colonnes_attendues,
                variations_json=variations,
            )
            return colonnes_observees, [], {
                "categorie": "schema_drift",
                "drift": drift,
                "erreurs": [{
                    "ligne": v.get("index", 0) + 1,
                    "colonne": None,
                    "motif": (
                        f"Variation de clés JSON sur l'objet {v.get('index')} : "
                        f"attendu {colonnes_observees}, observé {v.get('cles_observees', v.get('motif'))}."
                    ),
                } for v in variations],
            }

        return colonnes_observees, donnees, None

    raise ValueError(f"Format non supporté pour la validation : {format_source}")


# ==============================================================================
# 5. Contrôle strict des types et des contraintes du contrat
# ==============================================================================
def _est_manquant(valeur, est_json: bool) -> bool:
    """Détermine si une valeur doit être considérée comme manquante."""
    if valeur is None:
        return True
    if isinstance(valeur, str):
        return valeur.strip().lower() in VALEURS_MANQUANTES_TEXTE
    if not est_json and isinstance(valeur, float) and math.isnan(valeur):
        return True
    return False


def _convertir_et_verifier_valeur(
    valeur,
    regle_colonne: dict,
    est_json: bool,
) -> tuple[object | None, str | None, str | None]:
    """
    Valide et convertit explicitement une valeur selon la règle du contrat.
    Retourne `(valeur_typee, categorie_erreur, motif_erreur)`.
    """
    nom_col = regle_colonne["nom"]
    type_attendu = regle_colonne["type"]

    if _est_manquant(valeur, est_json):
        if not regle_colonne.get("nullable", False):
            return None, "valeurs_manquantes", f"Valeur manquante pour la colonne obligatoire '{nom_col}'."
        return None, None, None

    # --- Vérification stricte du type sans conversion silencieuse ---
    if type_attendu == "int":
        if est_json:
            if type(valeur) is not int:
                return None, "type_invalide", (
                    f"Type invalide pour '{nom_col}' : entier strict attendu, "
                    f"reçu {type(valeur).__name__} ({valeur!r})."
                )
            val_typee = valeur
        else:
            if isinstance(valeur, bool) or not isinstance(valeur, str):
                return None, "type_invalide", f"Type invalide pour '{nom_col}' : {valeur!r}."
            texte = valeur.strip()
            if not re.fullmatch(r"[+-]?[0-9]+", texte):
                return None, "type_invalide", (
                    f"Valeur entière invalide dans '{nom_col}' : {valeur!r}."
                )
            val_typee = int(texte)

    elif type_attendu == "float":
        if est_json:
            if isinstance(valeur, bool) or not isinstance(valeur, (int, float)):
                return None, "type_invalide", (
                    f"Type numérique invalide pour '{nom_col}' : reçu {type(valeur).__name__} ({valeur!r})."
                )
            val_typee = float(valeur)
        else:
            texte = str(valeur).strip()
            try:
                val_typee = float(texte)
            except ValueError:
                return None, "type_invalide", (
                    f"Valeur numérique invalide dans '{nom_col}' : {valeur!r}."
                )
        if not math.isfinite(val_typee):
            return None, "type_invalide", (
                f"Valeur numérique non finie dans '{nom_col}' : {valeur!r}."
            )

    elif type_attendu == "str":
        if not isinstance(valeur, str):
            return None, "type_invalide", (
                f"Chaîne attendue pour '{nom_col}', reçu {type(valeur).__name__}."
            )
        val_typee = valeur.strip()

    elif type_attendu == "datetime":
        if not isinstance(valeur, str):
            return None, "type_invalide", (
                f"Date texte attendue pour '{nom_col}', reçu {type(valeur).__name__}."
            )
        val_typee = valeur.strip()
        fmt_dt = regle_colonne.get("format_datetime", "%Y-%m-%d %H:%M:%S")
        try:
            datetime.strptime(val_typee, fmt_dt)
        except ValueError:
            return None, "contrainte_format", (
                f"Format de date invalide pour '{nom_col}' ({val_typee!r}), attendu '{fmt_dt}'."
            )
        if fmt_dt == "%Y-%m-%d %H:%M:%S" and len(val_typee) != 19:
            return None, "contrainte_format", (
                f"Format strict YYYY-MM-DD HH:MM:SS non respecté pour '{nom_col}' ({val_typee!r})."
            )
    else:
        raise ValueError(f"Type de contrat inconnu : {type_attendu}")

    # --- Vérification des contraintes métier du contrat ---
    if "min" in regle_colonne:
        borne_min = regle_colonne["min"]
        if regle_colonne.get("exclusif_min", False):
            if not (val_typee > borne_min):
                return None, "contrainte_domaine", (
                    f"Valeur hors contrainte pour '{nom_col}' ({val_typee} <= {borne_min})."
                )
        else:
            if not (val_typee >= borne_min):
                return None, "contrainte_domaine", (
                    f"Valeur hors contrainte pour '{nom_col}' ({val_typee} < {borne_min})."
                )

    if "valeurs_autorisees" in regle_colonne:
        autorisees = regle_colonne["valeurs_autorisees"]
        if val_typee not in autorisees:
            return None, "contrainte_domaine", (
                f"Valeur non autorisée pour '{nom_col}' : {val_typee!r} (attendu : {autorisees})."
            )

    if "regex" in regle_colonne:
        motif_regex = regle_colonne["regex"]
        if not re.fullmatch(motif_regex, str(val_typee)):
            return None, "contrainte_format", (
                f"Format invalide pour '{nom_col}' : {val_typee!r} ne correspond pas à '{motif_regex}'."
            )

    return val_typee, None, None


# ==============================================================================
# 6. Validation complète d'un fichier Bronze
# ==============================================================================
def valider_fichier(
    chemin_bronze: Path | str,
    format_source: str,
    nom_fichier: str | None = None,
    sha256_attendu: str | None = None,
    chemin_contrat: Path = CHEMIN_CONTRAT_DEFAUT,
    dossier_racine: Path = RACINE_PROJET,
) -> dict:
    """
    Valide un fichier brut Bronze par rapport au contrat de données.

    - Une erreur technique imprévue (ex: fichier Bronze absent, contrat manquant)
      lève une exception afin de faire échouer la tâche Airflow.
    - Toute violation du contrat (vide, syntaxe, Schema Drift, types, valeurs
      manquantes, doublon UDI) retourne un résultat structuré avec `valide=False`.
    """
    chemin_bronze = Path(chemin_bronze)
    if not chemin_bronze.is_file():
        raise FileNotFoundError(f"Archive Bronze introuvable pour validation : {chemin_bronze}")

    contrat = charger_contrat_donnees(chemin_contrat)
    regles_colonnes = contrat["colonnes"]
    colonnes_attendues = [c["nom"] for c in regles_colonnes]
    version_contrat = contrat["version"]

    nom_affiche = nom_fichier or chemin_bronze.name
    sha256_reel = calculer_sha256(chemin_bronze)
    if sha256_attendu is not None and sha256_reel != sha256_attendu:
        raise ValueError(
            f"Empreinte SHA-256 modifiée pour '{nom_affiche}' : "
            f"attendu {sha256_attendu}, calculé {sha256_reel}"
        )

    try:
        chemin_rel = chemin_bronze.resolve().relative_to(Path(dossier_racine).resolve()).as_posix()
    except ValueError:
        chemin_rel = chemin_bronze.resolve().as_posix()

    date_validation = datetime.now(timezone.utc).isoformat(timespec="seconds")
    est_json = format_source.upper() in ("JSON", "API")

    # 1) Lecture brute et détection des erreurs de vide / syntaxe / variations JSON
    colonnes_observees, lignes, err_lecture = _lire_fichier_brut(
        chemin_bronze, format_source=format_source, colonnes_attendues=colonnes_attendues
    )
    if err_lecture is not None:
        return {
            "nom_fichier": nom_affiche,
            "source": format_source.upper(),
            "chemin_bronze": chemin_rel,
            "sha256": sha256_reel,
            "version_contrat": version_contrat,
            "date_validation": date_validation,
            "valide": False,
            "nb_releves": 0,
            "categorie_principale": err_lecture["categorie"],
            "erreurs": err_lecture["erreurs"],
            "nb_erreurs_total": len(err_lecture["erreurs"]),
            "colonnes_attendues": colonnes_attendues,
            "colonnes_observees": colonnes_observees,
            "schema_drift": err_lecture.get("drift"),
            "udi_min": None,
            "udi_max": None,
        }

    # 2) Détection explicite du Schema Drift sur l'en-tête / les clés
    drift = detecter_schema_drift(
        nom_fichier=nom_affiche,
        colonnes_observees=colonnes_observees,
        colonnes_attendues=colonnes_attendues,
    )
    if drift["drift_detecte"]:
        return {
            "nom_fichier": nom_affiche,
            "source": format_source.upper(),
            "chemin_bronze": chemin_rel,
            "sha256": sha256_reel,
            "version_contrat": version_contrat,
            "date_validation": date_validation,
            "valide": False,
            "nb_releves": len(lignes),
            "categorie_principale": "schema_drift",
            "erreurs": [
                {"ligne": 1, "colonne": None, "motif": motif}
                for motif in drift["motifs"]
            ],
            "nb_erreurs_total": len(drift["motifs"]),
            "colonnes_attendues": colonnes_attendues,
            "colonnes_observees": colonnes_observees,
            "schema_drift": drift,
            "udi_min": None,
            "udi_max": None,
        }

    # 3) Validation ligne par ligne (types, manquants, contraintes et unicité UDI interne)
    erreurs_lignes = []
    categories_rencontrees = Counter()
    udis_vus: dict[int, int] = {}
    udi_min = None
    udi_max = None

    for idx_ligne, ligne in enumerate(lignes):
        num_ligne = idx_ligne + 1 if est_json else idx_ligne + 2
        for regle in regles_colonnes:
            nom_col = regle["nom"]
            val_brute = ligne.get(nom_col)
            val_typee, cat_err, motif_err = _convertir_et_verifier_valeur(
                val_brute, regle, est_json=est_json
            )
            if cat_err is not None:
                categories_rencontrees[cat_err] += 1
                if len(erreurs_lignes) < MAX_DETAILS_ERREURS:
                    erreurs_lignes.append({
                        "ligne": num_ligne,
                        "colonne": nom_col,
                        "motif": motif_err,
                    })
                continue

            if nom_col == "UDI" and val_typee is not None:
                if val_typee in udis_vus:
                    categories_rencontrees["doublon_udi_interne"] += 1
                    if len(erreurs_lignes) < MAX_DETAILS_ERREURS:
                        erreurs_lignes.append({
                            "ligne": num_ligne,
                            "colonne": "UDI",
                            "motif": (
                                f"Doublon UDI interne ({val_typee}) à la ligne {num_ligne} "
                                f"(déjà vu à la ligne {udis_vus[val_typee]})."
                            ),
                        })
                else:
                    udis_vus[val_typee] = num_ligne
                    udi_min = val_typee if udi_min is None else min(udi_min, val_typee)
                    udi_max = val_typee if udi_max is None else max(udi_max, val_typee)

    if categories_rencontrees:
        categorie_principale = categories_rencontrees.most_common(1)[0][0]
        return {
            "nom_fichier": nom_affiche,
            "source": format_source.upper(),
            "chemin_bronze": chemin_rel,
            "sha256": sha256_reel,
            "version_contrat": version_contrat,
            "date_validation": date_validation,
            "valide": False,
            "nb_releves": len(lignes),
            "categorie_principale": categorie_principale,
            "erreurs": erreurs_lignes,
            "nb_erreurs_total": sum(categories_rencontrees.values()),
            "colonnes_attendues": colonnes_attendues,
            "colonnes_observees": colonnes_observees,
            "schema_drift": None,
            "udi_min": udi_min,
            "udi_max": udi_max,
        }

    return {
        "nom_fichier": nom_affiche,
        "source": format_source.upper(),
        "chemin_bronze": chemin_rel,
        "sha256": sha256_reel,
        "version_contrat": version_contrat,
        "date_validation": date_validation,
        "valide": True,
        "nb_releves": len(lignes),
        "categorie_principale": "valide",
        "erreurs": [],
        "nb_erreurs_total": 0,
        "colonnes_attendues": colonnes_attendues,
        "colonnes_observees": colonnes_observees,
        "schema_drift": None,
        "udi_min": udi_min,
        "udi_max": udi_max,
    }


# ==============================================================================
# 7. Contrôle déterministe des doublons inter-fichiers
# ==============================================================================
def _extraire_udis_fichier(chemin_bronze: Path, format_source: str) -> list[int]:
    """Extrait uniquement les UDI d'un fichier déjà validé syntaxiquement."""
    fmt = format_source.upper()
    if fmt in ("CSV", "TXT"):
        separateur = "," if fmt == "CSV" else "|"
        with open(chemin_bronze, "r", encoding="utf-8", newline="") as fichier:
            lecteur = csv.DictReader(fichier, delimiter=separateur)
            return [int(ligne["UDI"].strip()) for ligne in lecteur]
    if fmt in ("JSON", "API"):
        with open(chemin_bronze, "r", encoding="utf-8") as fichier:
            objets = json.load(fichier)
        return [int(obj["UDI"]) for obj in objets]
    raise ValueError(f"Format non supporté : {format_source}")


def controler_doublons_inter_fichiers(
    resultats_validation: list[dict],
    dossier_racine: Path = RACINE_PROJET,
) -> dict:
    """
    Contrôle les doublons d'UDI entre les fichiers conformes selon une politique
    déterministe (tri par priorité source -> nom_fichier -> chemin_bronze),
    indépendante de l'ordre d'exécution des tâches parallèles.

    En cas de chevauchement d'UDI, le fichier prioritaire reste valide et le
    fichier en conflit est rejeté intégralement vers la quarantaine.
    """
    dossier_racine = Path(dossier_racine)
    valides_initiaux = [dict(r) for r in resultats_validation if r["valide"]]
    invalides_initiaux = [dict(r) for r in resultats_validation if not r["valide"]]

    # Tri déterministe garantissant un résultat identique quel que soit l'ordre parallèle
    valides_tries = sorted(
        valides_initiaux,
        key=lambda r: (
            PRIORITE_SOURCES.get(r["source"], 99),
            r["nom_fichier"],
            r["chemin_bronze"],
        ),
    )

    udis_globaux: dict[int, str] = {}
    fichiers_valides_finaux = []
    fichiers_rejetes_doublons = []
    nb_doublons_detectes = 0

    for item in valides_tries:
        chemin_abs = dossier_racine / item["chemin_bronze"]
        udis_fichier = _extraire_udis_fichier(chemin_abs, item["source"])

        collisions = [
            (udi, udis_globaux[udi]) for udi in udis_fichier if udi in udis_globaux
        ]

        if collisions:
            nb_doublons_detectes += len(collisions)
            exemples = [f"UDI {u} (déjà présent dans {src})" for u, src in collisions[:10]]
            item["valide"] = False
            item["categorie_principale"] = "doublon_udi_inter_fichiers"
            item["erreurs"] = [{
                "ligne": None,
                "colonne": "UDI",
                "motif": (
                    f"{len(collisions)} doublon(s) UDI détecté(s) avec un fichier "
                    f"prioritaire : {', '.join(exemples)}"
                ),
            }]
            item["nb_erreurs_total"] = len(collisions)
            fichiers_rejetes_doublons.append(item)
        else:
            for udi in udis_fichier:
                udis_globaux[udi] = item["nom_fichier"]
            fichiers_valides_finaux.append(item)

    tous_invalides = sorted(
        invalides_initiaux + fichiers_rejetes_doublons,
        key=lambda r: (r["nom_fichier"], r["chemin_bronze"]),
    )

    return {
        "valides": fichiers_valides_finaux,
        "invalides": tous_invalides,
        "nb_releves_acceptes": sum(r["nb_releves"] for r in fichiers_valides_finaux),
        "nb_udi_uniques": len(udis_globaux),
        "nb_doublons_inter_fichiers": nb_doublons_detectes,
    }
