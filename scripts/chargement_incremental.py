"""
Phase 4 - Bloc 6 : UPSERT définitif, Watermark (date_mesure, udi), gestion
persistante de l'état et chargement incrémental dans SQLite.

================================================================================
1. Politique déterministe de gestion des corrections et versions de fichiers
================================================================================
Pour chaque relevé identifié par sa clé primaire `udi`, une empreinte SHA-256
canonique (`empreinte_contenu`) des 16 colonnes métier permet de distinguer
strictement 3 cas :
  1) UDI inexistant : insertion dans `bronze_lectures` et `silver_lectures`
     (`date_chargement = horodatage`, `date_mise_a_jour = NULL`).
  2) UDI existant avec `empreinte_contenu` identique : aucune écriture, les dates
     historiques et les indicateurs déjà calculés sont conservés à l'identique.
  3) UDI existant avec `empreinte_contenu` différente : une différence de
     contenu seule ne suffit JAMAIS à autoriser un écrasement. Une mise à jour
     via `INSERT INTO ... ON CONFLICT(udi) DO UPDATE SET ...` n'est autorisée
     que si la version entrante fait autorité :
       - aucune archive déjà supplantée dans `registre_fichiers_charges` (ordre
         strictement antérieur à la version stockée) n'est réappliquée ;
       - la date d'archivage Bronze entrante n'est pas antérieure à celle de
         l'archive stockée ;
       - l'entrée provient d'une nouvelle version du même fichier logique
         (nom de base identique avec un nouveau SHA-256) ou porte une marque
         explicite de correction autorisée (`autoriser_corrections=True` ou
         `est_correction_autorisee=True`).
     Dans tout autre cas (ancienne archive Bronze ou fichiers contradictoires
     sans règle d'autorité), `ConflitVersionError` est levée explicitement et la
     transaction SQLite est entièrement annulée (aucun écrasement silencieux).

================================================================================
2. Distinction claire entre mécanismes (sans CDC ni Streaming/Checkpoints)
================================================================================
- Chargement incrémental par date : s'appuie sur le Watermark composite
  `(date_mesure, udi)` persistant dans `etat_pipeline`, sans reculer.
- Détection de fichiers / versions par SHA-256 : compare le manifeste courant
  à `registre_fichiers_charges` pour ignorer sans coût les fichiers déjà chargés.
- Gestion des arrivées tardives : un nouveau relevé conforme ayant une
  `date_mesure < watermark_date_mesure` est détecté via le registre SHA-256 et
  inséré par UPSERT sans faire reculer le Watermark.
- Idempotence : une relance avec les mêmes fichiers produit 0 insertion,
  0 mise à jour, 0 doublon et préserve `date_chargement` et Watermark.
- Périmètre : chargement batch incrémental SQLite (aucun CDC ni streaming).
"""

import hashlib
import json
import os
import re
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_table_silver_machines,
        creer_tables,
        creer_tables_etat_incremental,
        creer_vue_silver_enrichie,
        fermer_connexion,
        migrer_schema_bloc6,
        migrer_schema_silver_anomalies,
        ouvrir_connexion,
        verifier_contenu_tables,
    )
    from scripts.detection_anomalies import (
        CHEMIN_BILAN_ANOMALIES_DEFAUT,
        CHEMIN_REGLES_DEFAUT,
        CHEMIN_SILVER_ENRICHI_CSV_DEFAUT,
        charger_regles_metier,
        enrichir_et_verifier_vue_sql,
        evaluer_risques_releve,
        exporter_silver_enrichi_et_bilan,
    )
    from scripts.ingestion_batch import calculer_sha256
    from scripts.transformation_silver import (
        CHEMIN_BILAN_SILVER_DEFAUT,
        CHEMIN_MANIFESTE_DEFAUT,
        CHEMIN_SILVER_CSV_DEFAUT,
        COLONNES_BRONZE_SQL,
        COLONNES_SILVER_SQL,
        COLONNES_TECHNIQUES,
        charger_et_verifier_manifeste,
        exporter_releves_silver_csv,
        transformer_ligne_bronze_et_silver,
    )
    from scripts.validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )
except ModuleNotFoundError:
    from base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_table_silver_machines,
        creer_tables,
        creer_tables_etat_incremental,
        creer_vue_silver_enrichie,
        fermer_connexion,
        migrer_schema_bloc6,
        migrer_schema_silver_anomalies,
        ouvrir_connexion,
        verifier_contenu_tables,
    )
    from detection_anomalies import (
        CHEMIN_BILAN_ANOMALIES_DEFAUT,
        CHEMIN_REGLES_DEFAUT,
        CHEMIN_SILVER_ENRICHI_CSV_DEFAUT,
        charger_regles_metier,
        enrichir_et_verifier_vue_sql,
        evaluer_risques_releve,
        exporter_silver_enrichi_et_bilan,
    )
    from ingestion_batch import calculer_sha256
    from transformation_silver import (
        CHEMIN_BILAN_SILVER_DEFAUT,
        CHEMIN_MANIFESTE_DEFAUT,
        CHEMIN_SILVER_CSV_DEFAUT,
        COLONNES_BRONZE_SQL,
        COLONNES_SILVER_SQL,
        COLONNES_TECHNIQUES,
        charger_et_verifier_manifeste,
        exporter_releves_silver_csv,
        transformer_ligne_bronze_et_silver,
    )
    from validation_donnees import (
        CHEMIN_CONTRAT_DEFAUT,
        _lire_fichier_brut,
        charger_contrat_donnees,
    )


# ==============================================================================
# 1. Configuration et constantes
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent
FLUX_SILVER_LECTURES = "silver_lectures"
WATERMARK_VIDE = ("0000-00-00 00:00:00", 0)
CHEMIN_BILAN_INCREMENTAL_DEFAUT = (
    RACINE_PROJET / "data" / "output" / "bilan_incremental.json"
)
_MOTIF_SUFFIXE_VERSION = re.compile(r"_v_[0-9a-f]{8,}$", re.IGNORECASE)


class ConflitVersionError(ValueError):
    """Erreur explicite levée lors d'un conflit de version ou d'une ancienne archive."""


# ==============================================================================
# 2. Empreintes canoniques, provenance Bronze et Watermark (date_mesure, udi)
# ==============================================================================
def calculer_empreinte_contenu_releve(valeurs_metier: tuple | list) -> str:
    """
    Calcule une empreinte SHA-256 canonique à partir des 16 colonnes métier
    normalisées d'un relevé (indépendante de la syntaxe CSV/JSON d'origine).
    """
    if len(valeurs_metier) != 16:
        raise ValueError(
            f"16 valeurs métier attendues pour l'empreinte, reçu {len(valeurs_metier)}"
        )
    canonique = [
        int(valeurs_metier[0]),          # udi
        str(valeurs_metier[1]),          # product_id
        str(valeurs_metier[2]),          # type_produit
        float(valeurs_metier[3]),        # temperature_air_k
        float(valeurs_metier[4]),        # temperature_process_k
        int(valeurs_metier[5]),          # vitesse_rotation_rpm
        float(valeurs_metier[6]),        # couple_nm
        int(valeurs_metier[7]),          # usure_outil_min
        int(valeurs_metier[8]),          # panne_machine
        int(valeurs_metier[9]),          # twf
        int(valeurs_metier[10]),         # hdf
        int(valeurs_metier[11]),         # pwf
        int(valeurs_metier[12]),         # osf
        int(valeurs_metier[13]),         # rnf
        str(valeurs_metier[14]),         # machine_id
        str(valeurs_metier[15]),         # date_mesure (YYYY-MM-DD HH:MM:SS)
    ]
    charge = json.dumps(canonique, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(charge.encode("utf-8")).hexdigest()


def _nom_logique_base(nom_fichier: str) -> str:
    """Extrait le nom logique de base en retirant un éventuel suffixe `_v_<sha>`."""
    p = Path(nom_fichier)
    stem_base = _MOTIF_SUFFIXE_VERSION.sub("", p.stem)
    return f"{stem_base}{p.suffix.lower()}"


def _date_archivage_bronze(chemin_archive_bronze: Path) -> str | None:
    """Lit `date_archivage` dans le fichier `_metadata.json` associé si présent."""
    if not chemin_archive_bronze:
        return None
    chemin_meta = chemin_archive_bronze.parent / f"{chemin_archive_bronze.stem}_metadata.json"
    if not chemin_meta.is_file():
        return None
    try:
        meta = json.loads(chemin_meta.read_text(encoding="utf-8"))
        return meta.get("date_archivage")
    except (OSError, json.JSONDecodeError):
        return None


def calculer_watermark_reel(connexion: sqlite3.Connection) -> tuple[str, int]:
    """
    Calcule le Watermark réel `(date_mesure, udi)` directement depuis
    `silver_lectures` sans aucune valeur codée en dur.
    """
    ligne = connexion.execute(
        "SELECT date_mesure, udi "
        "FROM silver_lectures "
        "ORDER BY date_mesure DESC, udi DESC "
        "LIMIT 1"
    ).fetchone()
    if ligne is None:
        return WATERMARK_VIDE
    return str(ligne["date_mesure"]), int(ligne["udi"])


def _max_watermark(wm_a: tuple[str, int], wm_b: tuple[str, int]) -> tuple[str, int]:
    """Retourne le Watermark composite maximal `(date_mesure, udi)`."""
    return wm_a if wm_a >= wm_b else wm_b


def _backfill_empreintes_existantes(connexion: sqlite3.Connection) -> int:
    """
    Complète `empreinte_contenu` sur les lignes historiques déjà présentes dans
    `bronze_lectures` et `silver_lectures` sans modifier `date_chargement` ni
    `date_mise_a_jour`.
    """
    cols_bronze = ", ".join(COLONNES_BRONZE_SQL)
    rows_b = connexion.execute(
        f"SELECT {cols_bronze} FROM bronze_lectures WHERE empreinte_contenu IS NULL"
    ).fetchall()
    if rows_b:
        maj_b = [
            (calculer_empreinte_contenu_releve(tuple(r)), r["udi"]) for r in rows_b
        ]
        connexion.executemany(
            "UPDATE bronze_lectures SET empreinte_contenu = ? WHERE udi = ?", maj_b
        )

    cols_silver = ", ".join(COLONNES_SILVER_SQL)
    rows_s = connexion.execute(
        f"SELECT {cols_silver} FROM silver_lectures WHERE empreinte_contenu IS NULL"
    ).fetchall()
    if rows_s:
        maj_s = [
            (calculer_empreinte_contenu_releve(tuple(r)), r["udi"]) for r in rows_s
        ]
        connexion.executemany(
            "UPDATE silver_lectures SET empreinte_contenu = ? WHERE udi = ?", maj_s
        )
    return len(rows_s)


# ==============================================================================
# 3. Initialisation et lecture persistante de `etat_pipeline`
# ==============================================================================
def lire_ou_initialiser_etat_pipeline(
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_manifeste: Path | str | None = CHEMIN_MANIFESTE_DEFAUT,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
    run_id: str | None = None,
) -> dict:
    """
    Initialise le schéma Bloc 6 (de façon non destructive) et, si `etat_pipeline`
    est encore vide pour `silver_lectures`, calcule et vérifie l'état initial
    à partir des données déjà présentes et validées dans SQLite.
    """
    chemin_bd = Path(chemin_bd)
    dossier_racine = Path(dossier_racine)
    regles = charger_regles_metier(chemin_regles)
    contrat = charger_contrat_donnees(Path(chemin_contrat))

    connexion = ouvrir_connexion(chemin_bd)
    etat_initialise = False
    try:
        creer_tables(connexion)
        creer_table_silver_machines(connexion)
        migrer_schema_silver_anomalies(connexion)
        migrer_schema_bloc6(connexion)
        creer_tables_etat_incremental(connexion)

        with connexion:
            _backfill_empreintes_existantes(connexion)
            etat = connexion.execute(
                "SELECT * FROM etat_pipeline WHERE flux_id = ?",
                (FLUX_SILVER_LECTURES,),
            ).fetchone()

            if etat is None:
                etat_initialise = True
                nb_bronze = connexion.execute(
                    "SELECT COUNT(*) FROM bronze_lectures"
                ).fetchone()[0]
                nb_silver = connexion.execute(
                    "SELECT COUNT(*) FROM silver_lectures"
                ).fetchone()[0]
                nb_udi_uniques = connexion.execute(
                    "SELECT COUNT(DISTINCT udi) FROM silver_lectures"
                ).fetchone()[0]
                if nb_bronze != nb_silver or nb_udi_uniques != nb_silver:
                    raise ValueError(
                        f"Incohérence initiale SQLite : bronze={nb_bronze}, "
                        f"silver={nb_silver}, udi_uniques={nb_udi_uniques}"
                    )

                wm_date, wm_udi = calculer_watermark_reel(connexion)
                horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")

                # Recensement et contrôle des fichiers déjà chargés sans réinsérer les lignes
                manifeste_par_sha = {}
                if chemin_manifeste is not None and Path(chemin_manifeste).is_file():
                    manifeste = charger_et_verifier_manifeste(
                        chemin_manifeste=chemin_manifeste,
                        chemin_contrat=chemin_contrat,
                        dossier_racine=dossier_racine,
                    )
                    manifeste_par_sha = {
                        e["sha256"]: e for e in manifeste.get("fichiers", [])
                    }

                groupes = connexion.execute(
                    """
                    SELECT
                        source_donnee,
                        fichier_source,
                        sha256_source,
                        version_contrat,
                        MIN(date_chargement) AS date_chargement,
                        COUNT(*) AS nb_lignes
                    FROM silver_lectures
                    GROUP BY source_donnee, fichier_source, sha256_source, version_contrat
                    ORDER BY MIN(date_chargement), fichier_source
                    """
                ).fetchall()

                for grp in groupes:
                    sha = grp["sha256_source"]
                    entree_m = manifeste_par_sha.get(sha)
                    if entree_m is not None:
                        if entree_m["nom_fichier"] != grp["fichier_source"]:
                            raise ValueError(
                                f"Nom de fichier incohérent pour SHA-256 {sha[:12]} : "
                                f"{entree_m['nom_fichier']} != {grp['fichier_source']}"
                            )
                        if int(entree_m["nb_releves"]) != int(grp["nb_lignes"]):
                            raise ValueError(
                                f"Nombre de relevés incohérent pour {grp['fichier_source']} : "
                                f"{entree_m['nb_releves']} != {grp['nb_lignes']}"
                            )
                        chemin_brz_rel = entree_m["chemin_bronze"]
                    else:
                        chemin_brz_rel = f"historique/{grp['fichier_source']}"

                    connexion.execute(
                        """
                        INSERT INTO registre_fichiers_charges (
                            flux_id, nom_fichier, chemin_bronze, source_donnee, sha256_fichier,
                            version_contrat, nb_releves, statut_chargement, date_chargement, dernier_run_id
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(flux_id, chemin_bronze, sha256_fichier) DO NOTHING;
                        """,
                        (
                            FLUX_SILVER_LECTURES,
                            grp["fichier_source"],
                            chemin_brz_rel,
                            grp["source_donnee"],
                            sha,
                            grp["version_contrat"],
                            int(grp["nb_lignes"]),
                            "SUCCES",
                            grp["date_chargement"],
                            run_id or "init_existant",
                        ),
                    )

                nb_fichiers_reg = connexion.execute(
                    "SELECT COUNT(*) FROM registre_fichiers_charges "
                    "WHERE flux_id = ? AND statut_chargement = 'SUCCES'",
                    (FLUX_SILVER_LECTURES,),
                ).fetchone()[0]

                statut_init = (
                    "INITIALISE_DEPUIS_EXISTANT" if nb_silver > 0 else "INITIALISE_VIDE"
                )
                connexion.execute(
                    """
                    INSERT INTO etat_pipeline (
                        flux_id, watermark_date_mesure, watermark_udi, dernier_run_id,
                        derniere_date_maj_etat, nb_total_releves, nb_fichiers_valides_cumul,
                        statut_dernier_traitement, version_contrat, version_regles_metier
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        FLUX_SILVER_LECTURES,
                        wm_date,
                        wm_udi,
                        run_id or "init_existant",
                        horodatage,
                        int(nb_silver),
                        int(nb_fichiers_reg),
                        statut_init,
                        contrat["version"],
                        regles["version"],
                    ),
                )

            etat_final = dict(
                connexion.execute(
                    "SELECT * FROM etat_pipeline WHERE flux_id = ?",
                    (FLUX_SILVER_LECTURES,),
                ).fetchone()
            )
    finally:
        fermer_connexion(connexion)

    return {
        "etat_initialise_sur_cet_appel": etat_initialise,
        "flux_id": etat_final["flux_id"],
        "watermark_date_mesure": etat_final["watermark_date_mesure"],
        "watermark_udi": int(etat_final["watermark_udi"]),
        "nb_total_releves": int(etat_final["nb_total_releves"]),
        "nb_fichiers_valides_cumul": int(etat_final["nb_fichiers_valides_cumul"]),
        "statut_dernier_traitement": etat_final["statut_dernier_traitement"],
    }


# ==============================================================================
# 4. Identification incrémentale des fichiers nouveaux ou modifiés
# ==============================================================================
def identifier_fichiers_a_charger(
    chemin_manifeste: Path | str = CHEMIN_MANIFESTE_DEFAUT,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Compare exclusivement les fichiers du manifeste courant au registre persistant
    `registre_fichiers_charges` et classe chaque fichier :
      - deja_charge : SHA-256 déjà chargé avec succès -> ignoré ;
      - modifie     : même fichier logique avec un nouveau SHA-256 ;
      - nouveau     : nouveau fichier conforme jamais encore chargé.
    """
    dossier_racine = Path(dossier_racine)
    manifeste = charger_et_verifier_manifeste(
        chemin_manifeste=chemin_manifeste,
        chemin_contrat=chemin_contrat,
        dossier_racine=dossier_racine,
    )

    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_tables_etat_incremental(connexion)
        lignes_reg = connexion.execute(
            "SELECT id_registre, nom_fichier, chemin_bronze, sha256_fichier "
            "FROM registre_fichiers_charges "
            "WHERE flux_id = ? AND statut_chargement = 'SUCCES' "
            "ORDER BY id_registre ASC",
            (FLUX_SILVER_LECTURES,),
        ).fetchall()
    finally:
        fermer_connexion(connexion)

    shas_connus = {r["sha256_fichier"]: dict(r) for r in lignes_reg}
    dernier_sha_par_base: dict[str, str] = {}
    bases_connues = set()
    for r in lignes_reg:
        base = _nom_logique_base(r["nom_fichier"])
        bases_connues.add(base)
        dernier_sha_par_base[base] = r["sha256_fichier"]

    fichiers_a_charger = []
    fichiers_deja_charges = []
    nb_nouveaux = 0
    nb_modifies = 0

    for entree in manifeste["fichiers"]:
        sha = entree["sha256"]
        base = _nom_logique_base(entree["nom_fichier"])

        if sha in shas_connus:
            info_reg = shas_connus[sha]
            # Si cette empreinte existe déjà mais a été supplantée par une version plus récente
            if dernier_sha_par_base.get(base) != sha:
                raise ConflitVersionError(
                    f"Ancienne version Bronze refusée pour '{entree['nom_fichier']}' "
                    f"(sha256 {sha[:12]} supplanté par {dernier_sha_par_base[base][:12]})."
                )
            fichiers_deja_charges.append({
                "nom_fichier": entree["nom_fichier"],
                "chemin_bronze": entree["chemin_bronze"],
                "sha256": sha,
                "statut_fichier": "deja_charge",
                "id_registre": info_reg["id_registre"],
            })
            continue

        if base in bases_connues:
            statut_fichier = "modifie"
            nb_modifies += 1
        else:
            statut_fichier = "nouveau"
            nb_nouveaux += 1

        entree_enrichie = dict(entree)
        entree_enrichie["statut_fichier"] = statut_fichier
        fichiers_a_charger.append(entree_enrichie)

    try:
        rel_manifeste = Path(chemin_manifeste).resolve().relative_to(
            dossier_racine.resolve()
        ).as_posix()
    except ValueError:
        rel_manifeste = str(chemin_manifeste)

    return {
        "chemin_manifeste": rel_manifeste,
        "version_contrat": manifeste["version_contrat"],
        "nb_fichiers_examines": len(manifeste["fichiers"]),
        "nb_fichiers_nouveaux": nb_nouveaux,
        "nb_fichiers_modifies": nb_modifies,
        "nb_fichiers_deja_charges": len(fichiers_deja_charges),
        "fichiers_a_charger": fichiers_a_charger,
        "fichiers_deja_charges": fichiers_deja_charges,
    }


# ==============================================================================
# 5. UPSERT transactionnel SQLite, résolution de conflits et Watermark
# ==============================================================================
def _verifier_autorite_correction(
    udi: int,
    entree_fichier: dict,
    existant: dict,
    shas_enregistres: dict[str, int],
    chemins_bronze_par_sha: dict[str, Path],
    dossier_racine: Path,
    autoriser_corrections: bool,
) -> None:
    """
    Applique la politique déterministe d'autorité lorsqu'un UDI déjà présent
    reçoit un contenu différent : rejette toute ancienne archive ou conflit
    ambigu via `ConflitVersionError`.
    """
    sha_in = entree_fichier["sha256"]
    sha_db = existant["sha256_source"]
    nom_in = entree_fichier["nom_fichier"]
    nom_db = existant["fichier_source"]

    if sha_in == sha_db:
        raise ConflitVersionError(
            f"Conflit interne pour UDI={udi} : contenu différent avec le même SHA-256 ({sha_in[:12]})."
        )

    # 1) Une archive déjà enregistrée avant la version courante ne peut jamais l'écraser
    id_in = shas_enregistres.get(sha_in)
    id_db = shas_enregistres.get(sha_db)
    if id_in is not None and id_db is not None and id_in < id_db:
        raise ConflitVersionError(
            f"Ancienne version refusée pour UDI={udi} : '{nom_in}' ({sha_in[:12]}) "
            f"est antérieure à '{nom_db}' ({sha_db[:12]})."
        )

    # 2) Contrôle chronologique sur date_archivage des métadonnées Bronze si disponible
    chemin_in = dossier_racine / entree_fichier["chemin_bronze"]
    date_arch_in = _date_archivage_bronze(chemin_in)
    chemin_db = chemins_bronze_par_sha.get(sha_db)
    date_arch_db = _date_archivage_bronze(chemin_db) if chemin_db else None
    if date_arch_in and date_arch_db and date_arch_in < date_arch_db:
        raise ConflitVersionError(
            f"Ancienne archive Bronze refusée pour UDI={udi} : archivée le {date_arch_in} "
            f"< version actuelle du {date_arch_db}."
        )

    # 3) Règle positive d'autorité
    meme_source_logique = _nom_logique_base(nom_in) == _nom_logique_base(nom_db)
    marque_explicite = bool(
        autoriser_corrections
        or entree_fichier.get("est_correction_autorisee", False)
    )
    if not (meme_source_logique or marque_explicite):
        raise ConflitVersionError(
            f"Conflit non résolu pour UDI={udi} entre la source entrante '{nom_in}' "
            f"et la source stockée '{nom_db}' : aucune règle d'autorité ne permet "
            f"de déterminer la version faisant autorité."
        )


def _indexer_chemins_bronze_par_sha(dossier_bronze: Path) -> dict[str, Path]:
    """Construit un index léger {sha256: chemin_archive} sur data/bronze/batch|api."""
    index: dict[str, Path] = {}
    for sous_dossier in ("batch", "api"):
        racine_sd = dossier_bronze / sous_dossier
        if not racine_sd.is_dir():
            continue
        for chemin_meta in racine_sd.rglob("*_metadata.json"):
            try:
                meta = json.loads(chemin_meta.read_text(encoding="utf-8"))
                sha = meta.get("empreinte_sha256")
                if sha:
                    # Reconstruit le chemin exact de l'archive dans le même dossier
                    nom_archive = chemin_meta.name.removesuffix("_metadata.json")
                    for cand in chemin_meta.parent.iterdir():
                        if cand.is_file() and cand != chemin_meta and cand.stem == nom_archive:
                            index[sha] = cand
                            break
            except (OSError, json.JSONDecodeError):
                continue
    return index


def _construire_upsert_sql(
    nom_table: str,
    colonnes_sql: tuple[str, ...],
) -> str:
    """Génère la requête paramétrée INSERT INTO ... ON CONFLICT(udi) DO UPDATE SET ..."""
    cols_maj = [
        c for c in colonnes_sql
        if c not in ("udi", "date_chargement")
    ]
    placeholders = ", ".join(["?"] * len(colonnes_sql))
    clauses_update = ", ".join(f"{c} = excluded.{c}" for c in cols_maj)
    return (
        f"INSERT INTO {nom_table} ({', '.join(colonnes_sql)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(udi) DO UPDATE SET {clauses_update} "
        f"WHERE excluded.empreinte_contenu IS NOT {nom_table}.empreinte_contenu;"
    )


def charger_lot_incremental_sqlite(
    plan_chargement: dict,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_contrat: Path | str = CHEMIN_CONTRAT_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
    autoriser_corrections: bool = False,
    run_id: str | None = None,
    simuler_erreur_apres_ecriture: bool = False,
) -> dict:
    """
    Exécute dans UNE SEULE transaction SQLite :
      1) le contrôle d'autorité et l'UPSERT `ON CONFLICT(udi) DO UPDATE SET`
         sur `bronze_lectures` et `silver_lectures` ;
      2) le calcul / recalcul des variables métier et risques industriels
         uniquement pour les relevés insérés, modifiés ou à remettre en cohérence ;
      3) l'enregistrement des fichiers chargés dans `registre_fichiers_charges` ;
      4) la mise à jour monotone du Watermark `(date_mesure, udi)` dans `etat_pipeline`.

    En cas d'erreur technique ou de `ConflitVersionError`, toute la transaction est annulée.
    """
    dossier_racine = Path(dossier_racine)
    chemin_bd = Path(chemin_bd)
    contrat = charger_contrat_donnees(Path(chemin_contrat))
    regles_colonnes = contrat["colonnes"]
    colonnes_attendues = [c["nom"] for c in regles_colonnes]
    regles = charger_regles_metier(chemin_regles)
    version_regles_courante = regles["version"]

    etat_avant = lire_ou_initialiser_etat_pipeline(
        chemin_bd=chemin_bd,
        chemin_manifeste=dossier_racine / plan_chargement["chemin_manifeste"]
        if plan_chargement.get("chemin_manifeste")
        else None,
        chemin_contrat=chemin_contrat,
        chemin_regles=chemin_regles,
        dossier_racine=dossier_racine,
        run_id=run_id,
    )
    wm_avant = (etat_avant["watermark_date_mesure"], int(etat_avant["watermark_udi"]))

    horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")
    chemins_bronze_par_sha = _indexer_chemins_bronze_par_sha(dossier_racine / "data" / "bronze")

    connexion = ouvrir_connexion(chemin_bd)
    try:
        colonnes_risques = (
            "ecart_temperature_k",
            "puissance_w",
            "charge_usure",
            "risque_thermique",
            "risque_puissance",
            "risque_surcharge",
            "risque_usure",
            "nombre_risques",
            "risque_global",
            "statut_sante",
            "motifs_risque",
            "version_regles",
        )
        cols_bronze_complet = COLONNES_BRONZE_SQL + COLONNES_TECHNIQUES + (
            "date_mise_a_jour",
            "empreinte_contenu",
        )
        cols_silver_complet = (
            COLONNES_SILVER_SQL
            + COLONNES_TECHNIQUES
            + ("date_mise_a_jour", "empreinte_contenu")
            + colonnes_risques
        )

        nb_releves_lus = 0
        nb_inseres = 0
        nb_mis_a_jour = 0
        nb_identiques_ignores = 0
        nb_conflits = 0
        nb_arrivees_tardives = 0
        nb_recalculs_coherence = 0

        with connexion:
            _backfill_empreintes_existantes(connexion)

            shas_enregistres = {
                r["sha256_fichier"]: int(r["id_registre"])
                for r in connexion.execute(
                    "SELECT sha256_fichier, MAX(id_registre) AS id_registre "
                    "FROM registre_fichiers_charges "
                    "WHERE flux_id = ? AND statut_chargement = 'SUCCES' "
                    "GROUP BY sha256_fichier",
                    (FLUX_SILVER_LECTURES,),
                ).fetchall()
            }

            silver_existants = {
                int(r["udi"]): dict(r)
                for r in connexion.execute(
                    "SELECT udi, fichier_source, sha256_source, date_chargement, "
                    "empreinte_contenu, risque_global, version_regles "
                    "FROM silver_lectures"
                ).fetchall()
            }

            lots_bronze_upsert = []
            lots_silver_upsert = []
            fichiers_traites_succes = []
            udis_lot_courant: dict[int, tuple[str, dict]] = {}

            for entree in plan_chargement["fichiers_a_charger"]:
                chemin_abs = dossier_racine / entree["chemin_bronze"]
                source_donnee = entree["source"]
                est_json = source_donnee.upper() in ("JSON", "API")

                colonnes_obs, lignes_brutes, err_lecture = _lire_fichier_brut(
                    chemin_abs,
                    format_source=source_donnee,
                    colonnes_attendues=colonnes_attendues,
                )
                if err_lecture is not None or colonnes_obs != colonnes_attendues:
                    raise ValueError(
                        f"Fichier invalide inattendu '{entree['nom_fichier']}' : {err_lecture or colonnes_obs}"
                    )

                meta_prov = {
                    "source_donnee": source_donnee,
                    "fichier_source": entree["nom_fichier"],
                    "sha256_source": entree["sha256"],
                    "date_chargement": horodatage,
                    "version_contrat": plan_chargement["version_contrat"],
                }

                for ligne_brute in lignes_brutes:
                    nb_releves_lus += 1
                    row_bronze, row_silver = transformer_ligne_bronze_et_silver(
                        ligne_brute=ligne_brute,
                        regles_colonnes=regles_colonnes,
                        est_json=est_json,
                        meta_provenance=meta_prov,
                    )
                    udi = int(row_silver[0])
                    date_mesure = str(row_silver[15])
                    emp_nouvelle = calculer_empreinte_contenu_releve(row_silver[:16])

                    # Contrôle intra-lot : deux fichiers du même lot ne peuvent pas modifier différemment un même UDI
                    if udi in udis_lot_courant:
                        emp_precedente, entree_prec = udis_lot_courant[udi]
                        if emp_precedente == emp_nouvelle:
                            nb_identiques_ignores += 1
                            continue
                        nb_conflits += 1
                        raise ConflitVersionError(
                            f"Conflit intra-lot pour UDI={udi} entre '{entree_prec['nom_fichier']}' "
                            f"et '{entree['nom_fichier']}'."
                        )
                    udis_lot_courant[udi] = (emp_nouvelle, entree)

                    existant = silver_existants.get(udi)
                    if existant is None:
                        # Situation 1 : UDI inexistant -> INSERT
                        if wm_avant[1] > 0 and (date_mesure, udi) < wm_avant:
                            nb_arrivees_tardives += 1

                        dict_releve = dict(zip(COLONNES_SILVER_SQL, row_silver[:16]))
                        risques = evaluer_risques_releve(dict_releve, regles)

                        lots_bronze_upsert.append(
                            row_bronze + (None, emp_nouvelle)
                        )
                        lots_silver_upsert.append(
                            row_silver
                            + (None, emp_nouvelle)
                            + tuple(risques[c] for c in colonnes_risques)
                        )
                        nb_inseres += 1
                    elif existant["empreinte_contenu"] == emp_nouvelle:
                        # Situation 2 : UDI existant avec contenu identique -> ignoré
                        nb_identiques_ignores += 1
                    else:
                        # Situation 3 : UDI existant avec contenu différent -> vérifier autorité
                        try:
                            _verifier_autorite_correction(
                                udi=udi,
                                entree_fichier=entree,
                                existant=existant,
                                shas_enregistres=shas_enregistres,
                                chemins_bronze_par_sha=chemins_bronze_par_sha,
                                dossier_racine=dossier_racine,
                                autoriser_corrections=autoriser_corrections,
                            )
                        except ConflitVersionError:
                            nb_conflits += 1
                            raise

                        dict_releve = dict(zip(COLONNES_SILVER_SQL, row_silver[:16]))
                        risques = evaluer_risques_releve(dict_releve, regles)

                        # Note : date_chargement présente dans tuple uniquement pour la clause VALUES,
                        # jamais écrasée dans DO UPDATE SET (voir _construire_upsert_sql).
                        lots_bronze_upsert.append(
                            row_bronze + (horodatage, emp_nouvelle)
                        )
                        lots_silver_upsert.append(
                            row_silver
                            + (horodatage, emp_nouvelle)
                            + tuple(risques[c] for c in colonnes_risques)
                        )
                        nb_mis_a_jour += 1

                fichiers_traites_succes.append(entree)

            if lots_bronze_upsert:
                sql_upsert_bronze = _construire_upsert_sql(
                    "bronze_lectures", cols_bronze_complet
                )
                connexion.executemany(sql_upsert_bronze, lots_bronze_upsert)

            if lots_silver_upsert:
                sql_upsert_silver = _construire_upsert_sql(
                    "silver_lectures", cols_silver_complet
                )
                connexion.executemany(sql_upsert_silver, lots_silver_upsert)

            # Remise en cohérence ciblée si lignes sans risques ou version de règles obsolète
            lignes_obsoletes = connexion.execute(
                "SELECT udi, type_produit, temperature_air_k, temperature_process_k, "
                "vitesse_rotation_rpm, couple_nm, usure_outil_min "
                "FROM silver_lectures "
                "WHERE risque_global IS NULL OR version_regles IS NOT ?",
                (version_regles_courante,),
            ).fetchall()
            if lignes_obsoletes:
                maj_risques = []
                for row in lignes_obsoletes:
                    r_calc = evaluer_risques_releve(dict(row), regles)
                    maj_risques.append(
                        tuple(r_calc[c] for c in colonnes_risques) + (row["udi"],)
                    )
                set_clause = ", ".join(f"{c} = ?" for c in colonnes_risques)
                connexion.executemany(
                    f"UPDATE silver_lectures SET {set_clause} WHERE udi = ?",
                    maj_risques,
                )
                nb_recalculs_coherence = len(maj_risques)

            if simuler_erreur_apres_ecriture:
                raise RuntimeError(
                    "Erreur technique simulée avant validation transactionnelle du Watermark."
                )

            # Enregistrement des fichiers chargés dans la même transaction
            for entree in fichiers_traites_succes:
                connexion.execute(
                    """
                    INSERT INTO registre_fichiers_charges (
                        flux_id, nom_fichier, chemin_bronze, source_donnee, sha256_fichier,
                        version_contrat, nb_releves, statut_chargement, date_chargement, dernier_run_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(flux_id, chemin_bronze, sha256_fichier) DO NOTHING;
                    """,
                    (
                        FLUX_SILVER_LECTURES,
                        entree["nom_fichier"],
                        entree["chemin_bronze"],
                        entree["source"],
                        entree["sha256"],
                        entree["version_contrat"],
                        int(entree["nb_releves"]),
                        "SUCCES",
                        horodatage,
                        run_id or "manuel",
                    ),
                )

            # Calcul et mise à jour monotone du Watermark uniquement après succès complet
            wm_db = calculer_watermark_reel(connexion)
            wm_apres = _max_watermark(wm_avant, wm_db)

            nb_total_silver = int(
                connexion.execute("SELECT COUNT(*) FROM silver_lectures").fetchone()[0]
            )
            nb_total_bronze = int(
                connexion.execute("SELECT COUNT(*) FROM bronze_lectures").fetchone()[0]
            )
            if nb_total_bronze != nb_total_silver:
                raise ValueError(
                    f"Incohérence transactionnelle : bronze={nb_total_bronze} != silver={nb_total_silver}"
                )

            nb_fichiers_cumul = int(
                connexion.execute(
                    "SELECT COUNT(*) FROM registre_fichiers_charges "
                    "WHERE flux_id = ? AND statut_chargement = 'SUCCES'",
                    (FLUX_SILVER_LECTURES,),
                ).fetchone()[0]
            )
            statut_traitement = (
                "SUCCES_NOUVELLES_DONNEES"
                if (nb_inseres > 0 or nb_mis_a_jour > 0 or nb_recalculs_coherence > 0)
                else "SUCCES_AUCUN_CHANGEMENT"
            )

            connexion.execute(
                """
                INSERT INTO etat_pipeline (
                    flux_id, watermark_date_mesure, watermark_udi, dernier_run_id,
                    derniere_date_maj_etat, nb_total_releves, nb_fichiers_valides_cumul,
                    statut_dernier_traitement, version_contrat, version_regles_metier
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(flux_id) DO UPDATE SET
                    watermark_date_mesure = excluded.watermark_date_mesure,
                    watermark_udi = excluded.watermark_udi,
                    dernier_run_id = excluded.dernier_run_id,
                    derniere_date_maj_etat = excluded.derniere_date_maj_etat,
                    nb_total_releves = excluded.nb_total_releves,
                    nb_fichiers_valides_cumul = excluded.nb_fichiers_valides_cumul,
                    statut_dernier_traitement = excluded.statut_dernier_traitement,
                    version_contrat = excluded.version_contrat,
                    version_regles_metier = excluded.version_regles_metier;
                """,
                (
                    FLUX_SILVER_LECTURES,
                    wm_apres[0],
                    wm_apres[1],
                    run_id or "manuel",
                    horodatage,
                    nb_total_silver,
                    nb_fichiers_cumul,
                    statut_traitement,
                    contrat["version"],
                    version_regles_courante,
                ),
            )
    finally:
        fermer_connexion(connexion)

    return {
        "flux_id": FLUX_SILVER_LECTURES,
        "run_id": run_id or "manuel",
        "date_traitement": horodatage,
        "statut_traitement": statut_traitement,
        "version_contrat": contrat["version"],
        "version_regles_metier": version_regles_courante,
        "nb_fichiers_examines": plan_chargement["nb_fichiers_examines"],
        "nb_fichiers_nouveaux": plan_chargement["nb_fichiers_nouveaux"],
        "nb_fichiers_deja_charges": plan_chargement["nb_fichiers_deja_charges"],
        "nb_fichiers_modifies": plan_chargement["nb_fichiers_modifies"],
        "nb_releves_lus": nb_releves_lus,
        "nb_releves_inseres": nb_inseres,
        "nb_releves_mis_a_jour": nb_mis_a_jour,
        "nb_releves_identiques_ignores": nb_identiques_ignores,
        "nb_conflits": nb_conflits,
        "nb_releves_arrives_en_retard": nb_arrivees_tardives,
        "nb_recalculs_coherence": nb_recalculs_coherence,
        "watermark_avant": {"date_mesure": wm_avant[0], "udi": wm_avant[1]},
        "watermark_apres": {"date_mesure": wm_apres[0], "udi": wm_apres[1]},
        "watermark_a_progresse": wm_apres > wm_avant,
    }


# ==============================================================================
# 6. Génération cohérente des exports complets et de bilan_incremental.json
# ==============================================================================
def _ecriture_atomique_json(chemin_cible: Path, donnees: dict) -> None:
    """Écrit un dictionnaire JSON atomiquement via fichier temporaire + os.replace."""
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=".json",
        dir=str(chemin_cible.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f_tmp:
            f_tmp.write(json.dumps(donnees, indent=2, ensure_ascii=False))
        os.replace(chemin_temp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise


def _export_silver_coherent(
    chemin_csv: Path,
    chemin_bilan: Path,
    nb_attendu_sqlite: int,
    modifications_lot: int,
) -> bool:
    """Détermine si `releves_silver.csv` + `bilan_silver.json` doivent être régénérés."""
    if modifications_lot > 0:
        return True
    if not (chemin_csv.is_file() and chemin_bilan.is_file()):
        return True
    try:
        bilan = json.loads(chemin_bilan.read_text(encoding="utf-8"))
        if int(bilan.get("nb_releves_csv_silver", -1)) != nb_attendu_sqlite:
            return True
        if bilan.get("sha256_fichier_silver") != calculer_sha256(chemin_csv):
            return True
    except (OSError, ValueError, json.JSONDecodeError):
        return True
    return False


def _export_enrichi_coherent(
    chemin_csv_enrichi: Path,
    chemin_bilan_anomalies: Path,
    nb_attendu_sqlite: int,
    modifications_lot: int,
) -> bool:
    """Détermine si `releves_silver_enrichis.csv` + `bilan_anomalies.json` doivent être régénérés."""
    if modifications_lot > 0:
        return True
    if not (chemin_csv_enrichi.is_file() and chemin_bilan_anomalies.is_file()):
        return True
    try:
        bilan = json.loads(chemin_bilan_anomalies.read_text(encoding="utf-8"))
        if int(bilan.get("nb_releves_analyses", -1)) != nb_attendu_sqlite:
            return True
        if bilan.get("sha256_fichier_silver_enrichi") != calculer_sha256(chemin_csv_enrichi):
            return True
    except (OSError, ValueError, json.JSONDecodeError):
        return True
    return False


def exporter_silver_et_bilan_incremental(
    resume_chargement: dict,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    chemin_regles: Path | str = CHEMIN_REGLES_DEFAUT,
    chemin_csv_silver: Path | str = CHEMIN_SILVER_CSV_DEFAUT,
    chemin_bilan_silver: Path | str = CHEMIN_BILAN_SILVER_DEFAUT,
    chemin_csv_enrichi: Path | str = CHEMIN_SILVER_ENRICHI_CSV_DEFAUT,
    chemin_bilan_anomalies: Path | str = CHEMIN_BILAN_ANOMALIES_DEFAUT,
    chemin_bilan_incremental: Path | str = CHEMIN_BILAN_INCREMENTAL_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
    modifications_machines: int = 0,
    simuler_erreur_export: bool = False,
) -> dict:
    """
    Régénère de manière atomique et complète les exports CSV et bilans JSON
    dès qu'une modification SQLite a eu lieu OU qu'un export existant est absent
    ou désynchronisé par rapport au contenu actuel de SQLite.
    """
    dossier_racine = Path(dossier_racine)
    chemin_bd = Path(chemin_bd)
    chemin_csv_silver = Path(chemin_csv_silver)
    chemin_bilan_silver = Path(chemin_bilan_silver)
    chemin_csv_enrichi = Path(chemin_csv_enrichi)
    chemin_bilan_anomalies = Path(chemin_bilan_anomalies)
    chemin_bilan_incremental = Path(chemin_bilan_incremental)

    # S'assure que la vue SQL enrichie existe et vérifie la couverture référentiel
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_vue_silver_enrichie(connexion)
        nb_machines = int(
            connexion.execute("SELECT COUNT(*) FROM silver_machines").fetchone()[0]
        )
    finally:
        fermer_connexion(connexion)

    info_vue = enrichir_et_verifier_vue_sql(
        chemin_bd=chemin_bd, lever_si_machine_absente=False
    )
    stats_bd = verifier_contenu_tables(chemin_bd=chemin_bd)
    nb_silver = stats_bd["nb_silver_lectures"]

    modifications_donnees = (
        int(resume_chargement["nb_releves_inseres"])
        + int(resume_chargement["nb_releves_mis_a_jour"])
        + int(resume_chargement.get("nb_recalculs_coherence", 0))
    )
    modifications_enrichi = modifications_donnees + int(modifications_machines)

    exports_regeneres = []

    if _export_silver_coherent(
        chemin_csv_silver, chemin_bilan_silver, nb_silver, modifications_donnees
    ):
        res_csv = exporter_releves_silver_csv(
            chemin_bd=chemin_bd, chemin_csv_silver=chemin_csv_silver
        )
        assert (
            stats_bd["nb_bronze_lectures"]
            == stats_bd["nb_silver_lectures"]
            == res_csv["nb_releves_csv"]
        )
        try:
            rel_bd = chemin_bd.resolve().relative_to(dossier_racine.resolve()).as_posix()
        except ValueError:
            rel_bd = str(chemin_bd)
        try:
            rel_csv = chemin_csv_silver.resolve().relative_to(
                dossier_racine.resolve()
            ).as_posix()
        except ValueError:
            rel_csv = str(chemin_csv_silver)

        bilan_silver = {
            "nb_fichiers_traites_lot": resume_chargement["nb_fichiers_examines"],
            "nb_releves_lus_lot": resume_chargement["nb_releves_lus"],
            "nb_releves_charges_bronze_relationnel": stats_bd["nb_bronze_lectures"],
            "nb_releves_charges_silver": stats_bd["nb_silver_lectures"],
            "nb_releves_csv_silver": res_csv["nb_releves_csv"],
            "insertions_lot_silver": resume_chargement["nb_releves_inseres"],
            "mises_a_jour_lot_silver": resume_chargement["nb_releves_mis_a_jour"],
            "nb_udi_uniques": stats_bd["nb_udi_uniques"],
            "nb_machines_distinctes": stats_bd["nb_machines_distinctes"],
            "nb_pannes_machine": stats_bd["nb_pannes_machine"],
            "nb_erreurs_techniques": 0,
            "version_contrat": resume_chargement["version_contrat"],
            "chemin_base_sqlite": rel_bd,
            "chemin_fichier_silver": rel_csv,
            "sha256_fichier_silver": res_csv["sha256_csv"],
            "repartition_sources": stats_bd["repartition_sources"],
        }
        _ecriture_atomique_json(chemin_bilan_silver, bilan_silver)
        exports_regeneres.extend([
            "data/silver/releves_silver.csv",
            "data/output/bilan_silver.json",
        ])

    if simuler_erreur_export:
        raise RuntimeError("Erreur simulée lors de la génération de l'export enrichi.")

    if _export_enrichi_coherent(
        chemin_csv_enrichi,
        chemin_bilan_anomalies,
        nb_silver,
        modifications_enrichi,
    ):
        exporter_silver_enrichi_et_bilan(
            chemin_bd=chemin_bd,
            chemin_regles=chemin_regles,
            chemin_csv_enrichi=chemin_csv_enrichi,
            chemin_bilan_anomalies=chemin_bilan_anomalies,
            dossier_racine=dossier_racine,
        )
        exports_regeneres.extend([
            "data/silver/releves_silver_enrichis.csv",
            "data/output/bilan_anomalies.json",
        ])

    bilan_incremental = {
        "flux_id": resume_chargement["flux_id"],
        "run_id": resume_chargement["run_id"],
        "date_traitement": resume_chargement["date_traitement"],
        "statut_traitement": resume_chargement["statut_traitement"],
        "nb_fichiers_examines": resume_chargement["nb_fichiers_examines"],
        "nb_fichiers_nouveaux": resume_chargement["nb_fichiers_nouveaux"],
        "nb_fichiers_deja_charges": resume_chargement["nb_fichiers_deja_charges"],
        "nb_fichiers_modifies": resume_chargement["nb_fichiers_modifies"],
        "nb_releves_lus": resume_chargement["nb_releves_lus"],
        "nb_releves_inseres": resume_chargement["nb_releves_inseres"],
        "nb_releves_mis_a_jour": resume_chargement["nb_releves_mis_a_jour"],
        "nb_releves_identiques_ignores": resume_chargement["nb_releves_identiques_ignores"],
        "nb_conflits": resume_chargement["nb_conflits"],
        "nb_releves_arrives_en_retard": resume_chargement["nb_releves_arrives_en_retard"],
        "watermark_avant": resume_chargement["watermark_avant"],
        "watermark_apres": resume_chargement["watermark_apres"],
        "watermark_a_progresse": resume_chargement["watermark_a_progresse"],
        "totaux_base_sqlite": {
            "nb_bronze_lectures": stats_bd["nb_bronze_lectures"],
            "nb_silver_lectures": stats_bd["nb_silver_lectures"],
            "nb_udi_uniques": stats_bd["nb_udi_uniques"],
            "nb_silver_machines": nb_machines,
            "nb_v_silver_enrichies": info_vue["nb_releves_vue"],
        },
        "exports_regeneres": exports_regeneres,
        "politique_corrections": (
            "UPSERT ON CONFLICT(udi) DO UPDATE avec empreinte_contenu SHA-256 : "
            "rejet explicite des anciennes archives Bronze et des conflits sans "
            "règle d'autorité ; préservation de date_chargement."
        ),
    }

    _ecriture_atomique_json(chemin_bilan_incremental, bilan_incremental)
    return bilan_incremental
