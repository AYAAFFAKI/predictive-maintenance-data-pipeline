"""
Phase 4 - Étape 4 : Ingestion du référentiel des machines depuis une source SQL.

Ce module :
1. Se connecte à la base SQLite source indépendante (`referentiel_machines.db`).
2. Extrait les enregistrements avec SELECT et contrôle schéma, unicité de
   `machine_id` et valeurs obligatoires.
3. Dépose un instantané brut CSV dans `data/landing/sql/` puis l'archive à
   l'identique dans `data/bronze/sql/` avec métadonnées JSON séparées et SHA-256.
4. Charge les machines conformes dans la table `silver_machines` de `projet.db`.
"""

import csv
import hashlib
import json
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

try:
    from scripts.base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_table_silver_machines,
        creer_tables_etat_incremental,
        fermer_connexion,
        migrer_schema_bloc6,
        ouvrir_connexion,
    )
    from scripts.generation_referentiel_machines import CHEMIN_REFERENTIEL_DB_DEFAUT
    from scripts.ingestion_batch import (
        _chemin_relatif,
        _nom_versionne,
        _publier_atomique_sans_ecrasement,
        calculer_sha256,
    )
except ModuleNotFoundError:
    from base_donnees import (
        CHEMIN_BD_DEFAUT,
        creer_table_silver_machines,
        creer_tables_etat_incremental,
        fermer_connexion,
        migrer_schema_bloc6,
        ouvrir_connexion,
    )
    from generation_referentiel_machines import CHEMIN_REFERENTIEL_DB_DEFAUT
    from ingestion_batch import (
        _chemin_relatif,
        _nom_versionne,
        _publier_atomique_sans_ecrasement,
        calculer_sha256,
    )


# ==============================================================================
# 1. Configuration par défaut
# ==============================================================================
RACINE_PROJET = Path(__file__).resolve().parent.parent

DOSSIER_LANDING_SQL_DEFAUT = RACINE_PROJET / "data" / "landing" / "sql"
DOSSIER_BRONZE_SQL_DEFAUT = RACINE_PROJET / "data" / "bronze" / "sql"

COLONNES_REFERENTIEL_ATTENDUES = (
    "machine_id",
    "nom_machine",
    "atelier",
    "emplacement",
    "date_mise_service",
)


def _ecriture_atomique_octets_sql(chemin_cible: Path, contenu_octets: bytes) -> None:
    """Écrit des octets atomiquement via un fichier temporaire."""
    chemin_cible.parent.mkdir(parents=True, exist_ok=True)
    fd, chemin_temp = tempfile.mkstemp(
        prefix=f".tmp_{chemin_cible.stem}_",
        suffix=chemin_cible.suffix,
        dir=str(chemin_cible.parent),
    )
    try:
        with os.fdopen(fd, "wb") as f_tmp:
            f_tmp.write(contenu_octets)
        os.replace(chemin_temp, chemin_cible)
    except Exception:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
        raise


def _lire_date_landing_sql(
    dossier_landing: Path,
    nom_fichier: str,
    sha256_fichier: str,
) -> str | None:
    """Lit la date initiale de réception SQL dans Landing s'il existe déjà."""
    chemin_reg = dossier_landing.parent / f".{dossier_landing.name}_arrivees" / f"{nom_fichier}__{sha256_fichier}.json"
    if chemin_reg.is_file():
        return json.loads(chemin_reg.read_text(encoding="utf-8")).get("date_arrivee")
    return None


def _enregistrer_date_landing_sql(
    dossier_landing: Path,
    nom_fichier: str,
    sha256_fichier: str,
    date_utc: str,
) -> str:
    """Persiste la date initiale de réception SQL de manière atomique."""
    existante = _lire_date_landing_sql(dossier_landing, nom_fichier, sha256_fichier)
    if existante is not None:
        return existante

    dossier_reg = dossier_landing.parent / f".{dossier_landing.name}_arrivees"
    dossier_reg.mkdir(parents=True, exist_ok=True)
    chemin_reg = dossier_reg / f"{nom_fichier}__{sha256_fichier}.json"

    fd, chemin_temp = tempfile.mkstemp(prefix=".tmp_reg_", suffix=".json", dir=str(dossier_reg))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f_tmp:
            json.dump(
                {"nom_fichier": nom_fichier, "sha256": sha256_fichier, "date_arrivee": date_utc},
                f_tmp,
                indent=2,
                ensure_ascii=False,
            )
        _publier_atomique_sans_ecrasement(Path(chemin_temp), chemin_reg)
    finally:
        if os.path.exists(chemin_temp):
            os.remove(chemin_temp)
    return _lire_date_landing_sql(dossier_landing, nom_fichier, sha256_fichier) or date_utc


# ==============================================================================
# 2. Extraction SQL -> Validation -> Landing -> Bronze
# ==============================================================================
def extraire_et_archiver_referentiel_sql(
    chemin_source_db: Path | str = CHEMIN_REFERENTIEL_DB_DEFAUT,
    dossier_landing: Path | str = DOSSIER_LANDING_SQL_DEFAUT,
    dossier_bronze: Path | str = DOSSIER_BRONZE_SQL_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
) -> dict:
    """
    Extrait les machines depuis `referentiel_machines.db`, valide schéma/unicité/
    complétude, puis archive l'instantané CSV dans Landing et Bronze avec métadonnées.
    """
    chemin_source_db = Path(chemin_source_db)
    dossier_landing = Path(dossier_landing)
    dossier_bronze = Path(dossier_bronze)
    dossier_racine = Path(dossier_racine)

    if not chemin_source_db.is_file():
        raise FileNotFoundError(f"Base SQL source introuvable : {chemin_source_db}")

    connexion = sqlite3.connect(str(chemin_source_db), timeout=30.0)
    try:
        colonnes_table = [
            row[1]
            for row in connexion.execute("PRAGMA table_info(referentiel_machines)").fetchall()
        ]
        if tuple(colonnes_table) != COLONNES_REFERENTIEL_ATTENDUES:
            raise ValueError(
                f"Schéma inattendu dans referentiel_machines : {colonnes_table} "
                f"!= {list(COLONNES_REFERENTIEL_ATTENDUES)}"
            )

        lignes = connexion.execute(
            "SELECT machine_id, nom_machine, atelier, emplacement, date_mise_service "
            "FROM referentiel_machines ORDER BY machine_id ASC"
        ).fetchall()
    finally:
        connexion.close()

    if not lignes:
        raise ValueError("La table source referentiel_machines est vide.")

    ids_vus = set()
    lignes_validees = []
    for row in lignes:
        valeurs = [str(v).strip() if v is not None else "" for v in row]
        if any(v == "" for v in valeurs):
            raise ValueError(f"Valeur obligatoire manquante dans referentiel_machines : {row}")
        mid = valeurs[0]
        if mid in ids_vus:
            raise ValueError(f"Doublon machine_id détecté dans la source SQL : {mid}")
        datetime.strptime(valeurs[4], "%Y-%m-%d")
        ids_vus.add(mid)
        lignes_validees.append(valeurs)

    # Génération déterministe de l'instantané CSV en mémoire (UTF-8, fins de ligne \n)
    import io

    tampon = io.StringIO()
    ecrivain = csv.writer(tampon, delimiter=",", lineterminator="\n")
    ecrivain.writerow(list(COLONNES_REFERENTIEL_ATTENDUES))
    ecrivain.writerows(lignes_validees)
    octets_csv = tampon.getvalue().encode("utf-8")

    # Dépôt dans data/landing/sql/
    dossier_landing.mkdir(parents=True, exist_ok=True)
    nom_base = "referentiel_machines.csv"
    chemin_landing = dossier_landing / nom_base

    fd, tmp_src = tempfile.mkstemp(prefix=".tmp_sql_", suffix=".csv", dir=str(dossier_landing))
    try:
        with os.fdopen(fd, "wb") as f_tmp:
            f_tmp.write(octets_csv)
        sha256_extraction = calculer_sha256(Path(tmp_src))
        conflit_versionne = False

        if chemin_landing.exists() and calculer_sha256(chemin_landing) != sha256_extraction:
            conflit_versionne = True
            chemin_landing = dossier_landing / _nom_versionne(nom_base, sha256_extraction)

        if not chemin_landing.exists():
            _ecriture_atomique_octets_sql(chemin_landing, octets_csv)
            date_arrivee = _enregistrer_date_landing_sql(
                dossier_landing,
                chemin_landing.name,
                sha256_extraction,
                datetime.now(timezone.utc).isoformat(timespec="seconds"),
            )
        else:
            date_arrivee = _lire_date_landing_sql(
                dossier_landing, chemin_landing.name, sha256_extraction
            ) or datetime.now(timezone.utc).isoformat(timespec="seconds")
    finally:
        if os.path.exists(tmp_src):
            os.remove(tmp_src)

    # Archivage dans data/bronze/sql/
    dossier_bronze.mkdir(parents=True, exist_ok=True)
    chemin_bronze = dossier_bronze / (
        chemin_landing.name if not conflit_versionne else _nom_versionne(nom_base, sha256_extraction)
    )
    chemin_meta = chemin_bronze.parent / f"{chemin_bronze.stem}_metadata.json"

    if chemin_bronze.exists():
        sha_existant = calculer_sha256(chemin_bronze)
        if sha_existant == sha256_extraction:
            if not chemin_meta.is_file():
                raise FileNotFoundError(
                    f"Archive Bronze SQL '{chemin_bronze}' présente sans métadonnées ({chemin_meta})."
                )
            meta = json.loads(chemin_meta.read_text(encoding="utf-8"))
            return {
                "nom_fichier": nom_base,
                "statut_archive": "deja_archive",
                "nb_machines": len(lignes_validees),
                "chemin_landing": _chemin_relatif(chemin_landing, dossier_racine),
                "chemin_bronze": _chemin_relatif(chemin_bronze, dossier_racine),
                "chemin_metadonnees": _chemin_relatif(chemin_meta, dossier_racine),
                "empreinte_sha256": sha256_extraction,
                "date_arrivee": meta["date_arrivee"],
            }
        # Conflit de contenu sur le nom de base -> versionnement
        conflit_versionne = True
        chemin_bronze = dossier_bronze / _nom_versionne(nom_base, sha256_extraction)
        chemin_meta = chemin_bronze.parent / f"{chemin_bronze.stem}_metadata.json"

    _ecriture_atomique_octets_sql(chemin_bronze, octets_csv)
    date_archivage = datetime.now(timezone.utc).isoformat(timespec="seconds")

    assert calculer_sha256(chemin_landing) == calculer_sha256(chemin_bronze) == sha256_extraction

    meta = {
        "nom_fichier": nom_base,
        "source": "SQL",
        "mode_ingestion": "sql",
        "table_source": "referentiel_machines",
        "nb_machines": len(lignes_validees),
        "date_arrivee": date_arrivee,
        "date_archivage": date_archivage,
        "taille_octets": chemin_bronze.stat().st_size,
        "chemin_source_db": _chemin_relatif(chemin_source_db, dossier_racine),
        "chemin_landing": _chemin_relatif(chemin_landing, dossier_racine),
        "chemin_bronze": _chemin_relatif(chemin_bronze, dossier_racine),
        "empreinte_sha256": sha256_extraction,
        "conflit_versionne": conflit_versionne,
    }
    _ecriture_atomique_octets_sql(
        chemin_meta, json.dumps(meta, indent=2, ensure_ascii=False).encode("utf-8")
    )

    return {
        "nom_fichier": nom_base,
        "statut_archive": "archive",
        "nb_machines": len(lignes_validees),
        "chemin_landing": _chemin_relatif(chemin_landing, dossier_racine),
        "chemin_bronze": _chemin_relatif(chemin_bronze, dossier_racine),
        "chemin_metadonnees": _chemin_relatif(chemin_meta, dossier_racine),
        "empreinte_sha256": sha256_extraction,
        "date_arrivee": date_arrivee,
    }


# ==============================================================================
# 3. Chargement dans `silver_machines` de projet.db
# ==============================================================================
def _empreinte_machine(donnees_metier: tuple[str, str, str, str, str]) -> str:
    """Calcule l'empreinte SHA-256 canonique des 5 colonnes métier d'une machine."""
    charge = json.dumps(list(donnees_metier), ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(charge.encode("utf-8")).hexdigest()


def charger_silver_machines_depuis_bronze(
    info_archive_sql: dict,
    chemin_bd: Path | str = CHEMIN_BD_DEFAUT,
    dossier_racine: Path | str = RACINE_PROJET,
    run_id: str | None = None,
) -> dict:
    """
    Charge les machines conformes depuis l'archive Bronze SQL vers `silver_machines`
    via UPSERT `ON CONFLICT(machine_id) DO UPDATE SET ...`, en conservant
    `date_chargement` initiale et en enregistrant l'archive dans `registre_fichiers_charges`.
    """
    dossier_racine = Path(dossier_racine)
    chemin_bronze = dossier_racine / info_archive_sql["chemin_bronze"]
    if not chemin_bronze.is_file():
        raise FileNotFoundError(f"Archive Bronze SQL introuvable : {chemin_bronze}")

    sha_reel = calculer_sha256(chemin_bronze)
    if sha_reel != info_archive_sql["empreinte_sha256"]:
        raise ValueError("Empreinte SHA-256 incohérente sur l'archive Bronze SQL.")

    with open(chemin_bronze, "r", encoding="utf-8", newline="") as fichier:
        lecteur = csv.DictReader(fichier, delimiter=",")
        assert tuple(lecteur.fieldnames or ()) == COLONNES_REFERENTIEL_ATTENDUES
        lignes_csv = list(lecteur)

    horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")
    connexion = ouvrir_connexion(chemin_bd)
    try:
        creer_table_silver_machines(connexion)
        migrer_schema_bloc6(connexion)
        creer_tables_etat_incremental(connexion)

        with connexion:
            # Prépare l'ordre historique des archives SQL déjà enregistrées
            ordre_registre = {
                row["sha256_fichier"]: row["id_registre"]
                for row in connexion.execute(
                    "SELECT sha256_fichier, MAX(id_registre) AS id_registre "
                    "FROM registre_fichiers_charges "
                    "WHERE flux_id = 'silver_machines' AND statut_chargement = 'SUCCES' "
                    "GROUP BY sha256_fichier"
                ).fetchall()
            }

            existants_rows = connexion.execute(
                "SELECT machine_id, nom_machine, atelier, emplacement, date_mise_service, "
                "sha256_source, empreinte_contenu "
                "FROM silver_machines"
            ).fetchall()

            existants = {}
            for row in existants_rows:
                donnees_ex = (
                    row["machine_id"],
                    row["nom_machine"],
                    row["atelier"],
                    row["emplacement"],
                    row["date_mise_service"],
                )
                emp_ex = row["empreinte_contenu"] or _empreinte_machine(donnees_ex)
                if row["empreinte_contenu"] is None:
                    connexion.execute(
                        "UPDATE silver_machines SET empreinte_contenu = ? WHERE machine_id = ?",
                        (emp_ex, row["machine_id"]),
                    )
                existants[row["machine_id"]] = (emp_ex, row["sha256_source"])

            lots_upsert = []
            nb_insertions = 0
            nb_mises_a_jour = 0
            deja_presents = 0

            for ligne in lignes_csv:
                donnees_metier = (
                    ligne["machine_id"].strip(),
                    ligne["nom_machine"].strip(),
                    ligne["atelier"].strip(),
                    ligne["emplacement"].strip(),
                    ligne["date_mise_service"].strip(),
                )
                mid = donnees_metier[0]
                emp_nouvelle = _empreinte_machine(donnees_metier)

                if mid in existants:
                    emp_ex, sha_ex = existants[mid]
                    if emp_ex == emp_nouvelle:
                        deja_presents += 1
                        continue
                    # Refus si l'archive entrante est plus ancienne qu'une version déjà chargée
                    id_in = ordre_registre.get(sha_reel)
                    id_ex = ordre_registre.get(sha_ex)
                    if id_in is not None and id_ex is not None and id_in < id_ex:
                        raise ValueError(
                            f"Ancienne archive Bronze SQL refusée pour machine_id={mid} "
                            f"(sha256 {sha_reel[:12]} antérieur à {sha_ex[:12]})."
                        )
                    nb_mises_a_jour += 1
                    lots_upsert.append(
                        donnees_metier + (
                            "SQL",
                            info_archive_sql["nom_fichier"],
                            sha_reel,
                            horodatage,
                            horodatage,
                            emp_nouvelle,
                        )
                    )
                else:
                    nb_insertions += 1
                    lots_upsert.append(
                        donnees_metier + (
                            "SQL",
                            info_archive_sql["nom_fichier"],
                            sha_reel,
                            horodatage,
                            None,
                            emp_nouvelle,
                        )
                    )

            if lots_upsert:
                sql_upsert = """
                INSERT INTO silver_machines (
                    machine_id, nom_machine, atelier, emplacement, date_mise_service,
                    source_donnee, fichier_source, sha256_source, date_chargement,
                    date_mise_a_jour, empreinte_contenu
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(machine_id) DO UPDATE SET
                    nom_machine = excluded.nom_machine,
                    atelier = excluded.atelier,
                    emplacement = excluded.emplacement,
                    date_mise_service = excluded.date_mise_service,
                    source_donnee = excluded.source_donnee,
                    fichier_source = excluded.fichier_source,
                    sha256_source = excluded.sha256_source,
                    date_mise_a_jour = excluded.date_mise_a_jour,
                    empreinte_contenu = excluded.empreinte_contenu
                WHERE excluded.empreinte_contenu IS NOT silver_machines.empreinte_contenu;
                """
                connexion.executemany(sql_upsert, lots_upsert)

            connexion.execute(
                """
                INSERT INTO registre_fichiers_charges (
                    flux_id, nom_fichier, chemin_bronze, source_donnee, sha256_fichier,
                    version_contrat, nb_releves, statut_chargement, date_chargement, dernier_run_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(flux_id, chemin_bronze, sha256_fichier) DO NOTHING;
                """,
                (
                    "silver_machines",
                    info_archive_sql["nom_fichier"],
                    info_archive_sql["chemin_bronze"],
                    "SQL",
                    sha_reel,
                    "1.0.0",
                    len(lignes_csv),
                    "SUCCES",
                    horodatage,
                    run_id or "manuel",
                ),
            )

        total_machines = connexion.execute("SELECT COUNT(*) FROM silver_machines").fetchone()[0]
    finally:
        fermer_connexion(connexion)

    return {
        "total_silver_machines": int(total_machines),
        "insertions_machines": nb_insertions,
        "mises_a_jour_machines": nb_mises_a_jour,
        "deja_presents_machines": deja_presents,
        "sha256_archive_sql": sha_reel,
    }
