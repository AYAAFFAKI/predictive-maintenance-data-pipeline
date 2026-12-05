"""
DataOps - Phase 4 : backfill (Gold) et reprocessing (quarantaine), sans dépendance Airflow.

BACKFILL : recalcul sélectif de `gold_stats_journalieres` depuis `v_silver_lectures_enrichies`
  - par plage de dates      : recalculer_plage(date_debut, date_fin)
  - jours jamais calculés   : recalculer_jours_manquants()
  Idempotent : UPSERT sur la clé `date_jour` ; un jour sans relevé Silver disparaît du Gold
  (même règle que la partie Data Engineering, mais limitée aux jours demandés).

REPROCESSING : nouvelle validation (contrat de données) des fichiers de data/quarantine/
  - par catégorie d'erreur  : retraiter_quarantaine(categorie=...)
  - par fichier ou SHA-256  : retraiter_quarantaine(nom_fichier=...) / (sha256=...)
  Le fichier de quarantaine n'est jamais modifié ni déplacé. Le chargement Silver d'un fichier
  devenu valide reste de la responsabilité du pipeline `pipeline_projet`.

Le Gold n'est pas dupliqué : on écrit dans les mêmes tables que `production_gold`, avec les mêmes
formules (voir test_backfill_lib : le backfill complet donne le même résultat que le recalcul global).
"""

import fnmatch
import json
import re
import time
from datetime import date
from pathlib import Path

from scripts.base_donnees import (
    CHEMIN_BD_DEFAUT,
    creer_tables_gold,
    creer_vue_silver_enrichie,
    fermer_connexion,
    ouvrir_connexion,
)
from scripts.dataops_lib import (
    DOSSIER_DATA,
    RACINE_PROJET,
    creer_tables_dataops,
    ecrire_json_atomique,
    maintenant_utc,
)

DOSSIER_QUARANTAINE = DOSSIER_DATA / "quarantine"
CHEMIN_BILAN_BACKFILL = DOSSIER_DATA / "output" / "bilan_backfill.json"
CHEMIN_BILAN_REPROCESSING = DOSSIER_DATA / "output" / "bilan_reprocessing.json"

LOT_SQL_MAX = 500  # jours par requête (limite des variables SQLite)

COLONNES_STATS = (
    "nb_releves", "nb_machines_distinctes", "nb_releves_normaux", "nb_releves_a_surveiller",
    "taux_releves_a_risque_pct", "nb_pannes_historiques", "nb_risques_thermiques",
    "nb_risques_puissance", "nb_risques_surcharge", "nb_risques_usure",
    "temperature_air_moyenne_k", "temperature_process_moyenne_k", "ecart_temperature_moyen_k",
    "puissance_moyenne_w", "puissance_min_w", "puissance_max_w", "couple_moyen_nm",
    "usure_moyenne_min", "date_actualisation",
)


# ------------------------------------------------------------------------------
# Utilitaires
# ------------------------------------------------------------------------------
def valider_date(valeur: str, nom: str = "date") -> str:
    """Retourne 'YYYY-MM-DD' ou lève ValueError."""
    try:
        return date.fromisoformat(str(valeur).strip()).isoformat()
    except ValueError as exc:
        raise ValueError(f"{nom} invalide (attendu YYYY-MM-DD) : {valeur!r}") from exc


def _preparer(connexion) -> None:
    creer_vue_silver_enrichie(connexion)
    creer_tables_gold(connexion)


def _sql_upsert_stats(clause_where: str) -> str:
    maj = ",\n        ".join(f"{c} = excluded.{c}" for c in COLONNES_STATS)
    return f"""
    INSERT INTO gold_stats_journalieres (date_jour, {", ".join(COLONNES_STATS)})
    SELECT
        DATE(date_mesure),
        COUNT(*),
        COUNT(DISTINCT machine_id),
        SUM(CASE WHEN statut_sante = 'NORMAL' THEN 1 ELSE 0 END),
        SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END),
        CASE WHEN COUNT(*) = 0 THEN 0.0
             ELSE ROUND(100.0 * SUM(CASE WHEN statut_sante = 'A_SURVEILLER' THEN 1 ELSE 0 END) / COUNT(*), 4) END,
        COALESCE(SUM(panne_machine), 0),
        COALESCE(SUM(risque_thermique), 0),
        COALESCE(SUM(risque_puissance), 0),
        COALESCE(SUM(risque_surcharge), 0),
        COALESCE(SUM(risque_usure), 0),
        ROUND(AVG(temperature_air_k), 4),
        ROUND(AVG(temperature_process_k), 4),
        ROUND(AVG(ecart_temperature_k), 4),
        ROUND(AVG(puissance_w), 4),
        ROUND(MIN(puissance_w), 4),
        ROUND(MAX(puissance_w), 4),
        ROUND(AVG(couple_nm), 4),
        ROUND(AVG(usure_outil_min), 4),
        ?
    FROM v_silver_lectures_enrichies
    WHERE {clause_where}
    GROUP BY DATE(date_mesure)
    ON CONFLICT(date_jour) DO UPDATE SET
        {maj}
    """


def photo_gold(connexion, date_debut: str | None = None, date_fin: str | None = None) -> dict:
    """État du Gold et du Silver sur une plage (toute la table si pas de bornes)."""
    bornes, params = "", ()
    if date_debut and date_fin:
        bornes, params = " WHERE {c} BETWEEN ? AND ?", (date_debut, date_fin)
    g = connexion.execute(
        "SELECT COUNT(*) AS jours, COALESCE(SUM(nb_releves), 0) AS releves FROM gold_stats_journalieres"
        + bornes.format(c="date_jour"), params,
    ).fetchone()
    s = connexion.execute(
        "SELECT COUNT(DISTINCT DATE(date_mesure)) AS jours, COUNT(*) AS releves FROM silver_lectures"
        + bornes.format(c="DATE(date_mesure)"), params,
    ).fetchone()
    return {
        "gold_jours": g["jours"], "gold_releves": g["releves"],
        "silver_jours": s["jours"], "silver_releves": s["releves"],
        "coherent": g["jours"] == s["jours"] and g["releves"] == s["releves"],
    }


def jours_manquants(chemin_bd=CHEMIN_BD_DEFAUT) -> list[str]:
    """Jours présents en Silver mais absents de gold_stats_journalieres."""
    cx = ouvrir_connexion(chemin_bd)
    try:
        _preparer(cx)
        lignes = cx.execute(
            """
            SELECT DISTINCT DATE(date_mesure) AS j FROM silver_lectures
            WHERE DATE(date_mesure) NOT IN (SELECT date_jour FROM gold_stats_journalieres)
            ORDER BY j
            """
        ).fetchall()
    finally:
        fermer_connexion(cx)
    return [r["j"] for r in lignes]


# ------------------------------------------------------------------------------
# Backfill 1 : plage de dates
# ------------------------------------------------------------------------------
def recalculer_plage(date_debut: str, date_fin: str, chemin_bd=CHEMIN_BD_DEFAUT) -> dict:
    """Recalcule gold_stats_journalieres pour date_debut..date_fin (bornes incluses)."""
    debut, fin = valider_date(date_debut, "date_debut"), valider_date(date_fin, "date_fin")
    if debut > fin:
        raise ValueError(f"date_debut ({debut}) postérieure à date_fin ({fin})")

    cx = ouvrir_connexion(chemin_bd)
    try:
        _preparer(cx)
        avant = photo_gold(cx, debut, fin)
        with cx:  # une seule transaction : tout ou rien
            cx.execute(_sql_upsert_stats("DATE(date_mesure) BETWEEN ? AND ?"), (maintenant_utc(), debut, fin))
            supprimes = cx.execute(
                "DELETE FROM gold_stats_journalieres WHERE date_jour BETWEEN ? AND ? "
                "AND date_jour NOT IN (SELECT DISTINCT DATE(date_mesure) FROM silver_lectures)",
                (debut, fin),
            ).rowcount
        apres = photo_gold(cx, debut, fin)
    finally:
        fermer_connexion(cx)
    return {
        "scenario": "backfill_dates", "date_debut": debut, "date_fin": fin,
        "avant": avant, "apres": apres, "jours_supprimes": supprimes,
        "nb_lignes": apres["gold_releves"],
    }


# ------------------------------------------------------------------------------
# Backfill 2 : jours jamais calculés
# ------------------------------------------------------------------------------
def recalculer_jours_manquants(chemin_bd=CHEMIN_BD_DEFAUT) -> dict:
    """Calcule uniquement les jours Silver absents du Gold."""
    manquants = jours_manquants(chemin_bd)
    cx = ouvrir_connexion(chemin_bd)
    try:
        _preparer(cx)
        avant = photo_gold(cx)
        with cx:
            horodatage = maintenant_utc()
            for i in range(0, len(manquants), LOT_SQL_MAX):
                lot = manquants[i:i + LOT_SQL_MAX]
                marques = ",".join("?" * len(lot))
                cx.execute(_sql_upsert_stats(f"DATE(date_mesure) IN ({marques})"), (horodatage, *lot))
        apres = photo_gold(cx)
    finally:
        fermer_connexion(cx)
    return {
        "scenario": "backfill_manquants", "nb_jours_manquants": len(manquants),
        "jours": manquants[:50], "avant": avant, "apres": apres,
        "nb_lignes": apres["gold_releves"] - avant["gold_releves"],
    }


# ------------------------------------------------------------------------------
# Reprocessing : quarantaine
# ------------------------------------------------------------------------------
_MOTIFS_RAPPORT = {
    "nom_fichier": re.compile(r"^Nom du fichier\s*:\s*(.+?)\s*$", re.MULTILINE),
    "source": re.compile(r"^Source\s*:\s*(\S+)", re.MULTILINE),
    "sha256": re.compile(r"^Empreinte SHA-256\s*:\s*(\S+)", re.MULTILINE),
    "categorie": re.compile(r"^Catégorie principale\s*:\s*(\S+)", re.MULTILINE),
}


def lister_quarantaine(dossier_quarantaine: Path = DOSSIER_QUARANTAINE) -> list[dict]:
    """Un enregistrement par rapport *.erreurs.txt, avec le fichier de données associé."""
    dossier = Path(dossier_quarantaine)
    if not dossier.is_dir():
        return []
    fichiers = []
    for rapport in sorted(dossier.glob("*.erreurs.txt")):
        texte = rapport.read_text(encoding="utf-8")
        meta = {k: (m.group(1) if (m := p.search(texte)) else None) for k, p in _MOTIFS_RAPPORT.items()}
        if not meta["nom_fichier"]:
            continue
        stem = rapport.name[: -len(".erreurs.txt")]
        chemin = dossier / f"{stem}{Path(meta['nom_fichier']).suffix}"
        fichiers.append({**meta, "chemin": str(chemin), "rapport": str(rapport), "present": chemin.is_file()})
    return fichiers


def selectionner(fichiers: list[dict], nom_fichier=None, categorie=None, sha256=None) -> list[dict]:
    """Filtres cumulatifs. nom_fichier accepte les jokers (*.csv), sha256 un préfixe."""
    sel = fichiers
    if nom_fichier:
        sel = [f for f in sel if fnmatch.fnmatch(f["nom_fichier"], nom_fichier)]
    if categorie:
        sel = [f for f in sel if f["categorie"] == categorie]
    if sha256:
        sel = [f for f in sel if f["sha256"] and f["sha256"].startswith(sha256.lower())]
    return sel


def retraiter_quarantaine(
    nom_fichier: str | None = None,
    categorie: str | None = None,
    sha256: str | None = None,
    scenario: str = "reprocessing",
    dossier_quarantaine: Path = DOSSIER_QUARANTAINE,
    dossier_racine: Path = RACINE_PROJET,
) -> dict:
    """Revalide les fichiers sélectionnés contre le contrat. Ne modifie jamais la quarantaine."""
    from scripts.validation_donnees import valider_fichier  # import tardif : lib légère sans contrat

    if not (nom_fichier or categorie or sha256):
        raise ValueError("Reprocessing sélectif : fournir nom_fichier, categorie ou sha256")

    selection = selectionner(lister_quarantaine(dossier_quarantaine), nom_fichier, categorie, sha256)
    resultats = []
    for f in selection:
        base = {"nom_fichier": f["nom_fichier"], "sha256": f["sha256"], "categorie_avant": f["categorie"]}
        if not f["present"]:
            resultats.append({**base, "statut": "fichier_absent", "nb_erreurs": None})
            continue
        r = valider_fichier(
            chemin_bronze=f["chemin"], format_source=f["source"] or Path(f["chemin"]).suffix.lstrip("."),
            nom_fichier=f["nom_fichier"], dossier_racine=dossier_racine,
        )
        resultats.append({
            **base,
            "statut": "devenu_valide" if r["valide"] else "toujours_invalide",
            "categorie_apres": r["categorie_principale"],
            "nb_erreurs": r.get("nb_erreurs_total", len(r.get("erreurs", []))),
            "nb_releves": r.get("nb_releves"),
        })
    comptes = {s: sum(1 for r in resultats if r["statut"] == s)
               for s in ("devenu_valide", "toujours_invalide", "fichier_absent")}
    return {
        "scenario": scenario,
        "filtres": {"nom_fichier": nom_fichier, "categorie": categorie, "sha256": sha256},
        "nb_en_quarantaine": len(lister_quarantaine(dossier_quarantaine)),
        "nb_selectionnes": len(selection),
        **comptes,
        "resultats": resultats,
        "nb_lignes": sum(r.get("nb_releves") or 0 for r in resultats if r["statut"] == "devenu_valide"),
    }


# ------------------------------------------------------------------------------
# Audit (table pipeline_runs) et bilans
# ------------------------------------------------------------------------------
def enregistrer_run(chemin_bd, run_id: str, dag_id: str, date_debut: str, statut: str,
                    duree_s: float, nb_lignes: int | None, details: dict | None) -> None:
    cx = ouvrir_connexion(chemin_bd)
    try:
        creer_tables_dataops(cx)
        with cx:
            cx.execute(
                """
                INSERT INTO pipeline_runs (run_id, dag_id, date_debut, date_fin, statut, duree_s, nb_lignes, details)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, dag_id) DO UPDATE SET
                    date_debut = excluded.date_debut, date_fin = excluded.date_fin, statut = excluded.statut,
                    duree_s = excluded.duree_s, nb_lignes = excluded.nb_lignes, details = excluded.details
                """,
                (run_id, dag_id, date_debut, maintenant_utc(), statut, round(duree_s, 3), nb_lignes,
                 json.dumps(details, ensure_ascii=False)[:4000] if details else None),
            )
    finally:
        fermer_connexion(cx)


def executer_et_auditer(run_id: str, dag_id: str, fonction, chemin_bd=CHEMIN_BD_DEFAUT,
                        chemin_bilan: Path | None = None, seuil_duree_s: float | None = None) -> dict:
    """Exécute `fonction()`, écrit une ligne d'audit (succès, succes_hors_sla ou échec) et le bilan JSON.

    seuil_duree_s : SLA de durée ; un dépassement ne fait pas échouer, il donne `succes_hors_sla`.
    """
    debut, t0 = maintenant_utc(), time.monotonic()
    try:
        resultat = fonction()
    except Exception as exc:
        enregistrer_run(chemin_bd, run_id, dag_id, debut, "echec", time.monotonic() - t0, None,
                        {"erreur": str(exc)})
        raise
    duree = time.monotonic() - t0
    hors_sla = seuil_duree_s is not None and duree > seuil_duree_s
    details = {k: v for k, v in resultat.items() if k != "resultats"}
    if seuil_duree_s is not None:
        details["sla"] = {"respecte": not hors_sla, "duree_s": round(duree, 2), "seuil_duree_s": seuil_duree_s}
        resultat["sla"] = details["sla"]
    enregistrer_run(chemin_bd, run_id, dag_id, debut, "succes_hors_sla" if hors_sla else "succes", duree,
                    resultat.get("nb_lignes"), details)
    if chemin_bilan:
        ecrire_json_atomique(chemin_bilan, {"run_id": run_id, "dag_id": dag_id, **resultat})
    return resultat