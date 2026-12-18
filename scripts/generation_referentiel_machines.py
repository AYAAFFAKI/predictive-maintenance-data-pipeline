"""
Phase 4 - Étape 3 : Création de la source SQL indépendante `referentiel_machines.db`.

Ce script génère de façon reproductible une base SQLite source contenant les
20 machines industrielles simulées (M001 à M020) pour démontrer une véritable
extraction SQL vers Landing/Bronze puis vers la table `silver_machines`.

Note : Les informations descriptives (nom, atelier, emplacement, date de mise
en service) sont simulées pour ce projet universitaire.
"""

import sqlite3
from datetime import date, timedelta
from pathlib import Path


RACINE_PROJET = Path(__file__).resolve().parent.parent
CHEMIN_REFERENTIEL_DB_DEFAUT = RACINE_PROJET / "data" / "source" / "referentiel_machines.db"

ATELIERS_SIMULES = (
    "Atelier Usinage Nord",
    "Atelier Usinage Sud",
    "Atelier Assemblage",
    "Atelier Finition",
)


def generer_donnees_machines(nb_machines: int = 20) -> list[tuple[str, str, str, str, str]]:
    """
    Génère de façon déterministe et reproductible les enregistrements simulés
    des 20 machines (M001 à M020) sans association arbitraire à un type L/M/H.
    """
    date_base = date(2020, 1, 15)
    lignes = []
    for numero in range(1, nb_machines + 1):
        machine_id = f"M{numero:03d}"
        nom_machine = f"Machine Industrielle {machine_id}"
        atelier = ATELIERS_SIMULES[(numero - 1) % len(ATELIERS_SIMULES)]
        numero_ligne = ((numero - 1) // 5) + 1
        numero_poste = ((numero - 1) % 5) + 1
        emplacement = f"Ligne {numero_ligne} - Poste {numero_poste:02d}"
        date_mise_service = (date_base + timedelta(days=(numero - 1) * 35)).isoformat()
        lignes.append((machine_id, nom_machine, atelier, emplacement, date_mise_service))
    return lignes


def creer_referentiel_machines(
    chemin_db: Path | str = CHEMIN_REFERENTIEL_DB_DEFAUT,
    nb_machines: int = 20,
) -> dict:
    """Crée et alimente de manière idempotente la base source `referentiel_machines.db`."""
    chemin_db = Path(chemin_db)
    chemin_db.parent.mkdir(parents=True, exist_ok=True)

    lignes = generer_donnees_machines(nb_machines=nb_machines)
    sql_create = """
    CREATE TABLE IF NOT EXISTS referentiel_machines (
        machine_id TEXT PRIMARY KEY,
        nom_machine TEXT NOT NULL,
        atelier TEXT NOT NULL,
        emplacement TEXT NOT NULL,
        date_mise_service TEXT NOT NULL
    );
    """

    connexion = sqlite3.connect(str(chemin_db), timeout=30.0)
    try:
        with connexion:
            connexion.execute(sql_create)
            existants = {
                row[0]: tuple(row)
                for row in connexion.execute(
                    "SELECT machine_id, nom_machine, atelier, emplacement, date_mise_service "
                    "FROM referentiel_machines"
                ).fetchall()
            }
            a_inserer = []
            for ligne in lignes:
                mid = ligne[0]
                if mid in existants:
                    if existants[mid] != ligne:
                        raise ValueError(
                            f"Conflit dans referentiel_machines pour {mid} : "
                            f"données différentes."
                        )
                else:
                    a_inserer.append(ligne)

            if a_inserer:
                connexion.executemany(
                    "INSERT INTO referentiel_machines "
                    "(machine_id, nom_machine, atelier, emplacement, date_mise_service) "
                    "VALUES (?, ?, ?, ?, ?)",
                    a_inserer,
                )

        total = connexion.execute("SELECT COUNT(*) FROM referentiel_machines").fetchone()[0]
    finally:
        connexion.close()

    return {
        "chemin_db": str(chemin_db),
        "nb_machines": int(total),
        "nouvelles_insertions": len(a_inserer),
    }


if __name__ == "__main__":
    res = creer_referentiel_machines()
    print(f"Référentiel SQL prêt : {res['chemin_db']} ({res['nb_machines']} machines, "
          f"{res['nouvelles_insertions']} nouvelles insertions)")
