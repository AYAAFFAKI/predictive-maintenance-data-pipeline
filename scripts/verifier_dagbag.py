"""
DataOps - Phase 7 : vérification du DagBag (aucune erreur d'import, aucun cycle).

À exécuter dans un conteneur Airflow (la bibliothèque `airflow` n'est pas installée sur le poste) :

    docker compose exec -T airflow-worker python /opt/airflow/scripts/verifier_dagbag.py

Code de sortie : 0 si tous les DAGs se chargent correctement, 1 sinon (utilisable en CI).
Les cycles de dépendances sont signalés par Airflow dans `import_errors`, donc couverts par le même contrôle.
"""

import sys

try:
    from airflow.dag_processing.dagbag import DagBag  # Airflow 3
except ImportError:  # pragma: no cover - ancien chemin d'import
    from airflow.models.dagbag import DagBag

DOSSIER_DAGS = "/opt/airflow/dags"


def verifier_dagbag(dossier_dags: str = DOSSIER_DAGS) -> dict:
    """Charge tous les DAGs du dossier et retourne le bilan du chargement."""
    sac = DagBag(dag_folder=dossier_dags)
    return {
        "dags": sorted(sac.dags),
        "nb_dags": len(sac.dags),
        "erreurs_import": dict(sac.import_errors),
    }


def main() -> int:
    bilan = verifier_dagbag()
    print(f"DAGs charges ({bilan['nb_dags']}) : {', '.join(bilan['dags'])}")

    if bilan["erreurs_import"]:
        print(f"ECHEC : {len(bilan['erreurs_import'])} erreur(s) d'import ou de cycle")
        for fichier, erreur in bilan["erreurs_import"].items():
            print(f"--- {fichier}\n{erreur}")
        return 1
    if bilan["nb_dags"] == 0:
        print("ECHEC : aucun DAG trouve (dossier vide ou mal monte)")
        return 1

    print("OK : aucune erreur d'import, aucun cycle")
    return 0


if __name__ == "__main__":
    sys.exit(main())