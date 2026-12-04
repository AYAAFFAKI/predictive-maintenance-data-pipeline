"""
Phase 2 - Étapes 5, 6 et 7 : DAG principal Airflow `pipeline_projet`.

Flux orchestré :
- Branche Batch : debut -> deposer_sources_landing -> attendre_fichiers_landing (Sensor reschedule)
                  -> archiver_batch_unitaire (.expand(), max 2 simultanées) -> verifier_bronze
- Branche API   : debut -> ingestion_api -> verifier_bronze
- Finalisation  : verifier_bronze -> fin
"""

import csv
import json
from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import PokeReturnValue, dag, task

from scripts.ingestion_api import ingerer_api
from scripts.ingestion_batch import (
    COLONNES_ATTENDUES,
    archiver_depuis_landing,
    calculer_sha256,
    deposer_landing,
    detecter_fichiers_landing,
    lister_sources,
)


RACINE_PROJET = Path(__file__).resolve().parent.parent
URL_API_DOCKER = "http://mock-api:5000"
FICHIERS_BATCH_VALIDES = {"releves.csv", "releves.txt", "releves.json"}


@dag(
    dag_id="pipeline_projet",
    description="Pipeline de surveillance des machines industrielles",
    schedule=None,
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["maintenance", "data-engineering", "bronze"],
)
def pipeline_projet():
    """Définition du DAG principal d'ingestion Landing -> Bronze."""

    @task
    def debut() -> dict:
        """Initialisation logique de l'exécution du pipeline."""
        horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")
        print(f"Démarrage du pipeline principal Bronze à {horodatage}")
        return {"demarrage_utc": horodatage, "statut": "ok"}

    @task
    def deposer_sources_landing() -> dict:
        """
        Dépose les 9 fichiers Batch autorisés de data/source/ vers data/landing/batch/
        sans les archiver deux fois et en conservant leur date initiale de réception.
        """
        sources = lister_sources()
        statuts = {}
        for chemin_source in sources:
            info = deposer_landing(chemin_source)
            statuts[chemin_source.name] = info["statut_landing"]
            print(
                f"[LANDING] {chemin_source.name} | statut={info['statut_landing']} | "
                f"sha256={info['sha256'][:12]}..."
            )
        return {"nb_fichiers": len(sources), "statuts": statuts}

    @task.sensor(poke_interval=5, timeout=120, mode="reschedule")
    def attendre_fichiers_landing() -> PokeReturnValue:
        """
        Sensor Airflow en mode reschedule : attend que les 9 fichiers Batch attendus
        soient prêts dans Landing (en excluant métadonnées, temporaires, registres,
        démonstration et anciens fichiers obsolètes) et retourne la liste légère à mapper.
        """
        etat = detecter_fichiers_landing(dossier_racine=RACINE_PROJET)
        print(
            f"[SENSOR] Landing Batch : {etat['nb_trouves']}/{etat['nb_attendus']} fichiers "
            f"(nouveaux={etat['nb_nouveaux']}, deja_archives={etat['nb_deja_archives']})"
        )
        if not etat["pret"]:
            return PokeReturnValue(is_done=False)
        return PokeReturnValue(is_done=True, xcom_value=etat["fichiers"])

    @task(max_active_tis_per_dagrun=2)
    def archiver_batch_unitaire(entree: dict) -> dict:
        """
        Tâche mappée dynamiquement (1 instance par fichier, max 2 simultanées) :
        archive un fichier depuis Landing vers Bronze avec ses métadonnées.
        Lève une exception en cas d'erreur technique (lever_si_erreur=True).
        """
        resultat = archiver_depuis_landing(
            chemin_source=RACINE_PROJET / entree["chemin_source"],
            chemin_landing=RACINE_PROJET / entree["chemin_landing"],
            dossier_racine=RACINE_PROJET,
            lever_si_erreur=True,
        )
        print(
            f"[BATCH-MAP] {resultat['nom_fichier']} | statut={resultat['statut']} | "
            f"bronze={resultat['chemin_bronze']} | sha256={resultat['empreinte_sha256']}"
        )
        return resultat

    @task
    def ingestion_api() -> dict:
        """
        Récupère et archive les 3 pages JSON depuis http://mock-api:5000
        via scripts/ingestion_api.py et retourne un résumé XCom léger.
        """
        resultats = ingerer_api(base_url=URL_API_DOCKER)
        erreurs = [r for r in resultats if r["statut"] == "erreur"]

        for r in resultats:
            print(
                f"[API] {r['nom_fichier']} | HTTP={r['code_http']} | "
                f"statut={r['statut']} | releves={r['nb_releves']} | "
                f"bronze={r['chemin_bronze']}"
            )

        if erreurs:
            details = "; ".join(f"{e['nom_fichier']}: {e['erreur']}" for e in erreurs)
            raise RuntimeError(f"Échec technique lors de l'ingestion API : {details}")

        return {
            "nb_fichiers": len(resultats),
            "nb_erreurs": 0,
            "statuts": {r["nom_fichier"]: r["statut"] for r in resultats},
            "archives": [
                {
                    "nom_fichier": r["nom_fichier"],
                    "numero_page": r["numero_page"],
                    "statut": r["statut"],
                    "nb_releves": r["nb_releves"],
                    "chemin_bronze": r["chemin_bronze"],
                    "chemin_metadonnees": r["chemin_metadonnees"],
                    "empreinte_sha256": r["empreinte_sha256"],
                    "taille_octets": r["taille_octets"],
                }
                for r in resultats
            ],
        }

    @task
    def verifier_bronze(resultats_batch: list[dict], resume_api: dict) -> dict:
        """
        Contrôle uniquement les 12 archives référencées (9 instances mappées Batch +
        3 archives API) : métadonnées, SHA-256, 6 fichiers invalides préservés et
        10 000 relevés valides (UDI 1 à 10000, 16 colonnes/clés, 0 chevauchement).
        """
        archives_batch = list(resultats_batch)
        archives_api = resume_api["archives"]

        assert len(archives_batch) == 9, f"9 archives Batch attendues, trouvé {len(archives_batch)}"
        assert len(archives_api) == 3, f"3 archives API attendues, trouvé {len(archives_api)}"

        colonnes_attendues = list(COLONNES_ATTENDUES)
        comptage_sources = {"CSV": 0, "TXT": 0, "JSON": 0, "API": 0}
        udis_par_source = []
        nb_invalides_preserves = 0

        # 1) Vérification des 9 archives Batch issues du Dynamic Task Mapping
        for item in archives_batch:
            chemin_brz = RACINE_PROJET / item["chemin_bronze"]
            chemin_meta = RACINE_PROJET / item["chemin_metadonnees"]
            assert chemin_brz.is_file(), f"Archive Batch introuvable : {chemin_brz}"
            assert chemin_meta.is_file(), f"Métadonnées Batch introuvables : {chemin_meta}"
            assert calculer_sha256(chemin_brz) == item["empreinte_sha256"]

            nom = item["nom_fichier"]
            if nom not in FICHIERS_BATCH_VALIDES:
                # Les 6 fichiers invalides ne sont pas parsés à ce stade
                nb_invalides_preserves += 1
                continue

            if item["format"] == "CSV":
                with open(chemin_brz, "r", encoding="utf-8", newline="") as f:
                    lecteur = csv.DictReader(f, delimiter=",")
                    assert list(lecteur.fieldnames or []) == colonnes_attendues
                    udis = {int(row["UDI"]) for row in lecteur}
                assert len(udis) == 4000
                comptage_sources["CSV"] = len(udis)
                udis_par_source.append(udis)
            elif item["format"] == "TXT":
                with open(chemin_brz, "r", encoding="utf-8", newline="") as f:
                    lecteur = csv.DictReader(f, delimiter="|")
                    assert list(lecteur.fieldnames or []) == colonnes_attendues
                    udis = {int(row["UDI"]) for row in lecteur}
                assert len(udis) == 2000
                comptage_sources["TXT"] = len(udis)
                udis_par_source.append(udis)
            elif item["format"] == "JSON":
                with open(chemin_brz, "r", encoding="utf-8") as f:
                    objets = json.load(f)
                assert isinstance(objets, list) and len(objets) == 2000
                for idx, obj in enumerate(objets):
                    assert list(obj.keys()) == colonnes_attendues, f"Clés JSON invalides à {idx}"
                udis = {int(obj["UDI"]) for obj in objets}
                assert len(udis) == 2000
                comptage_sources["JSON"] = len(udis)
                udis_par_source.append(udis)

        # 2) Vérification des 3 archives API référencées
        for item in archives_api:
            chemin_brz = RACINE_PROJET / item["chemin_bronze"]
            chemin_meta = RACINE_PROJET / item["chemin_metadonnees"]
            assert chemin_brz.is_file(), f"Archive API introuvable : {chemin_brz}"
            assert chemin_meta.is_file(), f"Métadonnées API introuvables : {chemin_meta}"
            assert calculer_sha256(chemin_brz) == item["empreinte_sha256"]

            with open(chemin_brz, "r", encoding="utf-8") as f:
                objets = json.load(f)
            assert isinstance(objets, list)
            for idx, obj in enumerate(objets):
                assert list(obj.keys()) == colonnes_attendues, f"Clés API invalides à {idx}"
            udis = {int(obj["UDI"]) for obj in objets}
            assert len(udis) == len(objets)
            comptage_sources["API"] += len(udis)
            udis_par_source.append(udis)

        # 3) Vérification globale des 10 000 relevés valides (UDI 1..10000 sans chevauchement)
        total_valides = sum(comptage_sources.values())
        udis_tous = set().union(*udis_par_source)
        assert nb_invalides_preserves == 6, f"6 fichiers invalides attendus, trouvé {nb_invalides_preserves}"
        assert total_valides == 10000, f"10 000 relevés attendus, trouvé {total_valides}"
        assert len(udis_tous) == 10000, f"Chevauchement détecté : {len(udis_tous)} UDI uniques"
        assert udis_tous == set(range(1, 10001)), "Les UDI ne couvrent pas exactement 1 à 10000"

        bilan = {
            "archives_batch": len(archives_batch),
            "archives_api": len(archives_api),
            "total_archives_brutes": len(archives_batch) + len(archives_api),
            "metadonnees_bronze": len(archives_batch) + len(archives_api),
            "releves_csv": comptage_sources["CSV"],
            "releves_txt": comptage_sources["TXT"],
            "releves_json_batch": comptage_sources["JSON"],
            "releves_api": comptage_sources["API"],
            "total_releves_valides": total_valides,
            "udi_uniques": len(udis_tous),
            "chevauchements": 0,
            "colonnes_ou_cles": len(colonnes_attendues),
            "fichiers_invalides_preserves": nb_invalides_preserves,
        }
        print("Bilan global Bronze validé :", json.dumps(bilan, indent=2))
        return bilan

    @task
    def fin(bilan_bronze: dict) -> str:
        """Confirme la réussite de l'ingestion multisource et de la vérification Bronze."""
        message = (
            f"Pipeline Bronze terminé : {bilan_bronze['total_archives_brutes']} archives, "
            f"{bilan_bronze['total_releves_valides']} relevés valides, "
            f"{bilan_bronze['fichiers_invalides_preserves']} fichiers invalides préservés."
        )
        print(message)
        return message

    # Graphe de dépendances :
    # debut -> [deposer_sources_landing -> attendre_fichiers_landing -> archiver_batch_unitaire.expand(), ingestion_api] -> verifier_bronze -> fin
    t_debut = debut()
    t_depot = deposer_sources_landing()
    t_fichiers = attendre_fichiers_landing()
    t_archiver_batch = archiver_batch_unitaire.expand(entree=t_fichiers)
    t_api = ingestion_api()

    t_debut >> [t_depot, t_api]
    t_depot >> t_fichiers

    t_verif = verifier_bronze(t_archiver_batch, t_api)
    fin(t_verif)


pipeline_projet()
