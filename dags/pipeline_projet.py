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
from airflow.task.trigger_rule import TriggerRule

from scripts.base_donnees import (
    CHEMIN_BD_DEFAUT,
    initialiser_base,
    verifier_contenu_tables,
)
from scripts.detection_anomalies import (
    CHEMIN_BILAN_ANOMALIES_DEFAUT,
    CHEMIN_SILVER_ENRICHI_CSV_DEFAUT,
    appliquer_detection_anomalies_sqlite,
    enrichir_et_verifier_vue_sql,
    exporter_silver_enrichi_et_bilan,
)
from scripts.ingestion_api import ingerer_api
from scripts.ingestion_batch import (
    COLONNES_ATTENDUES,
    archiver_depuis_landing,
    calculer_sha256,
    deposer_landing,
    detecter_fichiers_landing,
    lister_sources,
)
from scripts.ingestion_sql import (
    charger_silver_machines_depuis_bronze,
    extraire_et_archiver_referentiel_sql,
)
from scripts.quarantaine import mettre_en_quarantaine
from scripts.transformation_silver import (
    CHEMIN_SILVER_CSV_DEFAUT,
    executer_pipeline_silver,
)
from scripts.validation_donnees import (
    charger_contrat_donnees,
    controler_doublons_inter_fichiers,
    valider_fichier,
)


RACINE_PROJET = Path(__file__).resolve().parent.parent
URL_API_DOCKER = "http://mock-api:5000"
FICHIERS_BATCH_VALIDES = {"releves.csv", "releves.txt", "releves.json"}
CHEMIN_MANIFESTE_SILVER = RACINE_PROJET / "data" / "staging" / "manifeste_valides.json"
CHEMIN_BILAN_QUALITE = RACINE_PROJET / "data" / "output" / "bilan_qualite.json"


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
    def lister_fichiers_bronze_courants(
        resultats_batch: list[dict],
        resume_api: dict,
        bilan_bronze: dict,
    ) -> list[dict]:
        """Identifie les 12 fichiers Bronze issus du traitement courant."""
        assert bilan_bronze["total_archives_brutes"] == 12
        fichiers = []
        for item in list(resultats_batch):
            fichiers.append({
                "nom_fichier": item["nom_fichier"],
                "source": item["format"],
                "chemin_bronze": item["chemin_bronze"],
                "sha256": item["empreinte_sha256"],
            })
        for item in resume_api["archives"]:
            fichiers.append({
                "nom_fichier": item["nom_fichier"],
                "source": "API",
                "chemin_bronze": item["chemin_bronze"],
                "sha256": item["empreinte_sha256"],
            })
        return fichiers

    @task(max_active_tis_per_dagrun=2)
    def valider_fichier_bronze(entree: dict) -> dict:
        """
        Valide individuellement un fichier Bronze contre le contrat de données
        (max 2 instances simultanées). Les erreurs de qualité retournent valide=False ;
        seules les erreurs techniques imprévues font échouer la tâche.
        """
        resultat = valider_fichier(
            chemin_bronze=RACINE_PROJET / entree["chemin_bronze"],
            format_source=entree["source"],
            nom_fichier=entree["nom_fichier"],
            sha256_attendu=entree["sha256"],
            dossier_racine=RACINE_PROJET,
        )
        print(
            f"[QUALITE] {resultat['nom_fichier']} | source={resultat['source']} | "
            f"valide={resultat['valide']} | categorie={resultat['categorie_principale']} | "
            f"releves={resultat['nb_releves']}"
        )
        return resultat

    @task
    def controler_doublons_et_synthese(resultats_validation: list[dict]) -> dict:
        """
        Contrôle de manière déterministe les doublons UDI entre fichiers conformes
        et prépare la synthèse légère pour le Branching.
        """
        synthese = controler_doublons_inter_fichiers(
            list(resultats_validation), dossier_racine=RACINE_PROJET
        )
        print(
            f"[SYNTHESE] valides={len(synthese['valides'])}, "
            f"invalides={len(synthese['invalides'])}, "
            f"releves_acceptes={synthese['nb_releves_acceptes']}, "
            f"doublons_inter_fichiers={synthese['nb_doublons_inter_fichiers']}"
        )
        return synthese

    @task.branch
    def brancher_apres_validation(synthese_validation: dict) -> list[str]:
        """
        Branche vers la préparation Silver et/ou la Quarantaine dans la même
        exécution selon les fichiers valides et invalides détectés.
        """
        branches = []
        if synthese_validation["valides"]:
            branches.append("preparer_manifeste_silver")
        if synthese_validation["invalides"]:
            branches.append("traiter_quarantaine")
        print(f"[BRANCHING] Branches sélectionnées : {branches}")
        return branches

    @task
    def preparer_manifeste_silver(synthese_validation: dict) -> dict:
        """Génère le manifeste léger des fichiers valides prêts pour la Phase 4 (Silver)."""
        contrat = charger_contrat_donnees()
        entrees_manifeste = [
            {
                "nom_fichier": item["nom_fichier"],
                "chemin_bronze": item["chemin_bronze"],
                "source": item["source"],
                "sha256": item["sha256"],
                "nb_releves": item["nb_releves"],
                "version_contrat": item["version_contrat"],
                "statut_validation": "valide",
            }
            for item in synthese_validation["valides"]
        ]
        manifeste = {
            "version_contrat": contrat["version"],
            "date_generation": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "nb_fichiers_valides": len(entrees_manifeste),
            "total_releves": sum(e["nb_releves"] for e in entrees_manifeste),
            "fichiers": entrees_manifeste,
        }
        CHEMIN_MANIFESTE_SILVER.parent.mkdir(parents=True, exist_ok=True)
        CHEMIN_MANIFESTE_SILVER.write_text(
            json.dumps(manifeste, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        print(
            f"[SILVER-PREP] Manifeste généré ({manifeste['nb_fichiers_valides']} fichiers, "
            f"{manifeste['total_releves']} relevés) -> {CHEMIN_MANIFESTE_SILVER}"
        )
        return {
            "chemin_manifeste": "data/staging/manifeste_valides.json",
            "nb_fichiers_valides": manifeste["nb_fichiers_valides"],
            "total_releves": manifeste["total_releves"],
        }

    @task
    def initialiser_base_sqlite(info_manifeste: dict) -> dict:
        """Initialise la base SQLite métier et crée les tables bronze_lectures et silver_lectures."""
        chemin_bd = initialiser_base(CHEMIN_BD_DEFAUT)
        print(f"[SQLITE] Base initialisée : {chemin_bd}")
        return info_manifeste

    @task
    def charger_et_transformer_silver_sqlite(info_manifeste: dict) -> dict:
        """
        Lit exclusivement le manifeste du run courant, charge bronze_lectures et
        silver_lectures dans une transaction SQLite unique et génère releves_silver.csv.
        """
        bilan = executer_pipeline_silver(
            chemin_manifeste=RACINE_PROJET / info_manifeste["chemin_manifeste"],
            dossier_racine=RACINE_PROJET,
        )
        print(
            f"[SILVER-LOAD] lus={bilan['nb_releves_lus']}, "
            f"bronze={bilan['nb_releves_charges_bronze_relationnel']}, "
            f"silver={bilan['nb_releves_charges_silver']}, "
            f"insertions_silver={bilan['insertions_lot_silver']}, "
            f"deja_presents={bilan['deja_presents_silver']}"
        )
        return bilan

    @task
    def verifier_silver(bilan_silver: dict) -> dict:
        """Vérifie la cohérence entre bronze_lectures, silver_lectures et releves_silver.csv."""
        stats = verifier_contenu_tables(CHEMIN_BD_DEFAUT)
        assert stats["nb_bronze_lectures"] == stats["nb_silver_lectures"] == bilan_silver["nb_releves_csv_silver"]
        assert stats["nb_udi_uniques"] == stats["nb_silver_lectures"]
        assert stats["nb_machines_distinctes"] == 20
        assert CHEMIN_SILVER_CSV_DEFAUT.is_file()
        with open(CHEMIN_SILVER_CSV_DEFAUT, "r", encoding="utf-8", newline="") as f_csv:
            nb_lignes_csv = sum(1 for _ in csv.reader(f_csv)) - 1
        assert nb_lignes_csv == stats["nb_silver_lectures"]
        print(
            f"[SILVER-VERIF] bronze={stats['nb_bronze_lectures']}, "
            f"silver={stats['nb_silver_lectures']}, csv={nb_lignes_csv}, "
            f"machines={stats['nb_machines_distinctes']}, pannes={stats['nb_pannes_machine']}"
        )
        return stats

    @task
    def extraire_referentiel_sql(_verif_silver: dict) -> dict:
        """Extrait le référentiel des machines (SQL) et l'archive en Landing + Bronze."""
        info = extraire_et_archiver_referentiel_sql()
        print(
            f"[SQL-ARCHIVE] statut={info['statut_archive']}, "
            f"machines={info['nb_machines']}, sha256={info['empreinte_sha256'][:12]}..."
        )
        return info

    @task
    def charger_referentiel_machines(info_archive_sql: dict) -> dict:
        """Charge le référentiel SQL archivé en Bronze dans la table silver_machines."""
        res = charger_silver_machines_depuis_bronze(info_archive_sql)
        print(
            f"[SQL-CHARGE] total={res['total_silver_machines']}, "
            f"insertions={res['insertions_machines']}, deja_presents={res['deja_presents_machines']}"
        )
        return res

    @task
    def calculer_risques_industriels(_charge_ref: dict) -> dict:
        """Migre silver_lectures (ALTER TABLE) et calcule variables métier + risques."""
        res = appliquer_detection_anomalies_sqlite()
        print(
            f"[ANOMALIES] releves={res['nb_releves_evalues']}, "
            f"colonnes_ajoutees={len(res['colonnes_ajoutees'])}, version={res['version_regles']}"
        )
        return res

    @task
    def enrichir_lectures_sql(_risques: dict) -> dict:
        """Crée/met à jour la vue SQL v_silver_lectures_enrichies et vérifie la couverture."""
        res = enrichir_et_verifier_vue_sql(lever_si_machine_absente=True)
        print(
            f"[ENRICHISSEMENT] vue={res['nb_releves_vue']}, "
            f"machines_ref={res['nb_machines_referencees']}, "
            f"absentes={res['nb_machines_sans_correspondance']}"
        )
        return res

    @task
    def exporter_silver_enrichi(_enrichissement: dict) -> dict:
        """Exporte releves_silver_enrichis.csv et génère bilan_anomalies.json."""
        bilan = exporter_silver_enrichi_et_bilan()
        print(
            f"[EXPORT-ENRICHI] releves={bilan['nb_releves_analyses']}, "
            f"avec_risque={bilan['nb_releves_avec_risque']}, "
            f"sans_risque={bilan['nb_releves_sans_risque']}"
        )
        return bilan

    @task
    def verifier_enrichissement(bilan_anomalies: dict) -> dict:
        """Vérifie l'intégrité des tables Silver, du référentiel, du CSV enrichi et du bilan."""
        stats = verifier_contenu_tables(CHEMIN_BD_DEFAUT)
        assert bilan_anomalies["nb_releves_analyses"] == stats["nb_silver_lectures"]
        assert stats["nb_udi_uniques"] == stats["nb_silver_lectures"]
        assert bilan_anomalies["nb_machines_referencees"] == 20
        assert bilan_anomalies["nb_machines_sans_correspondance"] == 0
        assert CHEMIN_SILVER_CSV_DEFAUT.is_file()
        assert CHEMIN_SILVER_ENRICHI_CSV_DEFAUT.is_file()
        assert CHEMIN_BILAN_ANOMALIES_DEFAUT.is_file()
        with open(CHEMIN_SILVER_ENRICHI_CSV_DEFAUT, "r", encoding="utf-8", newline="") as f_csv:
            nb_lignes_enrichi = sum(1 for _ in csv.reader(f_csv)) - 1
        assert nb_lignes_enrichi == stats["nb_silver_lectures"]
        print(
            f"[SILVER-ENRICHI-VERIF] releves={nb_lignes_enrichi}, "
            f"machines_ref={bilan_anomalies['nb_machines_referencees']}, "
            f"avec_risque={bilan_anomalies['nb_releves_avec_risque']}, "
            f"pannes_hist={bilan_anomalies['nb_observations_panne_machine']}"
        )
        return {
            "nb_releves_enrichis": nb_lignes_enrichi,
            "nb_machines_referencees": bilan_anomalies["nb_machines_referencees"],
            "nb_releves_avec_risque": bilan_anomalies["nb_releves_avec_risque"],
        }

    @task
    def traiter_quarantaine(synthese_validation: dict) -> dict:
        """Copie les fichiers invalides vers data/quarantine/ avec leurs rapports .erreurs.txt."""
        resultats_q = []
        for item in synthese_validation["invalides"]:
            res_q = mettre_en_quarantaine(item, dossier_racine=RACINE_PROJET)
            resultats_q.append(res_q)
            print(
                f"[QUARANTAINE] {res_q['nom_fichier']} | statut={res_q['statut']} | "
                f"categorie={res_q['categorie']} | rapport={res_q['chemin_rapport']}"
            )
        return {
            "nb_fichiers_quarantaine": len(resultats_q),
            "fichiers": resultats_q,
        }

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def bilan_qualite(synthese_validation: dict, **context) -> dict:
        """Produit et enregistre le bilan global de qualité après convergence des branches."""
        ti = context["ti"]
        resume_silver = ti.xcom_pull(task_ids="preparer_manifeste_silver")
        resume_quarantaine = ti.xcom_pull(task_ids="traiter_quarantaine")

        valides = synthese_validation["valides"]
        invalides = synthese_validation["invalides"]
        total_fichiers = len(valides) + len(invalides)

        erreurs_par_categorie: dict[str, int] = {}
        for item in invalides:
            cat = item["categorie_principale"]
            erreurs_par_categorie[cat] = erreurs_par_categorie.get(cat, 0) + 1

        contrat = charger_contrat_donnees()
        taux_conformite = round((len(valides) / total_fichiers) * 100, 2) if total_fichiers else 0.0

        bilan = {
            "version_contrat": contrat["version"],
            "date_bilan": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "nb_fichiers_analyses": total_fichiers,
            "nb_fichiers_valides": len(valides),
            "nb_fichiers_invalides": len(invalides),
            "nb_releves_acceptes": synthese_validation["nb_releves_acceptes"],
            "nb_udi_uniques": synthese_validation["nb_udi_uniques"],
            "nb_doublons_detectes": synthese_validation["nb_doublons_inter_fichiers"],
            "taux_conformite_pct": taux_conformite,
            "erreurs_par_categorie": erreurs_par_categorie,
            "fichiers_acceptes": [v["nom_fichier"] for v in valides],
            "fichiers_quarantaine": [i["nom_fichier"] for i in invalides],
            "manifeste_silver": resume_silver,
            "quarantaine": resume_quarantaine,
        }

        CHEMIN_BILAN_QUALITE.parent.mkdir(parents=True, exist_ok=True)
        CHEMIN_BILAN_QUALITE.write_text(
            json.dumps(bilan, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        print("Bilan global de qualité :", json.dumps(bilan, indent=2, ensure_ascii=False))
        return bilan

    @task
    def fin(bilan_global: dict) -> str:
        """Confirme la réussite de l'ingestion Bronze, de la validation et du routage."""
        message = (
            f"Pipeline Bronze + Qualité + Silver terminé : "
            f"{bilan_global['nb_fichiers_valides']}/{bilan_global['nb_fichiers_analyses']} fichiers valides "
            f"({bilan_global['taux_conformite_pct']} %), "
            f"{bilan_global['nb_releves_acceptes']} relevés acceptés, "
            f"{bilan_global['nb_fichiers_invalides']} fichiers en quarantaine."
        )
        print(message)
        return message

    # Graphe de dépendances Phase 2 + Phase 3 + Phase 4 :
    t_debut = debut()
    t_depot = deposer_sources_landing()
    t_fichiers = attendre_fichiers_landing()
    t_archiver_batch = archiver_batch_unitaire.expand(entree=t_fichiers)
    t_api = ingestion_api()

    t_debut >> [t_depot, t_api]
    t_depot >> t_fichiers

    t_verif = verifier_bronze(t_archiver_batch, t_api)
    t_liste_bronze = lister_fichiers_bronze_courants(t_archiver_batch, t_api, t_verif)
    t_validations = valider_fichier_bronze.expand(entree=t_liste_bronze)
    t_synthese = controler_doublons_et_synthese(t_validations)
    t_branche = brancher_apres_validation(t_synthese)

    t_silver_prep = preparer_manifeste_silver(t_synthese)
    t_init_bd = initialiser_base_sqlite(t_silver_prep)
    t_charge_silver = charger_et_transformer_silver_sqlite(t_init_bd)
    t_verif_silver = verifier_silver(t_charge_silver)

    t_extract_sql = extraire_referentiel_sql(t_verif_silver)
    t_charge_ref = charger_referentiel_machines(t_extract_sql)
    t_calc_risques = calculer_risques_industriels(t_charge_ref)
    t_enrichir_sql = enrichir_lectures_sql(t_calc_risques)
    t_export_enrichi = exporter_silver_enrichi(t_enrichir_sql)
    t_verif_enrichissement = verifier_enrichissement(t_export_enrichi)

    t_quarantaine = traiter_quarantaine(t_synthese)
    t_branche >> [t_silver_prep, t_quarantaine]

    t_bilan = bilan_qualite(t_synthese)
    [t_verif_enrichissement, t_quarantaine] >> t_bilan
    fin(t_bilan)


pipeline_projet()
