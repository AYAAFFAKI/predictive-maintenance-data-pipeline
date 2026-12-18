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
    fermer_connexion,
    ouvrir_connexion,
    verifier_contenu_tables,
)
from scripts.chargement_incremental import (
    CHEMIN_BILAN_INCREMENTAL_DEFAUT,
    calculer_watermark_reel,
    exporter_silver_et_bilan_incremental,
    identifier_fichiers_a_charger,
    lire_ou_initialiser_etat_pipeline,
    charger_lot_incremental_sqlite,
)
from scripts.detection_anomalies import (
    CHEMIN_BILAN_ANOMALIES_DEFAUT,
    CHEMIN_SILVER_ENRICHI_CSV_DEFAUT,
    enrichir_et_verifier_vue_sql,
)
from scripts.observabilite_airflow import ajouter_observabilite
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
from scripts.production_gold import (
    CHEMIN_BILAN_GOLD_DEFAUT,
    DOSSIER_GOLD_DEFAUT,
    exporter_tables_gold,
    produire_alertes_gold as executer_alertes_gold,
    produire_indicateurs_gold as executer_indicateurs_gold,
    produire_qualite_gold as executer_qualite_gold,
)
from scripts.quarantaine import mettre_en_quarantaine
from scripts.transformation_silver import CHEMIN_SILVER_CSV_DEFAUT
from scripts.validation_donnees import (
    charger_contrat_donnees,
    controler_doublons_inter_fichiers,
    valider_fichier,
)


RACINE_PROJET = Path(__file__).resolve().parent.parent
URL_API_DOCKER = "http://mock-api:5000"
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
        Contrôle dynamiquement toutes les archives Batch et API du lot courant :
        présence du fichier brut, métadonnées JSON associées, empreinte SHA-256 et
        intégrité structurelle des réponses API (sans coder en dur 9 fichiers ou 10 000 UDI).
        """
        archives_batch = list(resultats_batch)
        archives_api = resume_api["archives"]

        assert len(archives_batch) >= 1, "Aucune archive Batch reçue."
        assert len(archives_api) >= 1, "Aucune archive API reçue."

        colonnes_attendues = list(COLONNES_ATTENDUES)
        nb_releves_api = 0
        udis_api = set()

        for item in archives_batch:
            chemin_brz = RACINE_PROJET / item["chemin_bronze"]
            chemin_meta = RACINE_PROJET / item["chemin_metadonnees"]
            assert chemin_brz.is_file(), f"Archive Batch introuvable : {chemin_brz}"
            assert chemin_meta.is_file(), f"Métadonnées Batch introuvables : {chemin_meta}"
            sha_reel = calculer_sha256(chemin_brz)
            assert sha_reel == item["empreinte_sha256"]
            meta = json.loads(chemin_meta.read_text(encoding="utf-8"))
            assert meta["empreinte_sha256"] == sha_reel
            assert meta["nom_fichier"] == item["nom_fichier"]

        for item in archives_api:
            chemin_brz = RACINE_PROJET / item["chemin_bronze"]
            chemin_meta = RACINE_PROJET / item["chemin_metadonnees"]
            assert chemin_brz.is_file(), f"Archive API introuvable : {chemin_brz}"
            assert chemin_meta.is_file(), f"Métadonnées API introuvables : {chemin_meta}"
            sha_reel = calculer_sha256(chemin_brz)
            assert sha_reel == item["empreinte_sha256"]
            meta = json.loads(chemin_meta.read_text(encoding="utf-8"))
            assert meta["empreinte_sha256"] == sha_reel

            with open(chemin_brz, "r", encoding="utf-8") as f:
                objets = json.load(f)
            assert isinstance(objets, list)
            for idx, obj in enumerate(objets):
                assert list(obj.keys()) == colonnes_attendues, f"Clés API invalides à {idx}"
                udis_api.add(int(obj["UDI"]))
            nb_releves_api += len(objets)

        assert len(udis_api) == nb_releves_api, "Doublon UDI détecté dans les archives API."

        bilan = {
            "archives_batch": len(archives_batch),
            "archives_api": len(archives_api),
            "total_archives_brutes": len(archives_batch) + len(archives_api),
            "metadonnees_bronze": len(archives_batch) + len(archives_api),
            "releves_api": nb_releves_api,
            "colonnes_ou_cles": len(colonnes_attendues),
        }
        print("Bilan global Bronze validé :", json.dumps(bilan, indent=2))
        return bilan

    @task
    def lister_fichiers_bronze_courants(
        resultats_batch: list[dict],
        resume_api: dict,
        bilan_bronze: dict,
    ) -> list[dict]:
        """Identifie dynamiquement l'ensemble des fichiers Bronze du traitement courant."""
        assert bilan_bronze["total_archives_brutes"] >= 1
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
    def lire_etat_pipeline(info_manifeste: dict, **context) -> dict:
        """
        Initialise le schéma Bloc 6 (non destructif) et lit ou initialise l'état
        persistant (`etat_pipeline`, `registre_fichiers_charges`) depuis SQLite.
        """
        etat = lire_ou_initialiser_etat_pipeline(
            chemin_bd=CHEMIN_BD_DEFAUT,
            chemin_manifeste=RACINE_PROJET / info_manifeste["chemin_manifeste"],
            dossier_racine=RACINE_PROJET,
            run_id=context.get("run_id"),
        )
        print(
            f"[ETAT] init={etat['etat_initialise_sur_cet_appel']}, "
            f"watermark=({etat['watermark_date_mesure']}, udi={etat['watermark_udi']}), "
            f"total_sqlite={etat['nb_total_releves']}"
        )
        return {
            "chemin_manifeste": info_manifeste["chemin_manifeste"],
            "watermark_date_mesure": etat["watermark_date_mesure"],
            "watermark_udi": etat["watermark_udi"],
            "nb_total_releves": etat["nb_total_releves"],
        }

    @task
    def identifier_donnees_nouvelles(info_etat: dict) -> dict:
        """
        Compare exclusivement le manifeste du run courant avec `registre_fichiers_charges`
        pour distinguer les fichiers nouveaux, modifiés et déjà chargés.
        """
        plan = identifier_fichiers_a_charger(
            chemin_manifeste=RACINE_PROJET / info_etat["chemin_manifeste"],
            chemin_bd=CHEMIN_BD_DEFAUT,
            dossier_racine=RACINE_PROJET,
        )
        print(
            f"[INCREMENTAL-IDENT] examines={plan['nb_fichiers_examines']}, "
            f"nouveaux={plan['nb_fichiers_nouveaux']}, "
            f"modifies={plan['nb_fichiers_modifies']}, "
            f"deja_charges={plan['nb_fichiers_deja_charges']}"
        )
        return plan

    @task
    def charger_incremental_sqlite(plan_chargement: dict, **context) -> dict:
        """
        Charge le lot incrémental dans une transaction SQLite unique :
        UPSERT ON CONFLICT(udi), calcul ciblé des risques, mise à jour du registre
        et progression monotone du Watermark `(date_mesure, udi)`.
        """
        resume = charger_lot_incremental_sqlite(
            plan_chargement=plan_chargement,
            chemin_bd=CHEMIN_BD_DEFAUT,
            dossier_racine=RACINE_PROJET,
            run_id=context.get("run_id"),
        )
        print(
            f"[INCREMENTAL-LOAD] statut={resume['statut_traitement']}, "
            f"lus={resume['nb_releves_lus']}, inseres={resume['nb_releves_inseres']}, "
            f"maj={resume['nb_releves_mis_a_jour']}, "
            f"ignores={resume['nb_releves_identiques_ignores']}, "
            f"tardives={resume['nb_releves_arrives_en_retard']}, "
            f"watermark_apres={resume['watermark_apres']}"
        )
        return resume

    @task
    def extraire_referentiel_sql(_resume_inc: dict) -> dict:
        """Extrait le référentiel des machines (SQL) et l'archive en Landing + Bronze."""
        info = extraire_et_archiver_referentiel_sql()
        print(
            f"[SQL-ARCHIVE] statut={info['statut_archive']}, "
            f"machines={info['nb_machines']}, sha256={info['empreinte_sha256'][:12]}..."
        )
        return info

    @task
    def charger_referentiel_machines(info_archive_sql: dict, **context) -> dict:
        """Charge le référentiel SQL en Bronze dans `silver_machines` via UPSERT."""
        res = charger_silver_machines_depuis_bronze(
            info_archive_sql,
            run_id=context.get("run_id"),
        )
        print(
            f"[SQL-CHARGE] total={res['total_silver_machines']}, "
            f"insertions={res['insertions_machines']}, "
            f"maj={res['mises_a_jour_machines']}, deja_presents={res['deja_presents_machines']}"
        )
        return res

    @task
    def enrichir_lectures_sql(_charge_ref: dict) -> dict:
        """Crée/met à jour la vue SQL v_silver_lectures_enrichies et vérifie la couverture."""
        res = enrichir_et_verifier_vue_sql(lever_si_machine_absente=True)
        print(
            f"[ENRICHISSEMENT] vue={res['nb_releves_vue']}, "
            f"machines_ref={res['nb_machines_referencees']}, "
            f"absentes={res['nb_machines_sans_correspondance']}"
        )
        return res

    @task
    def exporter_silver_et_anomalies(_enrichissement: dict, **context) -> dict:
        """
        Régénère de manière atomique et complète les exports Silver/Anomalies si
        nécessaire (y compris après un échec d'export antérieur) et écrit `bilan_incremental.json`.
        """
        ti = context["ti"]
        resume_inc = ti.xcom_pull(task_ids="charger_incremental_sqlite")
        res_machines = ti.xcom_pull(task_ids="charger_referentiel_machines") or {}
        modifs_machines = int(res_machines.get("insertions_machines", 0)) + int(
            res_machines.get("mises_a_jour_machines", 0)
        )
        bilan = exporter_silver_et_bilan_incremental(
            resume_chargement=resume_inc,
            chemin_bd=CHEMIN_BD_DEFAUT,
            dossier_racine=RACINE_PROJET,
            modifications_machines=modifs_machines,
        )
        print(
            f"[EXPORT-INC] statut={bilan['statut_traitement']}, "
            f"total_silver={bilan['totaux_base_sqlite']['nb_silver_lectures']}, "
            f"regeneres={bilan['exports_regeneres']}"
        )
        return bilan

    @task
    def verifier_etat_incremental(bilan_incremental: dict) -> dict:
        """
        Vérifie la cohérence complète entre SQLite (`bronze_lectures`, `silver_lectures`,
        `silver_machines`, `v_silver_lectures_enrichies`, `etat_pipeline`,
        `registre_fichiers_charges`), les CSV complets et `bilan_incremental.json`.
        """
        stats = verifier_contenu_tables(CHEMIN_BD_DEFAUT)
        totaux = bilan_incremental["totaux_base_sqlite"]
        assert stats["nb_bronze_lectures"] == stats["nb_silver_lectures"]
        assert stats["nb_udi_uniques"] == stats["nb_silver_lectures"]
        assert stats["nb_silver_lectures"] == totaux["nb_silver_lectures"] >= 1
        assert totaux["nb_v_silver_enrichies"] == stats["nb_silver_lectures"]
        assert totaux["nb_silver_machines"] >= 20

        connexion = ouvrir_connexion(CHEMIN_BD_DEFAUT)
        try:
            wm_reel = calculer_watermark_reel(connexion)
            etat = connexion.execute(
                "SELECT watermark_date_mesure, watermark_udi, nb_total_releves "
                "FROM etat_pipeline WHERE flux_id = 'silver_lectures'"
            ).fetchone()
            assert etat is not None
            assert (etat["watermark_date_mesure"], int(etat["watermark_udi"])) == wm_reel
            assert int(etat["nb_total_releves"]) == stats["nb_silver_lectures"]
            assert bilan_incremental["watermark_apres"]["date_mesure"] == wm_reel[0]
            assert int(bilan_incremental["watermark_apres"]["udi"]) == wm_reel[1]
        finally:
            fermer_connexion(connexion)

        for chemin_requis in (
            CHEMIN_SILVER_CSV_DEFAUT,
            CHEMIN_SILVER_ENRICHI_CSV_DEFAUT,
            CHEMIN_BILAN_ANOMALIES_DEFAUT,
            CHEMIN_BILAN_INCREMENTAL_DEFAUT,
        ):
            assert chemin_requis.is_file(), f"Export manquant : {chemin_requis}"

        with open(CHEMIN_SILVER_CSV_DEFAUT, "r", encoding="utf-8", newline="") as f_csv:
            assert sum(1 for _ in csv.reader(f_csv)) - 1 == stats["nb_silver_lectures"]
        with open(CHEMIN_SILVER_ENRICHI_CSV_DEFAUT, "r", encoding="utf-8", newline="") as f_enr:
            assert sum(1 for _ in csv.reader(f_enr)) - 1 == stats["nb_silver_lectures"]

        print(
            f"[INCREMENTAL-VERIF] silver={stats['nb_silver_lectures']}, "
            f"machines={totaux['nb_silver_machines']}, watermark={wm_reel}"
        )
        return {
            "nb_silver_lectures": stats["nb_silver_lectures"],
            "watermark_date_mesure": wm_reel[0],
            "watermark_udi": wm_reel[1],
        }

    @task
    def produire_indicateurs_gold(_verif_inc: dict) -> dict:
        """Calcule les tables d'agrégation SQL `gold_sante_par_type` et `gold_stats_journalieres`."""
        res = executer_indicateurs_gold(chemin_bd=CHEMIN_BD_DEFAUT)
        print(
            f"[GOLD-INDICATEURS] variantes={res['nb_variantes']}, "
            f"jours={res['nb_jours_agreges']}, total={res['total_releves']}, "
            f"a_surveiller={res['nb_releves_a_surveiller']} ({res['taux_global_risque_pct']} %)"
        )
        return res

    @task
    def produire_alertes_gold(_ind_gold: dict) -> dict:
        """Crée et actualise par UPSERT la table `gold_alertes` (ACTIVE / RESOLUE)."""
        res = executer_alertes_gold(chemin_bd=CHEMIN_BD_DEFAUT)
        print(
            f"[GOLD-ALERTES] actives={res['nb_alertes_actives']}, "
            f"resolues={res['nb_alertes_resolues']}, "
            f"resolues_lot={res['nb_alertes_resolues_lot']}"
        )
        return res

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
    def produire_qualite_gold(bilan_global: dict, **context) -> dict:
        """Enregistre l'indicateur de qualité du run courant dans `gold_qualite`."""
        ti = context["ti"]
        resume_inc = ti.xcom_pull(task_ids="charger_incremental_sqlite")
        ligne = executer_qualite_gold(
            bilan_qualite=bilan_global,
            resume_incremental=resume_inc,
            run_id=context.get("run_id"),
            chemin_bd=CHEMIN_BD_DEFAUT,
        )
        print(
            f"[GOLD-QUALITE] run_id={ligne['run_id']}, "
            f"conformite_fichiers={ligne['taux_conformite_fichiers_pct']} %, "
            f"acceptes={ligne['nb_releves_acceptes']}, "
            f"inseres={ligne['nb_releves_inseres']}"
        )
        return ligne

    @task
    def exporter_gold(_ligne_qualite: dict, **context) -> dict:
        """Exporte atomiquement les 4 CSV Gold et génère `data/output/bilan_gold.json`."""
        ti = context["ti"]
        bilan_global = ti.xcom_pull(task_ids="bilan_qualite")
        resume_inc = ti.xcom_pull(task_ids="charger_incremental_sqlite")
        bilan_gold = exporter_tables_gold(
            bilan_qualite=bilan_global,
            resume_incremental=resume_inc,
            run_id=context.get("run_id"),
            chemin_bd=CHEMIN_BD_DEFAUT,
            dossier_gold=DOSSIER_GOLD_DEFAUT,
            chemin_bilan_gold=CHEMIN_BILAN_GOLD_DEFAUT,
        )
        print(
            f"[GOLD-EXPORT] alertes_actives={bilan_gold['nb_alertes_actives']}, "
            f"jours={bilan_gold['nb_jours_agreges']}, "
            f"bilan={CHEMIN_BILAN_GOLD_DEFAUT}"
        )
        return bilan_gold

    @task
    def verifier_gold(bilan_gold: dict, **context) -> dict:
        """Vérifie la cohérence des 4 tables Gold SQLite, des 4 CSV et de `bilan_gold.json`."""
        ti = context["ti"]
        alertes_res = ti.xcom_pull(task_ids="produire_alertes_gold")
        run_id = bilan_gold["run_id"]
        assert CHEMIN_BILAN_GOLD_DEFAUT.is_file()

        connexion = ouvrir_connexion(CHEMIN_BD_DEFAUT)
        try:
            nb_q = int(
                connexion.execute(
                    "SELECT COUNT(*) FROM gold_qualite WHERE run_id = ?", (run_id,)
                ).fetchone()[0]
            )
            assert nb_q == 1, f"Ligne gold_qualite absente ou dupliquée pour {run_id}"
            total_q = int(connexion.execute("SELECT COUNT(*) FROM gold_qualite").fetchone()[0])

            with open(DOSSIER_GOLD_DEFAUT / "qualite.csv", "r", encoding="utf-8", newline="") as f_q:
                assert sum(1 for _ in csv.reader(f_q)) - 1 == total_q

            if alertes_res is not None:
                stats = verifier_contenu_tables(CHEMIN_BD_DEFAUT)
                wm_reel = calculer_watermark_reel(connexion)
                etat = connexion.execute(
                    "SELECT watermark_date_mesure, watermark_udi FROM etat_pipeline "
                    "WHERE flux_id = 'silver_lectures'"
                ).fetchone()
                assert (etat["watermark_date_mesure"], int(etat["watermark_udi"])) == wm_reel

                s_type = int(
                    connexion.execute("SELECT COALESCE(SUM(nb_releves), 0) FROM gold_sante_par_type").fetchone()[0]
                )
                s_jour = int(
                    connexion.execute("SELECT COALESCE(SUM(nb_releves), 0) FROM gold_stats_journalieres").fetchone()[0]
                )
                assert s_type == s_jour == stats["nb_silver_lectures"]

                nb_type = int(connexion.execute("SELECT COUNT(*) FROM gold_sante_par_type").fetchone()[0])
                nb_jour = int(connexion.execute("SELECT COUNT(*) FROM gold_stats_journalieres").fetchone()[0])
                nb_alt = int(connexion.execute("SELECT COUNT(*) FROM gold_alertes").fetchone()[0])

                for nom_csv, attendu in (
                    ("sante_par_type.csv", nb_type),
                    ("alertes.csv", nb_alt),
                    ("stats_journalieres.csv", nb_jour),
                ):
                    chemin_csv = DOSSIER_GOLD_DEFAUT / nom_csv
                    assert chemin_csv.is_file(), f"CSV Gold manquant : {chemin_csv}"
                    with open(chemin_csv, "r", encoding="utf-8", newline="") as f_c:
                        assert sum(1 for _ in csv.reader(f_c)) - 1 == attendu
        finally:
            fermer_connexion(connexion)

        print(
            f"[GOLD-VERIF] run_id={run_id}, silver={bilan_gold['nb_releves_silver']}, "
            f"alertes_actives={bilan_gold['nb_alertes_actives']}, jours={bilan_gold['nb_jours_agreges']}"
        )
        return {
            "run_id": run_id,
            "nb_alertes_actives": bilan_gold["nb_alertes_actives"],
            "nb_jours_agreges": bilan_gold["nb_jours_agreges"],
        }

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

    @task(retries=0)
    def notifier_alertes_machine() -> dict:
        """DataOps Phase 6d : envoie à n8n les alertes machine ACTIVE jamais notifiées."""
        import logging

        from scripts.observabilite_lib import notifier_alertes_machines

        resultat = notifier_alertes_machines()
        logging.getLogger("airflow.task").info("notification alertes machine : %s", resultat)
        return resultat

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
    t_etat = lire_etat_pipeline(t_silver_prep)
    t_ident = identifier_donnees_nouvelles(t_etat)
    t_charge_inc = charger_incremental_sqlite(t_ident)

    t_extract_sql = extraire_referentiel_sql(t_charge_inc)
    t_charge_ref = charger_referentiel_machines(t_extract_sql)
    t_enrichir_sql = enrichir_lectures_sql(t_charge_ref)
    t_export_inc = exporter_silver_et_anomalies(t_enrichir_sql)
    t_verif_inc = verifier_etat_incremental(t_export_inc)

    t_gold_ind = produire_indicateurs_gold(t_verif_inc)
    t_gold_alertes = produire_alertes_gold(t_gold_ind)

    t_quarantaine = traiter_quarantaine(t_synthese)
    t_branche >> [t_silver_prep, t_quarantaine]

    t_bilan = bilan_qualite(t_synthese)
    [t_gold_alertes, t_quarantaine] >> t_bilan

    t_gold_qualite = produire_qualite_gold(t_bilan)
    t_gold_export = exporter_gold(t_gold_qualite)
    t_gold_verif = verifier_gold(t_gold_export)
    t_fin = fin(t_bilan)
    t_gold_verif >> t_fin

    # DataOps Phase 6d : branche à part après la vérification Gold (lecture seule du Gold)
    t_notif = notifier_alertes_machine()
    t_gold_verif >> t_notif

    # DataOps Phase 5 : alerte d'échec (ONE_FAILED) + contrôle SLA/audit (NONE_FAILED_MIN_ONE_SUCCESS)
    ajouter_observabilite([t_fin, t_bilan, t_notif], seuil_duree_s=300)


pipeline_projet()