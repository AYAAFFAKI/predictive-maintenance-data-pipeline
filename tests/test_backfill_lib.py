import pytest

from scripts import backfill_lib as bl
from scripts.base_donnees import initialiser_base, ouvrir_connexion
from scripts.production_gold import produire_indicateurs_gold

ENTETE = ("UDI,Product ID,Type,Air temperature [K],Process temperature [K],Rotational speed [rpm],"
          "Torque [Nm],Tool wear [min],Machine failure,TWF,HDF,PWF,OSF,RNF,machine_id,date_mesure")
LIGNES_VALIDES = [
    "1,M14860,M,298.1,308.6,1551,42.8,0,0,0,0,0,0,0,M001,2025-01-01 00:00:00",
    "2,L47181,L,298.2,308.7,1408,46.3,3,0,0,0,0,0,0,M002,2025-01-01 01:00:00",
]


def _inserer(cx, udi, jour, heure, statut="NORMAL"):
    risque = 1 if statut == "A_SURVEILLER" else 0  # cohérent avec les contrôles de production_gold
    cx.execute(
        """INSERT INTO silver_lectures
        (udi, product_id, type_produit, temperature_air_k, temperature_process_k, vitesse_rotation_rpm,
         couple_nm, usure_outil_min, panne_machine, twf, hdf, pwf, osf, rnf, machine_id, date_mesure,
         source_donnee, fichier_source, sha256_source, date_chargement, version_contrat,
         ecart_temperature_k, puissance_w, charge_usure, risque_thermique, risque_puissance,
         risque_surcharge, risque_usure, nombre_risques, risque_global, statut_sante)
        VALUES (?, ?, 'M', 298.1, 308.6, 1500, 40.0, 10, 0, 0, 0, 0, 0, 0, ?, ?, 'CSV', 'f.csv', 'x',
                '2025-01-01', '1.0.0', 10.5, 6283.0, 400.0, ?, 0, 0, 0, ?, ?, ?)""",
        (udi, f"P{udi}", f"M{udi % 3 + 1:03d}", f"{jour} {heure}:00:00", risque, risque, risque, statut),
    )


@pytest.fixture
def bd(tmp_path):
    chemin = initialiser_base(tmp_path / "t.db")
    cx = ouvrir_connexion(chemin)
    with cx:
        for udi, jour in enumerate(["2025-01-01"] * 3 + ["2025-01-02"] * 2 + ["2025-01-03"] * 4, start=1):
            _inserer(cx, udi, jour, f"{udi:02d}", "A_SURVEILLER" if udi % 4 == 0 else "NORMAL")
    cx.close()
    return chemin


def _gold(chemin):
    cx = ouvrir_connexion(chemin)
    try:
        return [tuple(r)[:-1] for r in cx.execute("SELECT * FROM gold_stats_journalieres ORDER BY date_jour")]
    finally:
        cx.close()


def test_backfill_complet_identique_au_recalcul_global(bd, tmp_path):
    ref_bd = tmp_path / "ref.db"
    import shutil
    shutil.copy(bd, ref_bd)
    produire_indicateurs_gold(ref_bd)
    bl.recalculer_plage("2025-01-01", "2025-01-03", bd)
    assert _gold(bd) == _gold(ref_bd)


def test_backfill_plage_idempotent(bd):
    r1 = bl.recalculer_plage("2025-01-01", "2025-01-02", bd)
    apres_1 = _gold(bd)
    r2 = bl.recalculer_plage("2025-01-01", "2025-01-02", bd)
    assert _gold(bd) == apres_1
    assert r1["avant"]["gold_jours"] == 0 and r1["apres"]["coherent"] and r2["apres"]["coherent"]
    assert [j[0] for j in apres_1] == ["2025-01-01", "2025-01-02"]  # 01-03 hors plage : intact


def test_backfill_supprime_jour_sans_silver(bd):
    bl.recalculer_plage("2025-01-01", "2025-01-03", bd)
    cx = ouvrir_connexion(bd)
    with cx:
        cx.execute("DELETE FROM silver_lectures WHERE DATE(date_mesure) = '2025-01-02'")
    cx.close()
    r = bl.recalculer_plage("2025-01-01", "2025-01-03", bd)
    assert r["jours_supprimes"] == 1 and r["apres"]["coherent"]


def test_jours_manquants_puis_rattrapage(bd):
    assert bl.jours_manquants(bd) == ["2025-01-01", "2025-01-02", "2025-01-03"]
    bl.recalculer_plage("2025-01-01", "2025-01-03", bd)
    cx = ouvrir_connexion(bd)
    with cx:
        cx.execute("DELETE FROM gold_stats_journalieres WHERE date_jour = '2025-01-02'")
    cx.close()
    assert bl.jours_manquants(bd) == ["2025-01-02"]
    r = bl.recalculer_jours_manquants(bd)
    assert r["nb_jours_manquants"] == 1 and r["nb_lignes"] == 2 and r["apres"]["coherent"]
    assert bl.recalculer_jours_manquants(bd)["nb_jours_manquants"] == 0  # 2e passage : rien à faire


@pytest.mark.parametrize("debut,fin", [("2025-13-01", "2025-01-02"), ("2025-01-05", "2025-01-02"), ("abc", "2025-01-02")])
def test_dates_invalides(bd, debut, fin):
    with pytest.raises(ValueError):
        bl.recalculer_plage(debut, fin, bd)


def _rapport(dossier, stem, nom, source, sha, categorie):
    (dossier / f"{stem}.erreurs.txt").write_text(
        f"Nom du fichier      : {nom}\nSource              : {source}\nEmpreinte SHA-256   : {sha}\n"
        f"Catégorie principale: {categorie}\n", encoding="utf-8")


def test_selection_quarantaine(tmp_path):
    for stem, cat, sha in (("a", "schema_drift", "aaaa11"), ("b", "fichier_vide", "bbbb22"), ("c", "schema_drift", "cccc33")):
        (tmp_path / f"{stem}.csv").write_text("x", encoding="utf-8")
        _rapport(tmp_path, stem, f"{stem}.csv", "CSV", sha, cat)
    tous = bl.lister_quarantaine(tmp_path)
    assert len(tous) == 3 and all(f["present"] for f in tous)
    assert {f["nom_fichier"] for f in bl.selectionner(tous, categorie="schema_drift")} == {"a.csv", "c.csv"}
    assert [f["nom_fichier"] for f in bl.selectionner(tous, sha256="bbbb")] == ["b.csv"]
    assert len(bl.selectionner(tous, nom_fichier="*.csv")) == 3


def test_reprocessing_exige_un_filtre(tmp_path):
    with pytest.raises(ValueError):
        bl.retraiter_quarantaine(dossier_quarantaine=tmp_path)


def test_reprocessing_fichier_corrige_devient_valide(tmp_path):
    (tmp_path / "ok.csv").write_text("\n".join([ENTETE, *LIGNES_VALIDES]) + "\n", encoding="utf-8")
    (tmp_path / "vide.csv").write_text("", encoding="utf-8")
    _rapport(tmp_path, "ok", "ok.csv", "CSV", "1111", "type_invalide")
    _rapport(tmp_path, "vide", "vide.csv", "CSV", "2222", "fichier_vide")
    r = bl.retraiter_quarantaine(nom_fichier="*.csv", dossier_quarantaine=tmp_path, dossier_racine=tmp_path)
    statuts = {x["nom_fichier"]: x["statut"] for x in r["resultats"]}
    assert statuts == {"ok.csv": "devenu_valide", "vide.csv": "toujours_invalide"}
    assert r["devenu_valide"] == 1 and r["toujours_invalide"] == 1 and r["nb_lignes"] == 2
    assert (tmp_path / "ok.csv").is_file()  # la quarantaine n'est jamais modifiée


def test_audit_succes_et_echec(bd):
    bl.executer_et_auditer("r1", "d", lambda: {"nb_lignes": 5}, bd)
    with pytest.raises(RuntimeError):
        bl.executer_et_auditer("r2", "d", lambda: (_ for _ in ()).throw(RuntimeError("boom")), bd)
    cx = ouvrir_connexion(bd)
    lignes = {r["run_id"]: (r["statut"], r["nb_lignes"]) for r in cx.execute("SELECT * FROM pipeline_runs")}
    cx.close()
    assert lignes == {"r1": ("succes", 5), "r2": ("echec", None)}


def test_audit_sla_depasse_donne_succes_hors_sla(bd):
    # seuil négatif : toujours dépassé, même si l'horloge est grossière (Windows : ~15 ms, durée mesurée = 0.0)
    r = bl.executer_et_auditer("s1", "d", lambda: {"nb_lignes": 1}, bd, seuil_duree_s=-1)
    bl.executer_et_auditer("s2", "d", lambda: {"nb_lignes": 1}, bd, seuil_duree_s=60)
    cx = ouvrir_connexion(bd)
    statuts = {x["run_id"]: x["statut"] for x in cx.execute("SELECT run_id, statut FROM pipeline_runs")}
    cx.close()
    assert statuts == {"s1": "succes_hors_sla", "s2": "succes"} and r["sla"]["respecte"] is False