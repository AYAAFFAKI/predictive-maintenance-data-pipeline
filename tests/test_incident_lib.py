import pytest

from scripts import incident_lib as il
from scripts import streaming_lib as sl
from tests.test_streaming_lib import env  # noqa: F401


def kw(env):
    return dict(dossier_landing=env["landing"], dossier_bronze=env["bronze"], chemin_bd=env["bd"])


def test_crash_puis_reprise_sans_perte_ni_doublon(env):  # noqa: F811
    avant = il.etat_flux(env["emission"], env["bronze"], env["bd"])
    lots = il.produire_n_lots(5, 5, env["source"], env["emission"], env["bd"])
    assert len(lots) == 5

    with pytest.raises(sl.PanneSimulee):
        il.traiter_jusqu_a_panne(lots, 2, "r1", **kw(env))

    # après le crash : 2 lots checkpointés, mais 3 archives en Bronze (le 3e est en « limbo »)
    mid = il.etat_flux(env["emission"], env["bronze"], env["bd"])
    assert mid["nb_lots_checkpoint"] == 2 and mid["nb_fichiers_bronze"] == 3
    assert mid["nb_lots_en_attente"] == 3

    reprise = il.reprendre("r2", env["emission"], **kw(env))
    statuts = {r["lot_id"]: r["statut"] for r in reprise["lots_repris"]}
    assert reprise["nb_lots_repris"] == 3                       # les 2 lots complets ne sont pas rejoués
    assert statuts[lots[2]["lot_id"]] == "deja_archive"         # le lot du crash n'est pas dupliqué
    assert lots[0]["lot_id"] not in statuts and lots[1]["lot_id"] not in statuts

    apres = il.etat_flux(env["emission"], env["bronze"], env["bd"])
    assert apres["nb_lots_checkpoint"] == apres["nb_fichiers_bronze"] == avant["nb_lots_emis"] + 5
    assert apres["nb_lignes_checkpoint"] == 25

    verif = il.verifier_coherence(lots, env["bronze"], env["bd"])
    assert verif["ok"], verif["anomalies"]


def test_pas_de_crash_si_panne_apres_trop_grand(env):  # noqa: F811
    lots = il.produire_n_lots(3, 5, env["source"], env["emission"], env["bd"])
    res = il.traiter_jusqu_a_panne(lots, 99, "r1", **kw(env))
    assert len(res) == 3


def test_verification_detecte_un_lot_manquant(env):  # noqa: F811
    lots = il.produire_n_lots(2, 5, env["source"], env["emission"], env["bd"])
    sl.traiter_lot(lots[0]["chemin"], "r", env["landing"], env["bronze"], env["bd"])
    verif = il.verifier_coherence(lots, env["bronze"], env["bd"])
    assert not verif["ok"] and len(verif["anomalies"]) == 1