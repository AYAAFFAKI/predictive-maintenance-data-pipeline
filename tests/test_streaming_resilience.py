import pytest

from scripts import streaming_lib as sl
from tests.test_streaming_lib import env, produire, traiter  # noqa: F401  (fixtures/helpers)


def test_injecter_panne_echoue_puis_reussit():
    for tentative in (1, 2):
        with pytest.raises(sl.PanneSimulee):
            sl.injecter_panne(tentative, echecs_avant_succes=2)
    sl.injecter_panne(3, echecs_avant_succes=2)  # 3e tentative : OK


def test_latence_appelle_pause():
    appels = []
    sl.injecter_panne(1, latence_s=7, pause=appels.append)
    assert appels == [7]


def test_crash_apres_archivage_puis_retry_sans_doublon(env):  # noqa: F811
    r = produire(env)

    def crash():
        raise sl.PanneSimulee("crash avant checkpoint")

    with pytest.raises(sl.PanneSimulee):
        sl.traiter_lot(r["chemin"], "r1", env["landing"], env["bronze"], env["bd"], avant_checkpoint=crash)
    assert sl.lots_traites(env["bd"]) == set()                 # pas de checkpoint
    assert len(list(env["bronze"].rglob("lot_*.csv"))) == 1    # mais Bronze est déjà écrit

    res = traiter(env, r["chemin"], "r1-retry")                # le retry rejoue le lot
    assert res["statut"] == "deja_archive"
    assert sl.lots_traites(env["bd"]) == {r["lot_id"]}
    assert len(list(env["bronze"].rglob("lot_*.csv"))) == 1    # aucun doublon