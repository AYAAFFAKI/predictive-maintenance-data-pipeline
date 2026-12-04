import csv
import json

import pytest

from scripts import streaming_lib as sl

ENTETE = ["UDI", "Product ID", "Type", "Air temperature [K]", "Process temperature [K]",
          "Rotational speed [rpm]", "Torque [Nm]", "Tool wear [min]", "Machine failure",
          "TWF", "HDF", "PWF", "OSF", "RNF", "machine_id", "date_mesure"]


@pytest.fixture
def env(tmp_path):
    src = tmp_path / "enrichi.csv"
    with open(src, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(ENTETE)
        for i in range(1, 26):
            w.writerow([i, f"M{i:05d}", "M", 298.1, 308.6, 1500, 40.0, i, 0, 0, 0, 0, 0, 0,
                        f"M{(i % 20) + 1:03d}", "2025-01-01 00:00:00"])
    return {
        "source": src,
        "emission": tmp_path / "stream",
        "landing": tmp_path / "landing",
        "bronze": tmp_path / "bronze",
        "bd": tmp_path / "t.db",
    }


def produire(env, n=10):
    return sl.produire_lot(n, env["source"], env["emission"], env["bd"])


def traiter(env, chemin, run_id="r1"):
    return sl.traiter_lot(chemin, run_id, env["landing"], env["bronze"], env["bd"])


def test_lots_consecutifs_puis_epuise(env):
    r1, r2, r3, r4 = (produire(env) for _ in range(4))
    assert (r1["udi_min"], r1["udi_max"]) == (1, 10)
    assert (r2["udi_min"], r2["udi_max"]) == (11, 20)
    assert (r3["udi_min"], r3["udi_max"], r3["nb_lignes"]) == (21, 25, 5)
    assert r4["statut"] == "epuise"


def test_lot_conserve_16_colonnes_sans_ajout(env):
    r = produire(env)
    with open(r["chemin"], encoding="utf-8", newline="") as f:
        lecteur = csv.reader(f)
        assert next(lecteur) == ENTETE
        assert sum(1 for _ in lecteur) == 10


def test_traitement_bronze_metadata_et_checkpoint(env):
    r = produire(env)
    res = traiter(env, r["chemin"])
    assert res["nb_lignes"] == 10 and res["statut"] == "archive"
    bronze = list(env["bronze"].rglob(f"{r['lot_id']}*"))
    assert len(bronze) == 2  # archive + métadonnées
    meta = next(p for p in bronze if p.suffix == ".json")
    assert json.loads(meta.read_text(encoding="utf-8"))["empreinte_sha256"] == res["empreinte_sha256"]
    assert sl.lots_traites(env["bd"]) == {r["lot_id"]}


def test_idempotence_et_reprise(env):
    r1, r2 = produire(env), produire(env)
    traiter(env, r1["chemin"])
    # panne simulée : r2 est émis mais non traité -> il reste en attente
    assert [l["lot_id"] for l in sl.lister_lots(env["emission"], env["bd"])] == [r2["lot_id"]]
    assert traiter(env, r1["chemin"])["statut"] == "deja_traite"
    traiter(env, r2["chemin"])
    assert sl.lister_lots(env["emission"], env["bd"]) == []
    # le curseur n'a pas régressé
    assert produire(env)["udi_min"] == 21