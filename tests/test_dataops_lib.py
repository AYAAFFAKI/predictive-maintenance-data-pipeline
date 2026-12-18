import json
import sqlite3

from scripts import dataops_lib as lib


def test_tables_dataops_idempotent(tmp_path):
    bd = tmp_path / "t.db"
    cx = sqlite3.connect(bd)
    lib.creer_tables_dataops(cx)
    lib.creer_tables_dataops(cx)  # 2e appel : aucune erreur
    noms = {r[0] for r in cx.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"pipeline_runs", "checkpoint_stream"} <= noms


def test_ecriture_json_atomique(tmp_path):
    cible = tmp_path / "a" / "x.json"
    lib.ecrire_json_atomique(cible, {"k": "é"})
    assert json.loads(cible.read_text(encoding="utf-8")) == {"k": "é"}
    assert not list(cible.parent.glob("*.tmp"))


def test_logger_json(capsys):
    log = lib.obtenir_logger("dataops_test")
    lib.journaliser(log, "lot traite", lot_id="L1", nb_lignes=10)
    ligne = json.loads(capsys.readouterr().err.strip())
    assert ligne["message"] == "lot traite" and ligne["lot_id"] == "L1"