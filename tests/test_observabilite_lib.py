import json
import os
import threading
from datetime import datetime, timedelta, timezone

import pytest
from http.server import BaseHTTPRequestHandler, HTTPServer

from scripts import observabilite_lib as ol
from scripts import streaming_lib as sl
from scripts.base_donnees import ouvrir_connexion
from tests.test_streaming_lib import env, produire, traiter  # noqa: F401


def test_evaluer_sla_respecte_et_depassements():
    ok = ol.evaluer_sla(10, 60, 5, 120)
    assert ok["respecte"] and ok["depassements"] == []
    ko = ol.evaluer_sla(90, 60, 300, 120)
    assert not ko["respecte"] and len(ko["depassements"]) == 2


def test_sla_fraicheur_ignoree_si_flux_termine():
    assert ol.evaluer_sla(10, 60, None, 120)["respecte"]


def test_fraicheur_du_flux(env):  # noqa: F811
    assert ol.fraicheur_flux_s(env["bd"]) is None            # aucun lot encore
    r = produire(env)
    traiter(env, r["chemin"])
    plus_tard = datetime.now(timezone.utc) + timedelta(seconds=90)
    f = ol.fraicheur_flux_s(env["bd"], plus_tard)
    assert 89 <= f <= 95


def test_audit_run_ecrit_et_met_a_jour(env):  # noqa: F811
    debut = datetime.now(timezone.utc) - timedelta(seconds=30)
    ol.auditer_run("r1", "api_streaming", debut, ol.STATUT_SUCCES, 100, {"k": 1}, env["bd"])
    ol.auditer_run("r1", "api_streaming", debut, ol.STATUT_HORS_SLA, 100, None, env["bd"])  # re-run : UPSERT
    cx = ouvrir_connexion(env["bd"])
    lignes = [dict(r) for r in cx.execute("SELECT * FROM pipeline_runs")]
    cx.close()
    assert len(lignes) == 1 and lignes[0]["statut"] == "succes_hors_sla"
    assert 29 <= lignes[0]["duree_s"] <= 35 and lignes[0]["nb_lignes"] == 100


def test_nettoyage_supprime_seulement_les_vieux_temporaires(tmp_path):
    (tmp_path / "sous").mkdir()
    vieux = tmp_path / "sous" / "abc.tmp"
    vieux_de = tmp_path / ".tmp_lot_x_1.csv"
    recent = tmp_path / "xyz.tmp"
    normal = tmp_path / "lot_00001_00010.csv"
    for p in (vieux, vieux_de, recent, normal):
        p.write_text("x")
    ancien = datetime.now(timezone.utc).timestamp() - 3600
    for p in (vieux, vieux_de, normal):
        os.utime(p, (ancien, ancien))
    r = ol.nettoyer_temporaires([tmp_path, tmp_path / "inexistant"], age_min_s=600)
    assert r["nb_supprimes"] == 2
    assert recent.exists() and normal.exists() and not vieux.exists() and not vieux_de.exists()


def test_alerte_contient_les_champs_utiles():
    a = ol.construire_alerte("api_streaming", "r1", datetime.now(timezone.utc), cause="x")
    assert a["dag_id"] == "api_streaming" and a["run_id"] == "r1" and a["severite"] == "ERROR"
    assert a["cause"] == "x" and a["duree_s"] is not None


@pytest.fixture
def faux_n8n():
    recus = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            corps = self.rfile.read(int(self.headers["Content-Length"]))
            recus.append((self.path, json.loads(corps.decode("utf-8"))))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"message":"Workflow was started"}')

        def log_message(self, *args):
            pass

    serveur = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=serveur.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{serveur.server_port}/webhook/alerte-pipeline", recus
    serveur.shutdown()


def test_envoi_n8n_poste_le_json_d_alerte(faux_n8n):
    url, recus = faux_n8n
    alerte = ol.construire_alerte("pipeline_projet", "r1", datetime.now(timezone.utc), cause="é")
    r = ol.envoyer_vers_n8n(alerte, url=url)
    assert r["envoye"] and r["statut_http"] == 200
    chemin, corps = recus[0]
    assert chemin == "/webhook/alerte-pipeline" and corps["dag_id"] == "pipeline_projet" and corps["cause"] == "é"


def test_envoi_n8n_ne_leve_jamais(monkeypatch):
    r = ol.envoyer_vers_n8n({"a": 1}, url="http://127.0.0.1:9/webhook/x", timeout_s=1)  # port fermé
    assert r["envoye"] is False and "erreur" in r
    assert ol.envoyer_vers_n8n({"a": 1}, url="pas une url")["envoye"] is False
    monkeypatch.setenv("N8N_WEBHOOK_URL_ALERTE", "")
    assert ol.envoyer_vers_n8n({"a": 1}) == {"envoye": False, "raison": "desactive"}