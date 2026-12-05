import sqlite3

from scripts import observabilite_lib as ol


def _creer_gold(chemin):
    cx = sqlite3.connect(chemin)
    cx.execute(
        "CREATE TABLE gold_alertes (alerte_id TEXT PRIMARY KEY, machine_id TEXT, nom_machine TEXT, "
        "atelier TEXT, date_mesure TEXT, motifs_risque TEXT, nombre_risques INTEGER, etat_alerte TEXT)"
    )
    cx.commit()
    cx.close()


def _ajouter(chemin, ids, etat="ACTIVE"):
    cx = sqlite3.connect(chemin)
    cx.executemany(
        "INSERT INTO gold_alertes VALUES (?, ?, 'Machine', 'Atelier', '2025-01-01 00:00:00', "
        "'risque_usure', 1, ?)",
        [(i, "M" + i[-3:], etat) for i in ids],
    )
    cx.commit()
    cx.close()


def _faux_envoi(monkeypatch, reussi=True):
    recus = []

    def faux(payload, url=None, timeout_s=5.0):
        recus.append(payload)
        return {"envoye": reussi, "statut_http": 200 if reussi else 500}

    monkeypatch.setattr(ol, "envoyer_vers_n8n", faux)
    return recus


def test_baseline_silencieux_puis_envoi_des_nouvelles(tmp_path, monkeypatch):
    bd = tmp_path / "t.db"
    _creer_gold(bd)
    _ajouter(bd, ["ALT-000001", "ALT-000002", "ALT-000003"])
    recus = _faux_envoi(monkeypatch)

    r1 = ol.notifier_alertes_machines(bd)
    assert r1["statut"] == "baseline" and r1["nombre"] == 3 and recus == []

    _ajouter(bd, ["ALT-000004", "ALT-000005"])
    r2 = ol.notifier_alertes_machines(bd)
    assert r2["statut"] == "envoye" and r2["nombre"] == 2
    assert [a["alerte_id"] for a in recus[0]["alertes"]] == ["ALT-000004", "ALT-000005"]

    r3 = ol.notifier_alertes_machines(bd)  # pas de doublon
    assert r3["statut"] == "rien_a_envoyer" and len(recus) == 1


def test_echec_envoi_reessaye_au_run_suivant(tmp_path, monkeypatch):
    bd = tmp_path / "t.db"
    _creer_gold(bd)
    _ajouter(bd, ["ALT-000001"])
    ol.notifier_alertes_machines(bd)  # baseline
    _ajouter(bd, ["ALT-000002"])

    _faux_envoi(monkeypatch, reussi=False)
    assert ol.notifier_alertes_machines(bd)["statut"] == "echec_envoi"

    recus = _faux_envoi(monkeypatch, reussi=True)
    assert ol.notifier_alertes_machines(bd)["statut"] == "envoye"
    assert recus[0]["nombre"] == 1


def test_message_limite_a_dix_alertes():
    alertes = [{"alerte_id": f"ALT-{i:06d}", "machine_id": f"M{i}"} for i in range(12)]
    p = ol.construire_alerte_machines(alertes, maximum=10)
    assert p["nombre"] == 12 and len(p["alertes"]) == 10 and p["autres"] == 2


def test_resolue_ignoree_et_sans_table_gold(tmp_path, monkeypatch):
    bd = tmp_path / "t.db"
    assert ol.notifier_alertes_machines(bd)["statut"] == "sans_table_gold"
    _creer_gold(bd)
    ol.notifier_alertes_machines(bd)  # baseline vide
    _ajouter(bd, ["ALT-000009"], etat="RESOLUE")
    recus = _faux_envoi(monkeypatch)
    assert ol.notifier_alertes_machines(bd)["statut"] == "rien_a_envoyer" and recus == []