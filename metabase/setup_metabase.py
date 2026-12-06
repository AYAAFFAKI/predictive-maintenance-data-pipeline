import json, os, sys, time, urllib.request, urllib.error

BASE = os.environ.get("METABASE_URL", "http://metabase:3000")
EMAIL = os.environ.get("METABASE_ADMIN_EMAIL", "admin@example.com")
PASSWORD = os.environ.get("METABASE_ADMIN_PASSWORD", "Admin12345")
DB_NAME = "Projet maintenance"
DB_PATH = "/data/db/projet.db"
HERE = os.path.dirname(os.path.abspath(__file__))


def call(method, path, body=None, session=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method)
    req.add_header("Content-Type", "application/json; charset=utf-8")
    if session:
        req.add_header("X-Metabase-Session", session)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read().decode("utf-8")
            return json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        print("ERREUR HTTP %s sur %s %s : %s" % (e.code, method, path, e.read().decode("utf-8", "replace")))
        raise


def attendre():
    for _ in range(90):
        try:
            if call("GET", "/api/health").get("status") == "ok":
                return
        except Exception:
            pass
        time.sleep(5)
    print("Metabase ne repond pas")
    sys.exit(1)


def lister(cid, sess):
    """Elements d'une collection (cid=None : la racine)."""
    path = "/api/collection/root/items" if cid is None else "/api/collection/%s/items" % cid
    r = call("GET", path, session=sess)
    return r["data"] if isinstance(r, dict) else r


def main():
    attendre()
    props = call("GET", "/api/session/properties")
    if not props.get("has-user-setup"):
        call("POST", "/api/setup", {
            "token": props["setup-token"],
            "user": {"first_name": "Admin", "last_name": "DataOps", "email": EMAIL, "password": PASSWORD},
            "prefs": {"site_name": "Maintenance predictive", "site_locale": "fr", "allow_tracking": False},
        })
        print("setup initial effectue")
    sess = call("POST", "/api/session", {"username": EMAIL, "password": PASSWORD})["id"]

    dbs = call("GET", "/api/database", session=sess)
    dbs = dbs["data"] if isinstance(dbs, dict) else dbs
    db_id = next((d["id"] for d in dbs if d["name"] == DB_NAME), None)
    if db_id is None:
        db_id = call("POST", "/api/database", {"name": DB_NAME, "engine": "sqlite", "details": {"db": DB_PATH}}, sess)["id"]
        print("base ajoutee, id", db_id)

    with open(os.path.join(HERE, "dashboards.json"), encoding="utf-8") as f:
        dashs = json.load(f)
    if isinstance(dashs, dict):
        dashs = [dashs]

    # id_origine de chaque question -> nom du tableau (et de la collection) auquel elle appartient
    proprietaire = {}
    for d in dashs:
        for k in d["cards"]:
            proprietaire[k["card_id"]] = d["name"]

    # une collection par tableau, du meme nom
    racine = lister(None, sess)
    colls = {x["name"]: x["id"] for x in racine if x["model"] == "collection"}
    contenu = {}  # nom de collection -> {"card": {nom: id}, "dashboard": {nom: id}}
    for d in dashs:
        nom = d["name"]
        if nom not in colls:
            colls[nom] = call("POST", "/api/collection", {"name": nom}, sess)["id"]
            print("collection creee :", nom)
        else:
            print("collection existe deja :", nom)
        items = lister(colls[nom], sess)
        contenu[nom] = {
            "card": {x["name"]: x["id"] for x in items if x["model"] == "card"},
            "dashboard": {x["name"]: x["id"] for x in items if x["model"] == "dashboard"},
        }
    racine_cartes = {x["name"]: x["id"] for x in racine if x["model"] == "card"}

    mapping = {}
    cdir = os.path.join(HERE, "cards")
    for fn in sorted(os.listdir(cdir)):
        with open(os.path.join(cdir, fn), encoding="utf-8") as f:
            c = json.load(f)
        nom_coll = proprietaire.get(c["id_origine"])
        cid = colls.get(nom_coll) if nom_coll else None
        deja = contenu[nom_coll]["card"] if nom_coll else racine_cartes
        if c["name"] in deja:
            mapping[c["id_origine"]] = deja[c["name"]]
            print("existe deja :", c["name"])
            continue
        body = {
            "name": c["name"], "display": c["display"],
            "collection_id": cid,
            "visualization_settings": c.get("visualization_settings") or {},
            "dataset_query": {"lib/type": "mbql/query", "database": db_id,
                              "stages": [{"lib/type": "mbql.stage/native", "native": c["sql"]}]},
        }
        mapping[c["id_origine"]] = call("POST", "/api/card", body, sess)["id"]
        print("question creee :", c["name"], "->", nom_coll or "racine")

    for d in dashs:
        if d["name"] in contenu[d["name"]]["dashboard"]:
            print("tableau existe deja :", d["name"])
            continue
        did = call("POST", "/api/dashboard", {"name": d["name"], "collection_id": colls[d["name"]]}, sess)["id"]
        dc = []
        for i, k in enumerate(d["cards"]):
            dc.append({"id": -(i + 1), "card_id": mapping[k["card_id"]], "row": k["row"], "col": k["col"],
                       "size_x": k["size_x"], "size_y": k["size_y"],
                       "visualization_settings": k.get("visualization_settings") or {}, "parameter_mappings": []})
        call("PUT", "/api/dashboard/%s" % did, {"dashcards": dc}, sess)
        print("tableau cree :", d["name"], "(%d cartes)" % len(dc))
    print("OK")


main()