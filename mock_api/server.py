"""
Phase 1 - Étape 5 : Serveur REST Flask (mock-api).

Ce serveur simule une source de données industrielle indépendante exposée via HTTP.
Il lit les pages JSON préparées dans data/api/ en lecture seule (sans base de
données) et permet de simuler une indisponibilité (HTTP 503) ou une réponse
lente (délai de 10 secondes) pour tester ultérieurement Retry et Timeout.
"""

import json
import os
import time
from pathlib import Path
from flask import Flask, jsonify, request


app = Flask(__name__)

# Conserver l'ordre exact des 16 colonnes et préserver les caractères UTF-8
app.json.sort_keys = False
app.json.ensure_ascii = False

# ==============================================================================
# 1. Configuration des chemins portables vers data/api/
# ==============================================================================
# En local : dossier parent de mock_api/ suivi de data/api.
# Dans Docker : surchargeable via la variable d'environnement API_DATA_DIR.
DOSSIER_DATA_DEFAULT = Path(__file__).resolve().parent.parent / "data" / "api"
DOSSIER_API = Path(os.environ.get("API_DATA_DIR", str(DOSSIER_DATA_DEFAULT)))

# Correspondance entre numéro de page et fichier JSON (lecture seule)
PAGES_FICHIERS = {
    1: "page_1.json",
    2: "page_2.json",
    3: "page_3.json",
}

MODES_AUTORISES = {"normal", "error", "slow"}


# ==============================================================================
# 2. Endpoint de santé : GET /health
# ==============================================================================
@app.route("/health", methods=["GET"])
def sante():
    """Vérifie que le serveur Flask mock-api est actif."""
    return jsonify({
        "status": "ok",
        "service": "mock-api",
    }), 200


# ==============================================================================
# 3. Endpoint de récupération des relevés : GET /releves
# ==============================================================================
@app.route("/releves", methods=["GET"])
def obtenir_releves():
    """Retourne les relevés industriels paginés au format liste d'objets JSON."""
    # 1) Validation du paramètre 'mode' (optionnel, défaut : 'normal')
    mode = request.args.get("mode", default="normal", type=str)
    if mode not in MODES_AUTORISES:
        return jsonify({
            "erreur": "Mode inconnu. Modes autorisés : normal, error, slow.",
        }), 400

    # 2) Validation du paramètre 'page' (optionnel, défaut : '1')
    page_brute = request.args.get("page", default="1", type=str)
    try:
        numero_page = int(page_brute)
    except ValueError:
        return jsonify({
            "erreur": "Le paramètre 'page' doit être un entier.",
        }), 400

    if numero_page <= 0:
        return jsonify({
            "erreur": "Le paramètre 'page' doit être supérieur ou égal à 1.",
        }), 400

    if numero_page not in PAGES_FICHIERS:
        return jsonify({
            "erreur": f"La page {numero_page} n'existe pas. Pages disponibles : 1, 2, 3.",
        }), 404

    # 3) Simulation déterministe d'indisponibilité (Retry côté client)
    if mode == "error":
        return jsonify({
            "erreur": "API temporairement indisponible (simulation mode=error).",
        }), 503

    # 4) Simulation d'une réponse lente (Timeout côté client)
    if mode == "slow":
        time.sleep(10)

    # 5) Lecture du fichier JSON correspondant sans aucune modification
    chemin_fichier = DOSSIER_API / PAGES_FICHIERS[numero_page]
    if not chemin_fichier.is_file():
        return jsonify({
            "erreur": "Fichier de données introuvable côté serveur.",
        }), 500

    try:
        with open(chemin_fichier, "r", encoding="utf-8") as fichier:
            donnees = json.load(fichier)
    except (OSError, json.JSONDecodeError):
        return jsonify({
            "erreur": "Erreur de lecture des données côté serveur.",
        }), 500

    # Retour direct de la liste d'objets JSON (sans enveloppe supplémentaire)
    return jsonify(donnees), 200


# ==============================================================================
# 4. Lancement du serveur Flask
# ==============================================================================
if __name__ == "__main__":
    port_serveur = int(os.environ.get("PORT", 5000))
    # Écoute sur 0.0.0.0 pour être accessible en local et entre conteneurs Docker
    app.run(host="0.0.0.0", port=port_serveur, debug=False)
