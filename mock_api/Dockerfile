# Image Python légère compatible avec Flask 3.1.2
FROM python:3.10-slim

# Dossier de travail dans le conteneur
WORKDIR /app

# Installation uniquement des dépendances nécessaires (Flask sans pandas)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copie du code du serveur Flask
COPY server.py .

# Emplacement par défaut des pages JSON montées en lecture seule
ENV API_DATA_DIR=/app/data/api

# Port exposé par le serveur Flask
EXPOSE 5000

# Démarrage du serveur sans mode debug
CMD ["python", "server.py"]
