# TP3 - Pipeline de traitement des données
Ce projet implémente une pipeline de traitement de données en trois étapes utilisant DVC pour l'orchestration.

## Architecture
La pipeline est composée de trois étapes principales :

* Raw : Extraction des données sources vers une zone brute
* Staging : Transformation et chargement dans MySQL
* Curated : Traitement final (tokenization) et stockage dans MongoDB


## Prérequis
Python 3.10+
DVC
MySQL
MongoDB
LocalStack (pour simuler S3)


## Configurez vos services :
MySQL sur localhost:3306
MongoDB sur localhost:27017
LocalStack sur localhost:4566

## Pipeline DVC
La pipeline est définie dans dvc.yaml et comprend trois étapes :

unpack_to_raw : Extrait les données vers data/raw
preprocess_to_staging : Charge les données dans MySQL
process_to_curated : Traite et stocke dans MongoDB


---

## TP6 - API Gateway avec FastAPI

### Vue d'ensemble
Ce TP expose les trois couches du Data Lake via une API RESTful utilisant **FastAPI** et **Uvicorn**.

L'API fournit quatre endpoints principaux :
- `/health` : Vérifie l'état de l'API et la connectivité avec S3, MySQL, MongoDB
- `/raw/` : Accède aux données brutes du bucket S3 (ou fichiers locaux en fallback)
- `/staging/` : Interroge les données transformées dans MySQL
- `/curated/` : Récupère les statistiques depuis MongoDB (ou fichiers locaux en fallback)

### Démarrage du serveur

1. **Installations des dépendances** (Python 3.11+ recommandé) :
```bash
# avec venv
python -m venv .venv
source .venv/bin/activate

# installer les deps
python -m pip install --upgrade pip setuptools wheel
python -m pip install -r build/reqs.txt
```

2. **Configuration des variables d'environnement** (optionnel) :
```bash
# pour S3
export AWS_S3_BUCKET=my-bucket
export AWS_ACCESS_KEY_ID=xxxxx
export AWS_SECRET_ACCESS_KEY=xxxxx

# pour MySQL (staging)
export MYSQL_HOST=127.0.0.1
export MYSQL_USER=user
export MYSQL_PASSWORD=password
export MYSQL_DB=mydb

# pour MongoDB (curated)
export MONGO_URI=mongodb://user:password@localhost:27017
export MONGO_DB=mydb
```

3. **Lancer le serveur** :
```bash
# mode développement (auto-reload)
uvicorn src.api:app --reload --host 127.0.0.1 --port 8000

# mode production
uvicorn src.api:app --host 0.0.0.0 --port 8000 --workers 4
```

### Test des endpoints

**Interface interactive** : http://127.0.0.1:8000/docs (Swagger UI)

**Commandes curl** :

Vérifier la santé de l'API et connexions :
```bash
curl -s http://127.0.0.1:8000/health | python -m json.tool
```

Récupérer les données brutes (limit=3) :
```bash
curl -s "http://127.0.0.1:8000/raw/?limit=3" | python -m json.tool
```

Afficher les tables MySQL disponibles :
```bash
curl -s "http://127.0.0.1:8000/staging/" | python -m json.tool
```

Récupérer des données d'une table spenco MySQL :
```bash
curl -s "http://127.0.0.1:8000/staging/?table=pfam_train&limit=10" | python -m json.tool
```

Lister les collections MongoDB :
```bash
curl -s "http://127.0.0.1:8000/curated/" | python -m json.tool
```

Récupérer des documents curated (limit=5) :
```bash
curl -s "http://127.0.0.1:8000/curated/?limit=5" | python -m json.tool
```

### Notes
- Les endpoints `/raw/` et `/curated/` incluent des **fallback locaux** : si S3/MongoDB ne sont pas configurés, ils lisent depuis `data/raw/` et `data/curated/` respectivement.
- Les erreurs de connexion S3/MySQL/MongoDB sont capturées et retournées dans `/health`.
- Consulter [src/api.py](src/api.py) pour les détails implémentation.