"""
Exercice 3 : Récupération depuis MySQL, tokenisation, insertion dans MongoDB (Curated).

Usage:
    python src/staging_to_curated.py \
        --db-host localhost --db-user root \
        --db-password root --db-name staging \
        --mongo-uri mongodb://localhost:27017/ \
        --tokenizer distilbert-base-uncased \
        --max-length 512
"""
import argparse
from datetime import datetime
import mysql.connector
from pymongo import MongoClient
from transformers import AutoTokenizer
from tqdm import tqdm


def get_staging_data(host, user, password, database, split="train"):
    """
    Récupère les textes depuis la table MySQL 'texts' pour un split donné.
    
    Args:
        host, user, password, database: paramètres de connexion MySQL
        split: nom du split à récupérer (défaut: "train")
    
    Returns:
        Liste de tuples (id, text) ou None en cas d'erreur.
    """
    try:
        # 1. Créer une connexion MySQL
        connection = mysql.connector.connect(
            host=host,
            user=user,
            password=password,
            database=database
        )
        
        # 2. Créer un curseur
        cursor = connection.cursor()
        
        # 3. Exécuter la requête
        query = "SELECT id, text FROM texts WHERE split = %s"
        cursor.execute(query, (split,))
        
        # 4. Récupérer tous les résultats
        rows = cursor.fetchall()
        
        # 5. Fermer la connexion
        cursor.close()
        connection.close()
        
        # 6. Retourner les résultats
        return rows
    except Exception as e:
        print(f"Erreur lors de la récupération des données: {e}")
        return None


def tokenize_texts(texts, tokenizer, max_length=512):
    """
    Tokenise une liste de textes en mode batch.
    
    Args:
        texts: liste de chaînes de caractères
        tokenizer: tokenizer HuggingFace initialisé
        max_length: longueur maximale de tokenisation
    
    Returns:
        Liste de listes d'entiers (les input_ids de chaque texte).
    """
    # Tokeniser tous les textes en une seule fois (batch processing)
    encoded = tokenizer(
        texts,
        truncation=True,
        max_length=max_length,
        padding=False  # Pas besoin de padding pour du stockage
    )
    
    # Retourner les input_ids
    return encoded["input_ids"]


def prepare_documents(rows, all_tokens, split_name, tokenizer_name, max_length):
    """
    Prépare les documents à insérer dans MongoDB.
    
    Chaque document doit avoir la structure :
    {
        "original_id": <id MySQL>,
        "text": <texte original>,
        "tokens": <liste d'entiers>,
        "num_tokens": <nombre de tokens>,
        "metadata": {
            "source": "mysql_staging",
            "split": <split_name>,
            "tokenizer": <tokenizer_name>,
            "max_length": <max_length>,
            "processed_at": <timestamp ISO>
        }
    }
    
    Args:
        rows: liste de tuples (id, text) depuis MySQL
        all_tokens: liste de listes de tokens (même ordre que rows)
        split_name: nom du split
        tokenizer_name: nom du tokenizer utilisé
        max_length: longueur max de tokenisation
    
    Returns:
        Liste de dictionnaires prêts pour MongoDB.
    """
    documents = []
    
    # Parcourir rows et all_tokens en parallèle
    for (row_id, text), tokens in zip(rows, all_tokens):
        doc = {
            "original_id": row_id,
            "text": text,
            "tokens": tokens,
            "num_tokens": len(tokens),
            "metadata": {
                "source": "mysql_staging",
                "split": split_name,
                "tokenizer": tokenizer_name,
                "max_length": max_length,
                "processed_at": datetime.utcnow().isoformat()
            }
        }
        documents.append(doc)
    
    return documents


def insert_to_mongodb(documents, mongo_uri, batch_size=1000):
    """
    Insère les documents dans MongoDB par batches.
    
    Args:
        documents: liste de dictionnaires à insérer
        mongo_uri: URI de connexion MongoDB
        batch_size: taille des batches d'insertion
    """
    # 1. Se connecter à MongoDB
    client = MongoClient(mongo_uri)
    
    # 2. Accéder à la base "curated", collection "wikitext"
    collection = client["curated"]["wikitext"]
    
    # 3. Supprimer les documents existants
    deleted_count = collection.delete_many({}).deleted_count
    if deleted_count > 0:
        print(f"  {deleted_count} documents existants supprimés.")
    
    # 4. Insérer les documents par batch
    total_inserted = 0
    for i in range(0, len(documents), batch_size):
        batch = documents[i:i + batch_size]
        collection.insert_many(batch)
        total_inserted += len(batch)
        print(f"  Batch {i//batch_size + 1}: {len(batch)} documents insérés ({total_inserted}/{len(documents)})")
    
    # 5. Afficher le nombre total
    print(f"  Total: {total_inserted} documents insérés dans MongoDB.")
    
    # 6. Fermer la connexion
    client.close()


def verify_mongodb(mongo_uri):
    """
    Vérifie les données insérées dans MongoDB.
    
    Affiche :
        - Nombre total de documents
        - 3 documents exemple (id, début du texte, nombre de tokens)
        - Statistiques sur le nombre de tokens (avg, min, max)
    """
    # 1. Se connecter et accéder à la collection
    client = MongoClient(mongo_uri)
    collection = client["curated"]["wikitext"]
    
    # 2. Nombre total de documents
    total = collection.count_documents({})
    print(f"Nombre total de documents : {total}")
    
    # 3. Aperçu de 3 documents
    print("\nAperçu de 3 documents :")
    for doc in collection.find().limit(3):
        text_preview = doc['text'][:60] + "..." if len(doc['text']) > 60 else doc['text']
        print(f"  ID: {doc['original_id']}, "
              f"Tokens: {doc['num_tokens']}, "
              f"Texte: {text_preview}")
    
    # 4. Statistiques via agrégation
    print("\nStatistiques sur le nombre de tokens :")
    # define logic/the operations of pipeline, No execution
    pipeline = [
        {"$group": {
            "_id": None,
            "avg_tokens": {"$avg": "$num_tokens"},
            "min_tokens": {"$min": "$num_tokens"},
            "max_tokens": {"$max": "$num_tokens"}
        }}
    ]
    
    stats = list(collection.aggregate(pipeline))
    if stats:
        stat = stats[0]
        print(f"  Moyenne: {stat['avg_tokens']:.2f}")
        print(f"  Minimum: {stat['min_tokens']}")
        print(f"  Maximum: {stat['max_tokens']}")
    
    # 5. Fermer la connexion
    client.close()


def main():
    parser = argparse.ArgumentParser(
        description="Staging (MySQL) vers Curated (MongoDB) avec tokenisation"
    )
    # Use Docker service names as defaults so scripts run correctly inside containers
    parser.add_argument("--db-host", type=str, default="mysql")
    parser.add_argument("--db-user", type=str, default="root")
    parser.add_argument("--db-password", type=str, default="root")
    parser.add_argument("--db-name", type=str, default="staging")
    parser.add_argument("--mongo-uri", type=str, default="mongodb://mongodb:27017/")
    parser.add_argument("--tokenizer", type=str, default="distilbert-base-uncased")
    parser.add_argument("--max-length", type=int, default=512)
    parser.add_argument("--split", type=str, default="train")
    args = parser.parse_args()

    # 1. Récupérer les données depuis MySQL
    print(f"Récupération du split '{args.split}' depuis MySQL...")
    rows = get_staging_data(
        args.db_host, args.db_user, args.db_password,
        args.db_name, args.split
    )
    if not rows:
        print("Aucune donnée récupérée depuis MySQL.")
        return
    print(f"  {len(rows)} textes récupérés.")

    # 2. Initialiser le tokenizer
    print(f"Initialisation du tokenizer ({args.tokenizer})...")
    tokenizer = AutoTokenizer.from_pretrained(args.tokenizer)

    # 3. Tokeniser les textes
    print("Tokenisation...")
    texts = [row[1] for row in rows]
    all_tokens = tokenize_texts(texts, tokenizer, args.max_length)
    print(f"  {len(all_tokens)} textes tokenisés.")

    # 4. Préparer les documents
    print("Préparation des documents...")
    documents = prepare_documents(
        rows, all_tokens, args.split, args.tokenizer, args.max_length
    )

    # 5. Insérer dans MongoDB
    print("Insertion dans MongoDB...")
    insert_to_mongodb(documents, args.mongo_uri)

    # 6. Vérification
    print("\n--- Vérification MongoDB ---")
    verify_mongodb(args.mongo_uri)

    print("\nTerminé.")


if __name__ == "__main__":
    main()