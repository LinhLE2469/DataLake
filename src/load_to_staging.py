"""
Exercice 2 : Chargement de WikiText-2, nettoyage, insertion dans MySQL (Staging).

Usage:
    python src/load_to_staging.py \
        --db-host localhost --db-user root \
        --db-password root --db-name staging
"""
import argparse
from datasets import load_dataset
import mysql.connector
from mysql.connector import Error


def download_wikitext():
    """
    Charge le dataset WikiText-2 depuis HuggingFace.
    
    Retourne l'objet dataset contenant les splits 'train', 'validation', 'test'.
    Chaque élément possède un champ 'text'.
    """
    try:
        dataset = load_dataset("Salesforce/wikitext", "wikitext-2-raw-v1")
        return dataset
    except Exception as e:
        print(f"Erreur lors du chargement du dataset: {e}")
        return None


def clean_split(dataset_split):
    """
    Nettoie un split du dataset.
    
    Args:
        dataset_split: un split HuggingFace (ex: dataset["train"])
    
    Returns:
        Liste de chaînes de caractères nettoyées.
    """
    # 1. Extraire les textes
    texts = [item['text'] for item in dataset_split]
    
    # 2. Supprimer les lignes vides ou ne contenant que des espaces
    texts = [text for text in texts if text.strip()]
    
    # 3. Supprimer les doublons en préservant l'ordre
    seen = set()
    cleaned_texts = []
    for text in texts:
        if text not in seen:
            seen.add(text)
            cleaned_texts.append(text)
    
    return cleaned_texts


def create_mysql_connection(host, user, password, database):
    """
    Crée et retourne une connexion MySQL.
    Retourne None en cas d'erreur.
    """
    try:
        connection = mysql.connector.connect(
            host=host,
            user=user,
            password=password,
            database=database
        )
        if connection.is_connected():
            print(f"✓ Connecté à MySQL: {database}@{host}")
            return connection
    except Error as e:
        print(f"Erreur de connexion MySQL: {e}")
        return None


def create_table(connection):
    """
    Crée la table 'texts' dans la base staging si elle n'existe pas.
    
    Schéma attendu :
        id          INT AUTO_INCREMENT PRIMARY KEY
        text        TEXT NOT NULL
        split       VARCHAR(20) NOT NULL
        created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    """
    cursor = connection.cursor()
    
    create_table_query = """
    CREATE TABLE IF NOT EXISTS texts (
        id INT AUTO_INCREMENT PRIMARY KEY,
        text TEXT NOT NULL,
        split VARCHAR(20) NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """
    
    try:
        cursor.execute(create_table_query)
        connection.commit()
        print("✓ Table 'texts' créée ou déjà existante")
    except Error as e:
        print(f"Erreur lors de la création de la table: {e}")
    finally:
        cursor.close()


def insert_data(connection, texts, split_name):
    """
    Insère les textes nettoyés dans la table 'texts'.
    
    Args:
        connection: connexion MySQL active
        texts: liste de chaînes de caractères
        split_name: nom du split ("train", "validation", "test")
    """
    cursor = connection.cursor()
    
    insert_query = "INSERT INTO texts (text, split) VALUES (%s, %s)"
    
    # Préparer les valeurs sous forme de liste de tuples
    values = [(text, split_name) for text in texts]
    
    try:
        cursor.executemany(insert_query, values)
        connection.commit()
        print(f"✓ {cursor.rowcount} lignes insérées pour le split '{split_name}'")
    except Error as e:
        print(f"Erreur lors de l'insertion des données: {e}")
        connection.rollback()
    finally:
        cursor.close()


def validate_data(connection):
    """
    Valide les données insérées en exécutant des requêtes SQL.
    
    Requêtes à exécuter :
        1. Nombre de lignes par split (GROUP BY)
        2. Nombre de textes vides (WHERE TRIM(text) = '')
        3. Aperçu des 5 premières lignes (id, début du texte, split)
    """
    cursor = connection.cursor()
    
    # 1. Nombre de lignes par split
    print("\n1. Nombre de lignes par split:")
    cursor.execute("SELECT split, COUNT(*) as count FROM texts GROUP BY split")
    results = cursor.fetchall()
    for split, count in results:
        print(f"   {split}: {count} lignes")
    
    # 2. Nombre de textes vides
    print("\n2. Nombre de textes vides:")
    cursor.execute("SELECT COUNT(*) FROM texts WHERE TRIM(text) = ''")
    empty_count = cursor.fetchone()[0]
    print(f"   {empty_count} texte(s) vide(s)")
    
    # 3. Aperçu des 5 premières lignes
    print("\n3. Aperçu des 5 premières lignes:")
    cursor.execute("SELECT id, LEFT(text, 50) as text_preview, split FROM texts LIMIT 5")
    results = cursor.fetchall()
    for row in results:
        print(f"   ID {row[0]} [{row[2]}]: {row[1]}...")
    
    cursor.close()


def main():
    parser = argparse.ArgumentParser(
        description="Charge WikiText-2 dans MySQL (zone Staging)"
    )
    parser.add_argument("--db-host", type=str, default="localhost")
    parser.add_argument("--db-user", type=str, default="root")
    parser.add_argument("--db-password", type=str, default="root")
    parser.add_argument("--db-name", type=str, default="staging")
    args = parser.parse_args()

    # 1. Charger le dataset
    print("Chargement du dataset WikiText-2...")
    dataset = download_wikitext()
    if dataset is None:
        print("Erreur lors du chargement du dataset.")
        return

    # 2. Connexion MySQL
    print("Connexion à MySQL...")
    connection = create_mysql_connection(
        args.db_host, args.db_user, args.db_password, args.db_name
    )
    if connection is None:
        return

    # 3. Créer la table
    print("Création de la table...")
    create_table(connection)

    # 4. Nettoyer et insérer chaque split
    for split_name in ["train", "validation", "test"]:
        print(f"\nTraitement du split '{split_name}'...")
        cleaned = clean_split(dataset[split_name])
        print(f"  {len(cleaned)} lignes après nettoyage")
        insert_data(connection, cleaned, split_name)

    # 5. Validation
    print("\n--- Validation des données ---")
    validate_data(connection)

    # 6. Fermeture
    connection.close()
    print("\nTerminé.")


if __name__ == "__main__":
    main()