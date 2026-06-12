import json
import time
from kafka import KafkaConsumer
import snowflake.connector

# ==========================================
# CONFIGURATION 
# ==========================================
KAFKA_BROKER = "kafka:29092"  # Exécution interne à Docker
TOPIC_NAME = "crypto-trades"

SNOWFLAKE_CONN_PARAMS = {
    "account": "IMWNGNW-RB35506",          # <-- TON VRAI IDENTIFIANT UNIQUE DOIT ÊTRE ICI
    "user": "AKOFAFAME",
    "password": "sg8LA39BqCuLAUn",
    "database": "CRYPTO_STREAM_DB",
    "schema": "PUBLIC",
    "warehouse": "COMPUTE_WH"
}
def insert_batch_to_snowflake(conn, batch_data):
    """Fonction pour insérer proprement le micro-batch dans Snowflake"""
    if not batch_data:
        return

    cursor = conn.cursor()
    try:
        # Préparation des données sous forme de tuples (chaîne JSON pour la colonne VARIANT)
        rows_to_insert = [(json.dumps(trade),) for trade in batch_data]
        
        # Requête d'insertion de masse (Bulk Insert)
        # Remplacer l'ancienne ligne 'sql = ...' par celle-ci :
        # Remplace ton ancienne ligne par celle-ci :
        # La bonne syntaxe Snowflake pour l'insertion en masse de JSON :
        # La syntaxe SQL standard et universelle pour Snowflake :
        # La syntaxe épurée au maximum (Laisse Snowflake gérer le type nativement)
        # La syntaxe d'insertion de masse compatible avec le mode Bulk d'executemany
        sql = "INSERT INTO CRYPTO_RAW_STREAM (SRC_DATA) SELECT PARSE_JSON($1) FROM VALUES (%s)"
        
        cursor.executemany(sql, rows_to_insert)
        conn.commit()
        print(f"[SNOWFLAKE] Succès : {len(batch_data)} transactions insérées avec succès !")
        
    except Exception as e:
        print(f"[SNOWFLAKE] Erreur lors de l'insertion du batch : {e}")
        conn.rollback()
    finally:
        cursor.close()

if __name__ == "__main__":
    print("[CONSUMER] Initialisation du Kafka Consumer et connexion Snowflake...")

    # 1. Connexion à Snowflake (Ré-indenté ici !)
    try:
        ctx = snowflake.connector.connect(**SNOWFLAKE_CONN_PARAMS)
        print("[SNOWFLAKE] Connexion établie avec succès.")
        
        # Changement dynamique de rôle pour utiliser le propriétaire de la table
        cursor_init = ctx.cursor()
        cursor_init.execute("USE ROLE SYSADMIN;")
        cursor_init.close()
        print("[SNOWFLAKE] Rôle SYSADMIN activé avec succès.")
        
    except Exception as e:
        print(f"[SNOWFLAKE] Échec de la connexion : {e}")
        exit(1)

    # 2. Connexion à Kafka
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=[KAFKA_BROKER],
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print(f"[CONSUMER] Écoute active sur le topic '{TOPIC_NAME}'...")

    batch = []
    batch_size_limit = 20
    last_flush_time = time.time()
    flush_interval = 3  # secondes

    try:
        for message in consumer:
            trade_data = message.value
            batch.append(trade_data)
            
            # Log de réception pour voir que le script vit !
            print(".", end="", flush=True) 

            current_time = time.time()
            # Déclenchement du Flush (micro-batching)
            if len(batch) >= batch_size_limit or (current_time - last_flush_time) >= flush_interval:
                print(f"\n--- [BATCH TRIGGERED] Traitement de {len(batch)} messages ---")
                
                # Envoi vers Snowflake
                insert_batch_to_snowflake(ctx, batch)
                
                # Réinitialisation
                batch = []
                last_flush_time = current_time

    except KeyboardInterrupt:
        print("\n[CONSUMER] Arrêt du consommateur.")
    finally:
        ctx.close()
        print("[SNOWFLAKE] Connexion fermée proprement.")