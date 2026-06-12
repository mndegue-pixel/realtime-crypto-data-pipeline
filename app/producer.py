import json
import time
from kafka import KafkaProducer
from websocket import create_connection

# ==========================================
# CONFIGURATION
# ==========================================
KAFKA_BROKER = "kafka:29092"  # <-- On repasse sur le réseau interne Docker
TOPIC_NAME = "crypto-trades"

# Flux WebSocket public de Binance pour les transactions en direct (BTC/USDT)
BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@trade"

if __name__ == "__main__":
    print("[PRODUCER] Initialisation du Kafka Producer...")
    
    # Connexion à notre broker Kafka Docker
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print("[PRODUCER] Connecté à Kafka avec succès.")
    except Exception as e:
        print(f"[PRODUCER] Échec de connexion Kafka : {e}")
        exit(1)

    print(f"[PRODUCER] Connexion au flux en direct Binance : {BINANCE_WS_URL}")
    
    try:
        ws = create_connection(BINANCE_WS_URL)
        print("[PRODUCER] Flux Binance actif ! Envoi des données vers Kafka...")
        
        while True:
            # Réception du message brut de Binance
            result = ws.recv()
            data = json.loads(result)
            
            # Formater les données de Binance pour coller EXACTEMENT à notre table Snowflake
            formatted_trade = {
                "trade_id": str(data["t"]),         # ID unique de la transaction
                "pair": "BTC-USDT",                 # Paire de devises
                "price": float(data["p"]),          # Prix du Bitcoin
                "volume": float(data["q"]),         # Quantité échangée
                "side": "buy" if data["m"] else "sell", # True = Acheteur fait le prix (Sell), False = (Buy)
                "timestamp": time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(data["T"] / 1000))
            }
            
            # Envoi dans le topic Kafka
            producer.send(TOPIC_NAME, formatted_trade)
            
            # Petit log rapide pour voir le prix défiler en direct dans ton terminal
            print(f"[BINANCE] BTC-USDT Price: {formatted_trade['price']} | Vol: {formatted_trade['volume']} -> Pushed to Kafka")
            
    except KeyboardInterrupt:
        print("\n[PRODUCER] Arrêt du script.")
    except Exception as e:
        print(f"\n[PRODUCER] Erreur durant le streaming : {e}")
    finally:
        ws.close()
        producer.close()