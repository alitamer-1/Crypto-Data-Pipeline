import json
import time
import requests
from kafka import KafkaProducer
import os


BINANCE_API_URL = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"
KAFKA_BROKER = "127.0.0.1:9092"
TOPIC_NAME = 'crypto_prices'

producer = KafkaProducer(bootstrap_servers = ["127.0.0.1:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC_NAME = "crypto_prices"
def getCryptoPrices(): 
    headers = {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36'
    }
    
    try:
        response = requests.get(BINANCE_API_URL, headers=headers, timeout=10)
        response.raise_for_status() 
        data = response.json()
        
        return {
            'symbol': data['symbol'],
            'price': float(data['price']),
            'timestamp': time.time()
        }
    except Exception as e:
        print(f"API Error: {e}")
        return None
print("Kafka Producer started. Sending live data to Kafka...")
try:
    while True:
        price_data = getCryptoPrices()
        if price_data:
            producer.send(TOPIC_NAME, value=price_data)
            print(f"Sent succesfully: {price_data}")

        time.sleep(3)
except KeyboardInterrupt:
    print("Producer stopped.")
finally:
    producer.close()  