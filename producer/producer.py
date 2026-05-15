import time
import json
import random
import yfinance as yf
from kafka import KafkaProducer

KAFKA_BROKER = 'kafka:9092'
TOPIC = 'stock_prices'

def get_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            return producer
        except Exception as e:
            print(f"Waiting for Kafka... {e}")
            time.sleep(5)

def fetch_price(ticker="AAPL"):
    try:
        stock = yf.Ticker(ticker)
        data = stock.history(period="1d", interval="1m")
        if not data.empty:
            return data['Close'].iloc[-1]
    except Exception as e:
        print(f"Error fetching data: {e}")
    return round(random.uniform(140.0, 160.0), 2) # Fallback mock data

if __name__ == "__main__":
    producer = get_producer()
    print("Producer connected to Kafka")
    ticker = "AAPL"
    
    while True:
        price = fetch_price(ticker)
        data = {
            'ticker': ticker,
            'price': float(price),
            'timestamp': time.time()
        }
        print(f"Producing: {data}")
        producer.send(TOPIC, data)
        time.sleep(5)
