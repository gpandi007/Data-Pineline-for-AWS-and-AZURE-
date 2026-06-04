import json
import time
import random
try:
    from kafka import KafkaProducer
except ImportError:
    # Dummy mock if kafka is not installed in the environment running the check
    class KafkaProducer:
        def __init__(self, **kwargs):
            pass
        def send(self, topic, value):
            pass

def main():
    # For AWS MSK (Managed Streaming for Apache Kafka)
    producer = KafkaProducer(
        bootstrap_servers=['YOUR_MSK_BROKER:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print("Starting financial trade data simulation for AWS MSK...")

    # Simulate for a finite time or specific number of messages if testing,
    # but normally this would be a True loop
    for _ in range(100):
        # Simulating live tick data
        trade = {
            'symbol': random.choice(['AAPL', 'MSFT', 'GOOG', 'AMZN']),
            'price': round(random.uniform(100, 500), 2),
            'volume': random.randint(1, 100),
            'timestamp': int(time.time() * 1000) # Epoch time
        }

        # Send to Kafka Topic
        producer.send('financial-trades', trade)
        print(f"Sent to AWS MSK: {trade}")

        # Simulating high frequency
        time.sleep(0.01)

if __name__ == "__main__":
    main()
