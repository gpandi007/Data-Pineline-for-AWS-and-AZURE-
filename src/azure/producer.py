import json
import time
import random
try:
    from azure.eventhub import EventHubProducerClient, EventData
except ImportError:
    # Dummy mock if azure-eventhub is not installed
    class EventData:
        def __init__(self, data):
            pass
    class EventHubProducerClient:
        @classmethod
        def from_connection_string(cls, **kwargs):
            return cls()
        def create_batch(self):
            return MockBatch()
        def send_batch(self, batch):
            pass
        def close(self):
            pass
    class MockBatch:
        def add(self, data):
            pass

def main():
    # For Azure Event Hubs
    CONNECTION_STR = "Endpoint=sb://YOUR_EVENTHUB_NAMESPACE.servicebus.windows.net/;SharedAccessKeyName=YOUR_KEY_NAME;SharedAccessKey=YOUR_KEY;EntityPath=YOUR_EVENTHUB_NAME"
    EVENTHUB_NAME = "financial-trades"

    producer = EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        eventhub_name=EVENTHUB_NAME
    )

    print("Starting financial trade data simulation for Azure Event Hubs...")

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

        # Send to Event Hubs
        event_data_batch = producer.create_batch()
        event_data_batch.add(EventData(json.dumps(trade)))
        producer.send_batch(event_data_batch)

        print(f"Sent to Azure Event Hubs: {trade}")

        # Simulating high frequency
        time.sleep(0.01)

    producer.close()

if __name__ == "__main__":
    main()
