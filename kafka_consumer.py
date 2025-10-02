from confluent_kafka import Consumer, KafkaException, KafkaError

# Define the consumer settings
consumer_config = {
    'bootstrap.servers': 'localhost:9092',   # Kafka server address
    'group.id': 'vehicle_positions_group',     # Consumer group ID
    'auto.offset.reset': 'earliest',           # Start reading from the earliest message
}

# Create the Kafka consumer instance
consumer = Consumer(consumer_config)

# Subscribe to the "vehicle_positions" topic
consumer.subscribe(['vehicle_positions'])

# Function to process messages
def consume_messages():
    try:
        while True:
            msg = consumer.poll(timeout=1)  # Timeout of 1 second
            if msg is None:
                continue  # No message available within timeout
            elif msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"End of partition reached {msg.partition}, offset {msg.offset}")
                else:
                    raise KafkaException(msg.error())
            else:
                print(f"Received message: {msg.value().decode('utf-8')}")  # Print message content

    except KeyboardInterrupt:
        print("Consumer interrupted")

    finally:
        # Close the consumer when done
        consumer.close()

# Start consuming messages
if __name__ == "__main__":
    consume_messages()
