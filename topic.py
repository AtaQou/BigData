from kafka.admin import KafkaAdminClient, NewTopic

# Connect to Kafka broker
admin_client = KafkaAdminClient(
    bootstrap_servers="localhost:9092",  # Kafka broker address
    client_id='test'
)

# Create a new topic
topic = NewTopic(name="vehicle_positions", num_partitions=1, replication_factor=1)
admin_client.create_topics(new_topics=[topic], validate_only=False)

print("Topic 'vehicle_positions' created successfully.")



