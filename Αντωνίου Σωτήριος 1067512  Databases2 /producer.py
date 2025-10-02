from uxsim import *
import pandas as pd
from kafka import KafkaProducer
import json
import time
from datetime import datetime, timedelta

# Συνάρτηση για τη δημιουργία του Kafka producer
def create_kafka_producer(bootstrap_servers='localhost:9092'):
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

# Συνάρτηση για την αποστολή δεδομένων στον Kafka
def send_vehicle_data(producer, topic, vehicle_data, start_time):
    current_time = datetime.now()
    elapsed_time = (current_time - start_time).total_seconds()

    # Filter active vehicles (not waiting at the origin node)
    active_vehicles = vehicle_data[vehicle_data['link'] != 'waiting_at_origin_node']
    active_vehicles = active_vehicles[active_vehicles['t'] <= elapsed_time]

    for _, row in active_vehicles.iterrows():
        message = {
            "name": row['name'],
            "origin": row['orig'],
            "destination": row['dest'],
            "time": (start_time + timedelta(seconds=row['t'])).strftime('%Y-%m-%d %H:%M:%S'),
            "link": row['link'],
            "position": row['x'],
            "spacing": row['s'],
            "speed": row['v']
        }
        producer.send(topic, value=message)
        #print(f"Sent: {message}")

    # Print a summary instead of individual messages
    print(f"Produced {len(active_vehicles)} messages to Kafka at {current_time}")

if __name__ == "__main__":
    # Define the main simulation
    W = World(
        name="",    # Scenario name
        deltan=5,   # Simulation aggregation unit delta n
        tmax=1200,  # Total simulation time (s)
        print_mode=1, save_mode=0, show_mode=1,    # Various options
        random_seed= None,    # Set the random seed
        duo_update_time= 600
    )

    # Define the scenario
    # Create nodes
    W.addNode(name="orig1", x=0, y=0)
    W.addNode("orig2", 0, 2)
    W.addNode("merge", 1, 1)
    W.addNode("dest", 2, 1)
    # Create links between nodes
    W.addLink(name="link1", start_node="orig1", end_node="merge",
              length=1000, free_flow_speed=20, number_of_lanes=1)
    W.addLink("link2", "orig2", "merge", length=1000, free_flow_speed=20, number_of_lanes=1)
    W.addLink("link3", "merge", "dest", length=1000, free_flow_speed=20, number_of_lanes=1)
    ## Create OD traffic demand between nodes
    W.adddemand(orig="orig1", dest="dest", t_start=0, t_end=1000, flow=0.45)
    W.adddemand("orig2", "dest", 400, 1000, 0.6)

    # Run the simulation to the end
    W.exec_simulation()

    # Use the vehicles_to_pandas function to get vehicle data as a DataFrame
    vehicle_df = W.analyzer.vehicles_to_pandas()
    vehicle_df.to_csv('simulation_data.csv', index=False)

    # Producer creation
    producer = create_kafka_producer()

    # Topic
    topic = 'vehicle_positions'

    # Timestamp
    start_time = datetime.now()

    # Send data every N sec
    N = 5
    try:
        while True:
            send_vehicle_data(producer, topic, vehicle_df, start_time)
            time.sleep(N)
    except KeyboardInterrupt:
        print("Producer stopped.")

    # close producer
    producer.flush()
    producer.close()

    # Print summary of simulation result
    W.analyzer.print_simple_stats()

    # Visualize snapshots of network traffic state for several timesteps
    W.analyzer.network(100, detailed=1, network_font_size=12)
    W.analyzer.network(600, detailed=1, network_font_size=12)
    W.analyzer.network(800, detailed=1, network_font_size=12)