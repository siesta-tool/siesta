#!/bin/bash
set -e

# Kafka exits if ZooKeeper does not answer within its connection timeout, so wait for it first.
ZOOKEEPER=${KAFKA_ZOOKEEPER_CONNECT%%[,/]*}
echo "Waiting for ZooKeeper at $ZOOKEEPER..."
until timeout 2 bash -c "</dev/tcp/${ZOOKEEPER%:*}/${ZOOKEEPER##*:}" 2>/dev/null; do
    sleep 2
done

# Address advertised to clients outside the Docker network: the default Docker bridge,
# which siesta/core/sparkManager.py also uses. Set HOST_IP to override it.
HOST_IP=${HOST_IP:-172.17.0.1}
echo "Host IP: $HOST_IP"

# Replace placeholder in KAFKA_ADVERTISED_LISTENERS
if [[ "$KAFKA_ADVERTISED_LISTENERS" == *"ADVERTISED_HOST_IP"* ]]; then
    export KAFKA_ADVERTISED_LISTENERS=${KAFKA_ADVERTISED_LISTENERS/ADVERTISED_HOST_IP/$HOST_IP}
    echo "Configured KAFKA_ADVERTISED_LISTENERS: $KAFKA_ADVERTISED_LISTENERS"
fi

# Start Kafka in the background
/usr/bin/start-kafka.sh &
KAFKA_PID=$!

# Wait for Kafka to be ready on the INSIDE listener
echo "Waiting for Kafka to be ready..."
RETRIES=30
until kafka-topics.sh --bootstrap-server localhost:9093 --list &>/dev/null || [ $RETRIES -eq 0 ]; do
    if ! kill -0 $KAFKA_PID 2>/dev/null; then
        echo "ERROR: Kafka exited during startup"
        exit 1
    fi
    echo "Waiting for Kafka... ($RETRIES retries left)"
    sleep 3
    RETRIES=$((RETRIES - 1))
done

if [ $RETRIES -eq 0 ]; then
    echo "ERROR: Kafka failed to start"
    exit 1
fi

echo "Kafka is ready!"

# Create default topics from KAFKA_CREATE_TOPICS environment variable
if [ ! -z "$KAFKA_CREATE_TOPICS" ]; then
    echo "creating topics: $KAFKA_CREATE_TOPICS"
    IFS=',' read -ra TOPICS <<< "$KAFKA_CREATE_TOPICS"
    for TOPIC_CONFIG in "${TOPICS[@]}"; do
        IFS=':' read -ra TOPIC_PARTS <<< "$TOPIC_CONFIG"
        TOPIC_NAME=${TOPIC_PARTS[0]}
        PARTITIONS=${TOPIC_PARTS[1]:-1}
        REPLICATION=${TOPIC_PARTS[2]:-1}
        
        echo "Creating topic: $TOPIC_NAME (partitions: $PARTITIONS, replication: $REPLICATION)"
        kafka-topics.sh --bootstrap-server localhost:9093 \
            --create \
            --if-not-exists \
            --topic "$TOPIC_NAME" \
            --partitions "$PARTITIONS" \
            --replication-factor "$REPLICATION" 2>&1
    done
    
    echo "Topics created successfully!"
    kafka-topics.sh --bootstrap-server localhost:9093 --list
fi

# Wait for Kafka process
wait $KAFKA_PID
