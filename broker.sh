#!/bin/bash
set -e

TOPICS=("tasks" "results" "heartbeats")
CONTAINER_IMAGE="confluentinc/cp-kafka:latest"
CONTAINER_NAME="image_pipeline_kafka"
ADVERTISED_HOST=${1:-localhost}
KAFKA_PORT=${2:-9092}

if ! command -v docker &>/dev/null; then
    echo "Docker not installed"
    exit 1
fi

if ! docker info &>/dev/null; then
    echo "Docker daemon not running"
    echo "Start it with: sudo systemctl start docker"
    exit 1
fi

echo "Checking if Kafka container already exists..."
if docker ps -a --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
    echo "Stopping and removing existing container for clean restart..."
    docker stop "$CONTAINER_NAME" >/dev/null 2>&1 || true
    docker rm "$CONTAINER_NAME" >/dev/null 2>&1 || true
fi

echo "Pulling Kafka image if not present..."
docker pull $CONTAINER_IMAGE >/dev/null

echo "Starting fresh Kafka broker"
docker run -d \
    --name $CONTAINER_NAME \
    -p $KAFKA_PORT:9092 \
    -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://$ADVERTISED_HOST:$KAFKA_PORT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_MIN_INSYNC_REPLICAS=1 \
    -e KAFKA_LOG_RETENTION_HOURS=1 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
    -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
    -e KAFKA_MESSAGE_MAX_BYTES=10485760 \
    -e KAFKA_REPLICA_FETCH_MAX_BYTES=10485760 \
    $CONTAINER_IMAGE

echo -n "Waiting for Kafka to be ready"
for i in {1..60}; do
    if docker exec "$CONTAINER_NAME" \
        kafka-topics --bootstrap-server localhost:9092 --list &>/dev/null; then
        echo -e "\nKafka is up"
        break
    fi
    echo -n "."
    sleep 2
    if [ $i -eq 60 ]; then
        echo -e "\nKafka did not start in time"
        docker logs "$CONTAINER_NAME" --tail 50
        exit 1
    fi
done

echo "Creating Kafka topics..."
for topic in "${TOPICS[@]}"; do
    if docker exec $CONTAINER_NAME kafka-topics --list \
        --bootstrap-server localhost:9092 2>/dev/null | grep -q "^${topic}$"; then
        echo "Topic '$topic' already exists"
    else
        PARTITIONS=1
        [ "$topic" != "heartbeats" ] && PARTITIONS=2
        docker exec $CONTAINER_NAME kafka-topics \
            --create \
            --topic $topic \
            --bootstrap-server localhost:9092 \
            --partitions $PARTITIONS \
            --replication-factor 1 \
            --if-not-exists >/dev/null 2>&1
        echo "Created topic '$topic'"
    fi
done

echo "Kafka broker ready at: $ADVERTISED_HOST:$KAFKA_PORT"
