# Kafka Order Processing System

A robust Kafka-based order processing system featuring Avro serialization, retry logic with exponential backoff, Dead Letter Queue (DLQ) handling, and real-time price aggregation.

## 🌟 Features

- **Avro Serialization**: Efficient binary serialization with schema validation
- **Retry Logic**: Exponential backoff retry mechanism for transient failures
- **Dead Letter Queue (DLQ)**: Permanent failure handling for unprocessable messages
- **Real-time Analytics**: Running price statistics (average, min, max, total)
- **Docker Compose**: Easy setup with Kafka, Zookeeper, and Schema Registry
- **Graceful Shutdown**: Proper resource cleanup and final statistics reporting

## 📋 Prerequisites

- Python 3.8+
- Docker and Docker Compose
- Git

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/YOUR_USERNAME/kafka-order-system.git
cd kafka-order-system
```

### 2. Start Kafka Infrastructure

```bash
docker-compose up -d
```

Wait 30-60 seconds for all services to start. Verify with:

```bash
docker-compose ps
```

### 3. Install Python Dependencies

```bash
pip install -r requirements.txt
```

### 4. Register Avro Schema

```bash
python register_schema.py
```

### 5. Create Kafka Topics

```bash
# Create main orders topic
docker exec -it kafka kafka-topics --create \
  --topic orders-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

# Create Dead Letter Queue topic
docker exec -it kafka kafka-topics --create \
  --topic orders-dlq \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### 6. Run the System

**Terminal 1 - Start Consumer:**
```bash
python consumer.py
```

**Terminal 2 - Start Producer:**
```bash
python producer.py
```

## 📁 Project Structure

```
kafka-order-system/
│
├── schemas/
│   └── order.avsc              # Avro schema definition
│
├── consumer.py                 # Consumer with retry & DLQ logic
├── producer.py                 # Producer with Avro serialization
├── register_schema.py          # Schema registry setup
├── view_messages.py            # Message viewer utility
├── docker-compose.yml          # Kafka infrastructure
├── requirements.txt            # Python dependencies
└── README.md                   # This file
```

## 🔧 Configuration

### Consumer Settings (`consumer.py`)

```python
MAX_RETRIES = 3                 # Maximum retry attempts
RETRY_BACKOFF_BASE = 2          # Exponential backoff base (seconds)
FAILURE_RATE = 0.5              # Simulated failure rate (50%)
CONSUMER_GROUP = 'order-processors'
```

### Producer Settings (`producer.py`)

```python
NUM_MESSAGES = 50               # Number of messages to produce
MESSAGE_DELAY = 1               # Delay between messages (seconds)
COMPRESSION_TYPE = 'snappy'     # Message compression
```

## 📊 Consumer Output Example

```
✅ Processed Order:
   Order ID: 1001
   Product: Laptop
   Price: $1299.99
   📊 Running Average: $654.50
   📈 Total Orders: 25
   📉 Min Price: $9.99
   📈 Max Price: $1999.99
```

## 🛠️ Utilities

### View Messages in Topic

```bash
# View all messages
python view_messages.py orders-topic

# View first 10 messages
python view_messages.py orders-topic 10

# View DLQ messages
python view_messages.py orders-dlq
```

### List Topics

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Describe Topic

```bash
docker exec -it kafka kafka-topics --describe \
  --topic orders-topic \
  --bootstrap-server localhost:9092
```

### Check Consumer Groups

```bash
docker exec -it kafka kafka-consumer-groups --list \
  --bootstrap-server localhost:9092

docker exec -it kafka kafka-consumer-groups --describe \
  --group order-processors \
  --bootstrap-server localhost:9092
```

## 🔍 Monitoring

### Schema Registry API

```bash
# List all subjects
curl http://localhost:8081/subjects

# Get schema for orders topic
curl http://localhost:8081/subjects/orders-topic-value/versions/latest
```

### Kafka Manager (Optional)

Add to `docker-compose.yml` for web UI:

```yaml
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
```

## 🧪 Testing

### Test Retry Logic

The consumer simulates failures at a 50% rate. Watch the console for:
- ❌ Initial failure
- ⏳ Retry attempts with backoff
- 💀 DLQ routing after max retries

### Verify DLQ Messages

```bash
python view_messages.py orders-dlq
```

## 🛑 Shutdown

```bash
# Stop consumer/producer (Ctrl+C in terminals)

# Stop Docker containers
docker-compose down

# Remove volumes (WARNING: deletes all data)
docker-compose down -v
```

## 📦 Avro Schema

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.bigdata.kafka",
  "fields": [
    {"name": "orderId", "type": "string"},
    {"name": "product", "type": "string"},
    {"name": "price", "type": "float"}
  ]
}
```


## 📚 Technologies Used

- **Apache Kafka**: Distributed streaming platform
- **Confluent Schema Registry**: Schema management for Avro
- **Apache Avro**: Binary serialization format
- **Docker Compose**: Container orchestration
- **Python**: confluent-kafka-python library
