"""
Kafka Producer with Avro Serialization

This producer generates random order messages and sends them to Kafka.
Each message is serialized using Avro format for efficiency and validation.

Key Features:
- Random order generation
- Avro serialization (compact binary format)
- Automatic schema validation
- Delivery confirmation callbacks
- Error handling
"""

import time
import random
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer

KAFKA_BROKER = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'
TOPIC_NAME = 'orders-topic'

PRODUCTS = [
    "Laptop",
    "Wireless Mouse",
    "Mechanical Keyboard",
    "USB-C Hub",
    "Monitor 27-inch",
    "Webcam HD",
    "Headphones",
    "External SSD 1TB",
    "Phone Charger",
    "HDMI Cable"
]

PRICE_RANGE = (9.99, 1999.99)
NUM_MESSAGES = 50
MESSAGE_DELAY = 1


def delivery_report(err, msg):
    """Called after each message delivery attempt"""
    if err is not None:
        print(f'❌ Message delivery FAILED: {err}')
    else:
        print(f'✅ Message delivered to:')
        print(f'   Topic: {msg.topic()}')
        print(f'   Partition: {msg.partition()}')
        print(f'   Offset: {msg.offset()}')
        print(f'   Key: {msg.key().decode("utf-8") if msg.key() else None}')
        print()


value_schema = avro.load('schemas/order.avsc')

print("📋 Loaded Avro Schema:")
print(f"   Name: {value_schema.name}")
print(f"   Namespace: {value_schema.namespace}")
print(f"   Fields: {[field.name for field in value_schema.fields]}")
print()


producer_config = {
    'bootstrap.servers': KAFKA_BROKER,
    'schema.registry.url': SCHEMA_REGISTRY_URL,
    'client.id': 'order-producer',
    'compression.type': 'snappy',
    'acks': 'all',  # Wait for all replicas
    'retries': 3,
    'retry.backoff.ms': 1000,
}

producer = AvroProducer(producer_config, default_value_schema=value_schema)

print("🚀 Producer created successfully!")
print(f"   Connected to: {KAFKA_BROKER}")
print(f"   Schema Registry: {SCHEMA_REGISTRY_URL}")
print(f"   Target Topic: {TOPIC_NAME}")
print()


def generate_order(order_num):
    """Generate a random order message"""
    return {
        'orderId': str(1000 + order_num),
        'product': random.choice(PRODUCTS),
        'price': round(random.uniform(*PRICE_RANGE), 2)
    }


print(f"📦 Starting to produce {NUM_MESSAGES} orders...")
print(f"   Publishing to topic: {TOPIC_NAME}")
print(f"   Delay between messages: {MESSAGE_DELAY}s")
print("=" * 60)
print()

try:
    for i in range(NUM_MESSAGES):
        order_data = generate_order(i + 1)
        
        print(f"📤 Producing message {i + 1}/{NUM_MESSAGES}:")
        print(f"   Order ID: {order_data['orderId']}")
        print(f"   Product: {order_data['product']}")
        print(f"   Price: ${order_data['price']:.2f}")
        
        producer.produce(
            topic=TOPIC_NAME,
            value=order_data,
            callback=delivery_report
        )
        
        producer.poll(0)
        time.sleep(MESSAGE_DELAY)
    
    print("\n⏳ Waiting for all messages to be delivered...")
    producer.flush()
    
    print("\n" + "=" * 60)
    print(f"✅ Successfully produced {NUM_MESSAGES} messages!")
    print("=" * 60)

except KeyboardInterrupt:
    print("\n⚠️ Producer interrupted by user")
    print("Flushing remaining messages...")
    producer.flush()

except Exception as e:
    print(f"\n❌ Error occurred: {e}")
    import traceback
    traceback.print_exc()

finally:
    print("\n🔌 Closing producer connection...")