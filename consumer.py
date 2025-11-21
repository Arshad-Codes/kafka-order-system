"""
Kafka Consumer with Avro Deserialization, Retry Logic, and DLQ

Key Features:
- Avro deserialization
- Real-time price aggregation (running average)
- Exponential backoff retry logic
- Dead Letter Queue for permanent failures
- Graceful shutdown handling
"""

import time
import random
from confluent_kafka import avro
from confluent_kafka.avro import AvroConsumer, AvroProducer
 
KAFKA_BROKER = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'

TOPIC_ORDERS = 'orders-topic'
TOPIC_DLQ = 'orders-dlq'
CONSUMER_GROUP = 'order-processors'

MAX_RETRIES = 3
RETRY_BACKOFF_BASE = 2
FAILURE_RATE = 0.5


class PriceAggregator:
    """Tracks running statistics for order prices"""
    
    def __init__(self):
        self.total_price = 0.0
        self.count = 0
        self.min_price = float('inf')
        self.max_price = 0.0
    
    def add_price(self, price):
        self.total_price += price
        self.count += 1
        self.min_price = min(self.min_price, price)
        self.max_price = max(self.max_price, price)
    
    def get_average(self):
        if self.count == 0:
            return 0.0
        return self.total_price / self.count
    
    def get_stats(self):
        return {
            'count': self.count,
            'average': self.get_average(),
            'min': self.min_price if self.count > 0 else 0.0,
            'max': self.max_price,
            'total': self.total_price
        }


aggregator = PriceAggregator()


value_schema = avro.load('schemas/order.avsc')

print("📋 Loaded Avro Schema for Consumer")
print()

dlq_producer_config = {
    'bootstrap.servers': KAFKA_BROKER,
    'schema.registry.url': SCHEMA_REGISTRY_URL,
    'client.id': 'dlq-producer',
}

dlq_producer = AvroProducer(dlq_producer_config, default_value_schema=value_schema)

print("🚀 DLQ Producer created")


consumer_config = {
    'bootstrap.servers': KAFKA_BROKER,
    'schema.registry.url': SCHEMA_REGISTRY_URL,
    'group.id': CONSUMER_GROUP,
    'client.id': 'order-consumer-1',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,
    'auto.commit.interval.ms': 5000,
}

consumer = AvroConsumer(consumer_config)
consumer.subscribe([TOPIC_ORDERS])

print("🚀 Consumer created successfully!")
print(f"   Connected to: {KAFKA_BROKER}")
print(f"   Consumer Group: {CONSUMER_GROUP}")
print(f"   Subscribed to: {TOPIC_ORDERS}")
print(f"   DLQ Topic: {TOPIC_DLQ}")
print()


def simulate_processing_failure():
    """Simulate random processing failures for testing"""
    return random.random() < FAILURE_RATE


def process_message(message, retry_count=0):
    """Process a message with retry logic"""
    order = message.value()
    
    try:
        if simulate_processing_failure():
            raise Exception(f"Simulated processing failure for order {order['orderId']}")
        
        order_id = order['orderId']
        product = order['product']
        price = order['price']
        
        aggregator.add_price(price)
        stats = aggregator.get_stats()
        
        print(f"✅ Processed Order:")
        print(f"   Order ID: {order_id}")
        print(f"   Product: {product}")
        print(f"   Price: ${price:.2f}")
        print(f"   📊 Running Average: ${stats['average']:.2f}")
        print(f"   📈 Total Orders: {stats['count']}")
        print(f"   📉 Min Price: ${stats['min']:.2f}")
        print(f"   📈 Max Price: ${stats['max']:.2f}")
        print()
        
        return True
        
    except Exception as e:
        print(f"❌ Processing failed for order {order['orderId']}: {e}")
        
        if retry_count < MAX_RETRIES:
            retry_count += 1
            backoff_time = RETRY_BACKOFF_BASE ** retry_count
            
            print(f"⏳ Retry {retry_count}/{MAX_RETRIES} after {backoff_time}s...")
            time.sleep(backoff_time)
            
            return process_message(message, retry_count)
        else:
            print(f"💀 Max retries exceeded. Sending to DLQ...")
            send_to_dlq(message, str(e))
            return False


def send_to_dlq(message, error_message):
    """Send a failed message to the Dead Letter Queue"""
    order = message.value()
    
    dlq_message = {
        'orderId': order['orderId'],
        'product': order['product'],
        'price': order['price']
    }
    
    try:
        dlq_producer.produce(
            topic=TOPIC_DLQ,
            value=dlq_message
        )
        dlq_producer.flush()
        
        print(f"📬 Message sent to DLQ:")
        print(f"   Order ID: {order['orderId']}")
        print(f"   Error: {error_message}")
        print(f"   DLQ Topic: {TOPIC_DLQ}")
        print()
        
    except Exception as e:
        print(f"❌ Failed to send message to DLQ: {e}")


# ============================================
# MAIN CONSUMER LOOP
# ============================================

print("=" * 60)
print("🎧 Consumer is listening for messages...")
print("=" * 60)
print()

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        
        if msg is None:
            
            continue
        
        if msg.error():
            print(f"❌ Consumer error: {msg.error()}")
            continue
        
        # Display received message metadata
        print(f"📥 Received message:")
        print(f"   Partition: {msg.partition()}")
        print(f"   Offset: {msg.offset()}")
        
        # Process message with retry logic
        process_message(msg)

except KeyboardInterrupt:
    print("\n⚠️ Consumer interrupted by user")

except Exception as e:
    print(f"\n❌ Consumer error: {e}")
    import traceback
    traceback.print_exc()

finally:
    # Clean shutdown
    print("\n🔌 Closing consumer...")
    consumer.close()
    
    print("\n📊 Final Statistics:")
    stats = aggregator.get_stats()
    print(f"   Total Orders Processed: {stats['count']}")
    print(f"   Average Price: ${stats['average']:.2f}")
    print(f"   Min Price: ${stats['min']:.2f}")
    print(f"   Max Price: ${stats['max']:.2f}")
    print(f"   Total Revenue: ${stats['total']:.2f}")
    print()