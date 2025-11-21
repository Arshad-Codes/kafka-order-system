"""
Kafka Message Viewer

Displays messages from Kafka topics in human-readable format.
"""

from confluent_kafka import avro
from confluent_kafka.avro import AvroConsumer
import sys

KAFKA_BROKER = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'

def view_messages(topic_name, max_messages=None):
    """View messages from a Kafka topic"""
    consumer_config = {
        'bootstrap.servers': KAFKA_BROKER,
        'schema.registry.url': SCHEMA_REGISTRY_URL,
        'group.id': 'message-viewer',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
    }
    
    consumer = AvroConsumer(consumer_config)
    consumer.subscribe([topic_name])
    
    print("=" * 80)
    print(f"📖 Viewing messages from topic: {topic_name}")
    print("=" * 80)
    print()
    
    message_count = 0
    
    try:
        while True:
            msg = consumer.poll(timeout=2.0)
            
            if msg is None:
                if message_count == 0:
                    print("ℹ️  No messages found in topic")
                break
            
            if msg.error():
                print(f"❌ Error: {msg.error()}")
                continue
            
            order = msg.value()
            message_count += 1
            
            print(f"📨 Message #{message_count}")
            print(f"   ├─ Partition: {msg.partition()}")
            print(f"   ├─ Offset: {msg.offset()}")
            print(f"   ├─ Order ID: {order['orderId']}")
            print(f"   ├─ Product: {order['product']}")
            print(f"   └─ Price: ${order['price']:.2f}")
            print()
            
            if max_messages and message_count >= max_messages:
                print(f"✅ Displayed {max_messages} messages (limit reached)")
                break
    
    except KeyboardInterrupt:
        print("\n⚠️ Viewer interrupted")
    
    finally:
        consumer.close()
        
        if message_count > 0:
            print("=" * 80)
            print(f"📊 Total messages displayed: {message_count}")
            print("=" * 80)


if __name__ == "__main__":
    topic = "orders-topic"
    max_msgs = None
    
    if len(sys.argv) > 1:
        topic = sys.argv[1]
    
    if len(sys.argv) > 2:
        try:
            max_msgs = int(sys.argv[2])
        except ValueError:
            print("⚠️ Second argument must be a number (max messages)")
            sys.exit(1)
    
    view_messages(topic, max_msgs)