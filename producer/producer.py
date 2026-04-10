import time
import json
import uuid
from confluent_kafka import Producer
import fastavro
import io
from datetime import datetime

KAFKA_CONFIG = {'bootstrap.servers': 'localhost:9092',}
TOPIC = 'ingestion-topic'
SCHEMA_PATH = '../schemas/document.avsc'

schema = fastavro.schema.load_schema(SCHEMA_PATH)

def serialize_avro(data, schema):
    bytes_writer = io.BytesIO()
    fastavro.schemaless_writer(bytes_writer, schema, data)
    return bytes_writer.getvalue()

def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

producer = Producer(KAFKA_CONFIG)

def stream_data():
    try:
        while True:
            data={
                'document_id': str(uuid.uuid4()),
                'content':"wamiqa is my celebrity crush",
                'source': "secret_source",
                "timestamp": int(datetime.utcnow().timestamp())
            }

            binary_data = serialize_avro(data, schema)

            producer.produce(TOPIC, value=binary_data, callback=delivery_report)
            producer.flush()

            time.sleep(3)
    except KeyboardInterrupt:
        print("Producer stopped...")
        
    
if __name__ == "__main__":
    stream_data()