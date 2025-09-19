
import os, json, threading, time
from typing import Optional, Callable
from confluent_kafka import Producer, Consumer, KafkaError

ENABLE_KAFKA = os.getenv("ENABLE_KAFKA","false").lower() in ("1","true","yes")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP","")
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME","")
KAFKA_PASSWORD = os.getenv("KAFKA_PASSWORD","")
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_MECHANISM","PLAIN")  # or SCRAM-SHA-512
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL","SASL_SSL")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC","concierge.events")
KAFKA_GROUP = os.getenv("KAFKA_GROUP","concierge-demo-group")

_producer: Optional[Producer] = None
_consumer: Optional[Consumer] = None

def _producer_conf():
    return {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "security.protocol": KAFKA_SECURITY_PROTOCOL,
        "sasl.mechanisms": KAFKA_SASL_MECHANISM,
        "sasl.username": KAFKA_USERNAME,
        "sasl.password": KAFKA_PASSWORD,
        "client.id": "replit-concierge",
        "acks": "all",
    }

def _consumer_conf():
    return {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "security.protocol": KAFKA_SECURITY_PROTOCOL,
        "sasl.mechanisms": KAFKA_SASL_MECHANISM,
        "sasl.username": KAFKA_USERNAME,
        "sasl.password": KAFKA_PASSWORD,
        "group.id": KAFKA_GROUP,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    }

def init_producer():
    global _producer
    if not ENABLE_KAFKA or _producer is not None:
        return _producer
    _producer = Producer(_producer_conf())
    return _producer

def publish(event_type: str, payload: dict):
    if not ENABLE_KAFKA:
        return
    p = _producer or init_producer()
    if not p:
        return
    val = json.dumps({"type": event_type, "payload": payload}).encode("utf-8")
    try:
        p.produce(KAFKA_TOPIC, key=event_type, value=val)
        p.poll(0)
    except BufferError:
        p.flush(2)
        p.produce(KAFKA_TOPIC, key=event_type, value=val)

def init_consumer(rebroadcast: Optional[Callable[[dict], None]] = None):
    global _consumer
    if not ENABLE_KAFKA or _consumer is not None:
        return _consumer
    _consumer = Consumer(_consumer_conf())
    _consumer.subscribe([KAFKA_TOPIC])
    def loop():
        while True:
            try:
                msg = _consumer.poll(1.0)
                if msg is None: 
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        # log/ignore in demo
                        pass
                    continue
                data = msg.value()
                if not data:
                    continue
                try:
                    evt = json.loads(data.decode("utf-8"))
                    if rebroadcast:
                        rebroadcast(evt)
                except Exception:
                    pass
            except Exception:
                time.sleep(1)
    t = threading.Thread(target=loop, daemon=True)
    t.start()
    return _consumer
