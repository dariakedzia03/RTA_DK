from kafka import KafkaConsumer, KafkaProducer
import json
from datetime import datetime
consumer = KafkaConsumer('lab1', bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', group_id='scoring-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')))

alert_producer = KafkaProducer(bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

# TWÓJ KOD
# Dla każdej transakcji: scoruj, jeśli >= 3: wyślij do 'alerts' i wypisz ALERT
def score_transaction(tx):
    score = 0
    rules = []

    # R1
    if tx["amount"] > 3000:
        score += 3
        rules.append("R1")
    # R2
    if tx["category"] == "elektronika" and tx["amount"] > 1500:
        score += 2
        rules.append("R2")
    # R3
    hour = datetime.fromisoformat(tx["timestamp"]).hour
    if hour < 6:
        score += 2
        rules.append("R3")

    return score, rules

for message in consumer:
    tx = message.value
    score, rules = score_transaction(tx)
    if score >= 3:
        alert = {
            "tx_id": tx.get("tx_id"),
            "score": score,
            "rules_triggered": rules,
            "original_tx": tx
        }
        # wysyłka do Kafka (topic: alerts)
        alert_producer.send('alerts', alert)
        # log
        print(f"🚨 ALERT: {alert}")
