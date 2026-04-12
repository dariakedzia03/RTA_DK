from kafka import KafkaConsumer
import json

# Konfiguracja konsumenta
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='localhost:9092',  # Zmień na 'broker:9092' jeśli używasz sieci Dockera
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

    for message in consumer:
        tx = message.value
        amount = tx.get('amount', 0)
        
        # Logika przypisywania poziomu ryzyka
        if amount > 3000:
            risk_level = "HIGH"
        elif amount > 1000:
            risk_level = "MEDIUM"
        else:
            risk_level = "LOW"
