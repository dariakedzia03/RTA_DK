from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'lab1',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

for message in consumer:
    #print(message.value) wtedy tylko będzie nasz słownik pokazywany
    if message.value['amount'] > 1000:
        print(f"alert {message.value}")
