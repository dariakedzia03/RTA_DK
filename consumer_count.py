from kafka import KafkaConsumer
from collections import Counter, defaultdict
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='count-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

store_counts = Counter()
total_amount = defaultdict(float)
msg_count = 0

for message in consumer:
    tx = message.value
    store = tx['store']
    amount = tx['amount']
    store_counts[store] += 1
    total_amount[store] += amount
    msg_count=msg_count+1
    if msg_count%10==0:
        print(f"\n--- RAPORT (po {msg_count} transakcjach) ---")
        print(f"{'SKLEP':<15} | {'LICZBA TX':<10} | {'SUMA SPRZEDAŻY':<15}")

