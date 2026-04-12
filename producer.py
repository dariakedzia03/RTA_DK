#kod nie będzie uruchamiany w notatniku, tylko zapisany do pliku i dopiero plik uruchamiamy
from kafka import KafkaProducer
import json, random, time
from datetime import datetime

#bootsrap_server czyli adres do kafki
producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    #przetwarzanie danych na json
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)


sklepy = ['Warszawa', 'Kraków', 'Gdańsk', 'Wrocław']
kategorie = ['elektronika', 'odzież', 'żywność', 'książki']

def generate_transaction():
    is_suspicious = random.random() < 0.05
    
    if is_suspicious:
        amount = round(random.uniform(3001.0, 5000.0), 2)
        category = 'elektronika'
        hour = random.randint(0, 5)
    else:
        amount = round(random.uniform(5.0, 3000.0), 2)
        category = random.choice(kategorie)
        hour = random.randint(6, 23)
    return {
        #jak mają wyglądać nasze dane
        'tx_id': f'TX{random.randint(1000,9999)}',
        'user_id': f'u{random.randint(1,20):02d}',
        'amount': round(random.uniform(5.0, 5000.0), 2),
        'store': random.choice(sklepy),
        'category': random.choice(kategorie),
        'timestamp': datetime.now().isoformat(),
    }
#generowanie 1000 transakcji
for i in range(1000):
    tx = generate_transaction()
    #do jakiego topicu wysyłamy
    producer.send('lab1', value=tx)
    print(f"[{i+1}] {tx['tx_id']} | {tx['amount']:.2f} PLN | {tx['store']}")
    #pozwala generować transakcje co jakiś czas
    time.sleep(0.5)

producer.flush()
#zamykamy połączenie
producer.close()
