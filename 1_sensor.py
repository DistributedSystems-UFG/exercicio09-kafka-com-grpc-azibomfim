import json
import time
import random
from confluent_kafka import Producer
from datetime import datetime

# Configuração do Kafka
KAFKA_BROKER = '3.82.236.30:5678'
TOPIC = 'leituras-ar'
STATION_ID = 'ESTACAO-CENTRO-01'

producer = Producer({'bootstrap.servers': KAFKA_BROKER})

print(f"Iniciando estação de monitoramento: {STATION_ID}")

prev_pm25 = random.uniform(10.0, 50.0)

while True:
    # Simula variação significativa no sensor de partículas finas (PM2.5)
    delta = random.uniform(-8.0, 8.0)
    pm25 = max(0.0, prev_pm25 + delta)

    # Só publica se houver variação significativa (>= 3 µg/m³)
    if abs(delta) >= 3.0:
        reading = {
            'station_id': STATION_ID,
            'pm25': round(pm25, 2),        # Partículas finas µg/m³
            'co2_ppm': round(random.uniform(400, 1200), 1),   # CO2 em ppm
            'timestamp': datetime.now().isoformat()
        }

        producer.produce(
            TOPIC,
            key=STATION_ID,
            value=json.dumps(reading).encode('utf-8')
        )
        producer.flush()

        print(f"[Sensor] Leitura publicada: PM2.5={reading['pm25']} µg/m³ | CO2={reading['co2_ppm']} ppm")
        prev_pm25 = pm25

    time.sleep(2)
