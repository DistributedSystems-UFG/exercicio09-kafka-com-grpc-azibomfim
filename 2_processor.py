import json
from collections import deque
from datetime import datetime, timedelta
from confluent_kafka import Consumer, Producer

KAFKA_BROKER = '3.82.236.30:5678'
TOPIC_IN = 'leituras-ar'
TOPIC_OUT = 'indices-qualidade'

consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': 'grupo-processamento-ar',
    'auto.offset.reset': 'latest'
})
producer = Producer({'bootstrap.servers': KAFKA_BROKER})

consumer.subscribe([TOPIC_IN])

# Janela deslizante de 2 horas por estação
historico = {}   # station_id -> deque de (timestamp, pm25)

def classificar_qualidade(pm25_medio):
    """Classifica a qualidade do ar baseado na média de PM2.5 (padrão OMS)."""
    if pm25_medio <= 12.0:
        return "BOA"
    elif pm25_medio <= 35.4:
        return "MODERADA"
    elif pm25_medio <= 55.4:
        return "RUIM_SENSIVEIS"
    else:
        return "RUIM"

print("Processador de qualidade do ar iniciado. Aguardando leituras...")

while True:
    msg = consumer.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        print(f"[Processador] Erro Kafka: {msg.error()}")
        continue

    data = json.loads(msg.value().decode('utf-8'))
    station = data['station_id']
    ts = datetime.fromisoformat(data['timestamp'])

    if station not in historico:
        historico[station] = deque()

    historico[station].append((ts, data['pm25']))

    # Remove leituras mais antigas que 2 horas
    limite = datetime.now() - timedelta(hours=2)
    while historico[station] and historico[station][0][0] < limite:
        historico[station].popleft()

    valores_pm25 = [v for _, v in historico[station]]
    media_pm25 = round(sum(valores_pm25) / len(valores_pm25), 2)
    qualidade = classificar_qualidade(media_pm25)

    evento = {
        'station_id': station,
        'pm25_media_2h': media_pm25,
        'co2_ppm': data['co2_ppm'],
        'qualidade': qualidade,
        'total_leituras': len(valores_pm25),
        'timestamp': data['timestamp']
    }

    producer.produce(
        TOPIC_OUT,
        key=station,
        value=json.dumps(evento).encode('utf-8')
    )
    producer.flush()

    print(f"[Processador] {station} | Média PM2.5 (2h): {media_pm25} µg/m³ | Qualidade: {qualidade}")
