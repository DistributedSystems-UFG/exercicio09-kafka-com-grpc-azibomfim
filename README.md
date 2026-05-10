# Monitoramento de Qualidade do Ar — Kafka + gRPC

Sistema distribuído para coleta, processamento e consulta de dados de qualidade do ar,
utilizando Kafka (pub-sub) e gRPC (cliente-servidor).

## Arquitetura

```
[1_sensor.py]  →  Kafka (leituras-ar)  →  [2_processor.py]
                                                  ↓
                                      Kafka (indices-qualidade)
                                                  ↓
                                          [3_server.py]
                                        (Kafka consumer + SQLite + gRPC)
                                                  ↑
                                          [4_client.py]
```

## Cenário

- **Sensor (1)**: Simula uma estação ambiental que detecta variações significativas
  (≥ 3 µg/m³) no nível de PM2.5 e CO2, publicando no tópico `leituras-ar`.
- **Processador (2)**: Consome leituras brutas, calcula a **média de PM2.5 das últimas
  2 horas** (janela deslizante) e classifica a qualidade do ar (BOA / MODERADA /
  RUIM_SENSIVEIS / RUIM). Publica resultados em `indices-qualidade`.
- **Servidor (3)**: Consome `indices-qualidade`, persiste em SQLite (estado atual +
  histórico) e expõe dois métodos gRPC:
  - `GetStationReport` — índice atual de uma estação
  - `GetStationHistory` — últimas N leituras históricas
- **Cliente (4)**: Consulta periodicamente o servidor gRPC exibindo relatório e histórico.

## Requisitos

- 5 máquinas AWS t3.small
- Todas compartilhando `/mnt/efs/fs1`
- Portas abertas: **9092** (Kafka) e **50051** (gRPC)

---

## Configuração

### Máquina 1 — Kafka Broker

```bash
cd /mnt/efs/fs1
sudo apt update && sudo apt install -y default-jdk
wget https://dlcdn.apache.org/kafka/4.2.0/kafka_2.13-4.2.0.tgz
tar -xzf kafka_2.13-4.2.0.tgz
cd kafka_2.13-4.2.0/
```

Edite `config/server.properties` e altere:
```
advertised.listeners=PLAINTEXT://3.82.236.30:5678,CONTROLLER://localhost:9093
```

```bash
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
bin/kafka-server-start.sh config/server.properties
```

Crie os tópicos:
```bash
bin/kafka-topics.sh --create --topic leituras-ar --bootstrap-server localhost:5678
bin/kafka-topics.sh --create --topic indices-qualidade --bootstrap-server localhost:5678
```

### Máquinas 2–5 — Dependências comuns

```bash
cd /mnt/efs/fs1
python3 -m venv venv && source venv/bin/activate
pip install confluent-kafka grpcio grpcio-tools
```

Compile o proto (necessário apenas uma vez):
```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. proto/airquality.proto
```

### Máquina 2 — Servidor gRPC

```bash
python 3_server.py
```

### Máquina 3 — Processador de Stream

```bash
python 2_processor.py
```

### Máquina 4 — Sensor (Produtor)

```bash
python 1_sensor.py
```

### Máquina 5 — Cliente gRPC

```bash
python 4_client.py
```
