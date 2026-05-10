import grpc
import json
import sqlite3
import threading
from concurrent import futures
from confluent_kafka import Consumer

import proto.airquality_pb2 as pb2
import proto.airquality_pb2_grpc as pb2_grpc

KAFKA_BROKER = '3.82.236.30:5678'
GRPC_PORT = '[::]:5679'
DB_FILE = 'airquality.db'

# ── Banco de dados ──────────────────────────────────────────────────────────

def inicializar_banco():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    cur = conn.cursor()

    # Estado atual por estação (upsert)
    cur.execute('''
        CREATE TABLE IF NOT EXISTS estado_atual (
            station_id    TEXT PRIMARY KEY,
            pm25_media_2h REAL,
            co2_ppm       REAL,
            qualidade     TEXT,
            total_leituras INTEGER,
            last_updated  TEXT
        )
    ''')

    # Histórico de todos os eventos recebidos
    cur.execute('''
        CREATE TABLE IF NOT EXISTS historico (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            station_id    TEXT,
            pm25_media_2h REAL,
            qualidade     TEXT,
            timestamp     TEXT
        )
    ''')

    conn.commit()
    return conn

db = inicializar_banco()

# ── Worker Kafka ────────────────────────────────────────────────────────────

def kafka_worker():
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': 'grupo-webservice-ar',
        'auto.offset.reset': 'latest'
    })
    consumer.subscribe(['indices-qualidade'])

    print("[Kafka Worker] Aguardando índices de qualidade do ar...")

    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue

        data = json.loads(msg.value().decode('utf-8'))
        cur = db.cursor()

        # Atualiza estado mais recente
        cur.execute('''
            INSERT INTO estado_atual
                (station_id, pm25_media_2h, co2_ppm, qualidade, total_leituras, last_updated)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(station_id) DO UPDATE SET
                pm25_media_2h  = excluded.pm25_media_2h,
                co2_ppm        = excluded.co2_ppm,
                qualidade      = excluded.qualidade,
                total_leituras = excluded.total_leituras,
                last_updated   = excluded.last_updated
        ''', (
            data['station_id'],
            data['pm25_media_2h'],
            data['co2_ppm'],
            data['qualidade'],
            data['total_leituras'],
            data['timestamp']
        ))

        # Registra no histórico
        cur.execute('''
            INSERT INTO historico (station_id, pm25_media_2h, qualidade, timestamp)
            VALUES (?, ?, ?, ?)
        ''', (data['station_id'], data['pm25_media_2h'], data['qualidade'], data['timestamp']))

        db.commit()
        print(f"[DB] Atualizado: {data['station_id']} | {data['qualidade']} | PM2.5={data['pm25_media_2h']} µg/m³")

# ── Serviço gRPC ────────────────────────────────────────────────────────────

class AirQualityServiceServicer(pb2_grpc.AirQualityServiceServicer):

    def GetStationReport(self, request, context):
        cur = db.cursor()
        cur.execute(
            'SELECT pm25_media_2h, co2_ppm, qualidade, total_leituras, last_updated '
            'FROM estado_atual WHERE station_id = ?',
            (request.station_id,)
        )
        row = cur.fetchone()

        if not row:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f'Estação "{request.station_id}" não encontrada.')
            return pb2.StationReport()

        return pb2.StationReport(
            station_id=request.station_id,
            pm25_media_2h=row[0],
            co2_ppm=row[1],
            qualidade=row[2],
            total_leituras=row[3],
            last_updated=row[4]
        )

    def GetStationHistory(self, request, context):
        limit = request.limit if request.limit > 0 else 10
        cur = db.cursor()
        cur.execute(
            'SELECT pm25_media_2h, qualidade, timestamp FROM historico '
            'WHERE station_id = ? ORDER BY id DESC LIMIT ?',
            (request.station_id, limit)
        )
        rows = cur.fetchall()

        entries = [
            pb2.HistoryEntry(pm25_media_2h=r[0], qualidade=r[1], timestamp=r[2])
            for r in rows
        ]
        return pb2.HistoryResponse(station_id=request.station_id, entries=entries)


# ── Inicialização ───────────────────────────────────────────────────────────

if __name__ == '__main__':
    threading.Thread(target=kafka_worker, daemon=True).start()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    pb2_grpc.add_AirQualityServiceServicer_to_server(AirQualityServiceServicer(), server)
    server.add_insecure_port(GRPC_PORT)
    server.start()
    print(f"[gRPC] Servidor de qualidade do ar rodando na porta 50051...")
    server.wait_for_termination()
