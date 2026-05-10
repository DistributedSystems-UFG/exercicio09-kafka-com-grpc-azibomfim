import grpc
import time

import proto.airquality_pb2 as pb2
import proto.airquality_pb2_grpc as pb2_grpc

SERVER_ADDRESS = '3.82.236.30:5679'
STATION_ID = 'ESTACAO-CENTRO-01'

QUALIDADE_LABELS = {
    'BOA': '🟢 Boa',
    'MODERADA': '🟡 Moderada',
    'RUIM_SENSIVEIS': '🟠 Ruim p/ grupos sensíveis',
    'RUIM': '🔴 Ruim'
}

def exibir_relatorio(resp):
    label = QUALIDADE_LABELS.get(resp.qualidade, resp.qualidade)
    print(f"  Estação       : {resp.station_id}")
    print(f"  PM2.5 (2h)    : {resp.pm25_media_2h:.2f} µg/m³")
    print(f"  CO2           : {resp.co2_ppm:.1f} ppm")
    print(f"  Qualidade     : {label}")
    print(f"  Leituras (2h) : {resp.total_leituras}")
    print(f"  Atualizado em : {resp.last_updated}")

def exibir_historico(resp):
    if not resp.entries:
        print("  Nenhum histórico disponível.")
        return
    for i, entry in enumerate(resp.entries, 1):
        label = QUALIDADE_LABELS.get(entry.qualidade, entry.qualidade)
        print(f"  [{i}] {entry.timestamp} | PM2.5={entry.pm25_media_2h:.2f} µg/m³ | {label}")

def main():
    print(f"Conectando ao servidor gRPC em {SERVER_ADDRESS}...\n")

    with grpc.insecure_channel(SERVER_ADDRESS) as channel:
        stub = pb2_grpc.AirQualityServiceStub(channel)

        for ciclo in range(1, 6):
            print(f"=== Consulta #{ciclo} ===")
            try:
                # Relatório atual
                print("\n[Relatório Atual]")
                relatorio = stub.GetStationReport(pb2.StationRequest(station_id=STATION_ID))
                exibir_relatorio(relatorio)

                # Histórico das últimas 5 leituras
                print("\n[Histórico — últimas 5 leituras]")
                historico = stub.GetStationHistory(
                    pb2.HistoryRequest(station_id=STATION_ID, limit=5)
                )
                exibir_historico(historico)

            except grpc.RpcError as e:
                print(f"  Erro gRPC: {e.details()} (código: {e.code()})")

            print()
            if ciclo < 5:
                time.sleep(5)

if __name__ == '__main__':
    main()
