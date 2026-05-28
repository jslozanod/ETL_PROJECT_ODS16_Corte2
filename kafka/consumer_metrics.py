"""
Kafka Consumer - Monitoreo en Tiempo Real
ETL ODS16 - Entrega Final

Se suscribe al topic 'procurement-kpis', recibe las métricas publicadas
por el producer y las muestra en consola en tiempo real.
También guarda cada mensaje en logs/kafka_metrics.log.
"""

import json
import os
import signal
import sys
from datetime import datetime

from kafka import KafkaConsumer


# ─── Config ───────────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "procurement-kpis"
GROUP_ID = "procurement-monitor-group"
LOG_FILE = os.getenv("METRICS_LOG_FILE", "logs/kafka_metrics.log")

corriendo = True


def apagar(signum, frame):
    global corriendo
    print("\n[CONSUMER] Cerrando consumer...")
    corriendo = False
    sys.exit(0)


signal.signal(signal.SIGINT, apagar)
signal.signal(signal.SIGTERM, apagar)


# ─── Funciones de display ─────────────────────────────────────────────────────

def mostrar_purchase_volume(data):
    print(f"  Total órdenes       : {data.get('total_orders', 0):,}")
    print(f"  Valor total (COP)   : ${data.get('total_value', 0):,.2f}")
    print(f"  Valor promedio      : ${data.get('avg_value', 0):,.2f}")
    print(f"  Orden más grande    : ${data.get('max_value', 0):,.2f}")


def mostrar_top_entities(data):
    if not data:
        print("  (sin datos)")
        return
    for item in data:
        nombre = str(item.get("entity_name", ""))[:50]
        valor = item.get("total_value", 0)
        ordenes = item.get("num_orders", 0)
        rank = item.get("rank", "?")
        print(f"  {rank}. {nombre:<51} ${valor:>20,.2f}  ({ordenes:,} órdenes)")


def mostrar_modality(data):
    if not data:
        print("  (sin datos)")
        return
    for item in data:
        modalidad = str(item.get("contracting_modality", ""))[:45]
        count = item.get("num_processes", 0)
        pct = item.get("pct", 0)
        awarded = item.get("total_awarded", 0)
        print(f"  {modalidad:<46} {count:>5} proc  {pct:>5.1f}%  ${awarded:>18,.2f}")


# mapeo de tipo de métrica a su función de display
DISPLAY = {
    "purchase_volume_kpi": {
        "titulo":    "PURCHASE VOLUME KPI  (dw.fact_purchase_order)",
        "mostrar":   mostrar_purchase_volume,
    },
    "top_entities_by_spend": {
        "titulo":    "TOP 5 ENTIDADES POR GASTO  (fact_purchase_order + dim_entity)",
        "mostrar":   mostrar_top_entities,
    },
    "contracting_modality_distribution": {
        "titulo":    "DISTRIBUCIÓN POR MODALIDAD  (fact_secop_process + dim_contracting_modality)",
        "mostrar":   mostrar_modality,
    },
}


def mostrar_metrica(metrica):
    tipo = metrica.get("metric_type", "desconocido")
    ts = metrica.get("timestamp", "")
    data = metrica.get("data", {})

    config = DISPLAY.get(tipo)
    if config:
        titulo = config["titulo"]
        fn_mostrar = config["mostrar"]
    else:
        # métrica no conocida, mostrar raw
        titulo = tipo.upper()
        fn_mostrar = lambda d: print(json.dumps(d, indent=4, ensure_ascii=False))

    sep = "─" * 75
    print(f"\n{sep}")
    print(f"  {titulo}")
    print(f"  {ts}")
    print(sep)
    fn_mostrar(data)
    print()


def guardar_log(metrica):
    # persiste cada mensaje recibido en el log file (una línea JSON por mensaje)
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    registro = {
        "logged_at":   datetime.utcnow().isoformat(),
        "metric_type": metrica.get("metric_type"),
        "timestamp":   metrica.get("timestamp"),
        "data":        metrica.get("data"),
    }
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(registro, ensure_ascii=False) + "\n")


# ─── Main ──────────────────────────────────────────────────────────────────────

def main():
    print(f"[CONSUMER] Conectando a Kafka en {KAFKA_BOOTSTRAP}...")
    print(f"[CONSUMER] Topic: {TOPIC} | Group: {GROUP_ID}")

    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=GROUP_ID,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=60000,
        )
        print("[CONSUMER] Conectado. Esperando métricas...\n")
    except Exception as e:
        print(f"[CONSUMER] Error conectando a Kafka: {e}")
        sys.exit(1)

    print("=" * 75)
    print("  MONITOREO EN TIEMPO REAL — COMPRAS PÚBLICAS COLOMBIA")
    print("  ETL ODS16 | TVEC + SECOP II | Universidad Autónoma de Occidente")
    print("=" * 75)

    total_recibidos = 0
    conteo_por_tipo = {}

    try:
        for mensaje in consumer:
            if not corriendo:
                break

            total_recibidos += 1
            metrica = mensaje.value
            tipo = metrica.get("metric_type", "unknown")

            conteo_por_tipo[tipo] = conteo_por_tipo.get(tipo, 0) + 1

            mostrar_metrica(metrica)
            guardar_log(metrica)

            # cada 9 mensajes (3 ciclos completos) muestra un resumen de sesión
            if total_recibidos % 9 == 0:
                print("=" * 75)
                print(f"  RESUMEN DE SESIÓN  |  Mensajes recibidos: {total_recibidos}")
                for t, c in conteo_por_tipo.items():
                    print(f"  {t:<45} : {c} mensajes")
                print("=" * 75)

    except StopIteration:
        print("[CONSUMER] Timeout esperando mensajes. Verifica que el producer esté corriendo.")

    print(f"\n[CONSUMER] Sesión finalizada. Total métricas recibidas: {total_recibidos}")
    print(f"[CONSUMER] Log guardado en: {LOG_FILE}")
    consumer.close()


if __name__ == "__main__":
    main()
