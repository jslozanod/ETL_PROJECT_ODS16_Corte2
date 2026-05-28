"""
Kafka Producer - Métricas de Compras Públicas
ETL ODS16 - Entrega Final

Lee métricas directamente del Data Warehouse (PostgreSQL schema: dw)
y las publica en el topic 'procurement-kpis'.

Importante: el producer NO lee ningún CSV, todo sale de las tablas del DW.
"""

import json
import os
import time
import signal
import sys
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaProducer


# ─── Configuración ────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "procurement-kpis"
INTERVALO_SEGUNDOS = int(os.getenv("PRODUCER_INTERVAL", "15"))

# Conexión al DW — mismas credenciales que usa load_dw.py
DB = {
    "host":     os.getenv("PGHOST",     "localhost"),
    "port":     int(os.getenv("PGPORT", "5434")),  # Docker postgres_dw
    "dbname":   os.getenv("PGDATABASE", "etl_dw"),
    "user":     os.getenv("PGUSER",     "postgres"),
    "password": os.getenv("PGPASSWORD", "postgres"),
}

activo = True


def apagar(signum, frame):
    global activo
    print("\n[PRODUCER] Apagando productor...")
    activo = False


signal.signal(signal.SIGINT, apagar)
signal.signal(signal.SIGTERM, apagar)


# ─── Queries al Data Warehouse ─────────────────────────────────────────────────

def get_purchase_volume_kpi(cur):
    # Métrica 1: resumen general de órdenes de compra desde fact_purchase_order
    cur.execute("""
        SELECT
            COUNT(*)                        AS total_orders,
            COALESCE(SUM(order_value), 0)   AS total_value,
            COALESCE(AVG(order_value), 0)   AS avg_value,
            COALESCE(MAX(order_value), 0)   AS max_value
        FROM dw.fact_purchase_order
        WHERE order_value IS NOT NULL
          AND order_value > 0
    """)
    fila = cur.fetchone()
    return {
        "total_orders": int(fila[0]),
        "total_value":  round(float(fila[1]), 2),
        "avg_value":    round(float(fila[2]), 2),
        "max_value":    round(float(fila[3]), 2),
    }


def get_top_entities(cur):
    # Métrica 2: top 5 entidades por valor total de compra
    # join entre fact_purchase_order y dim_entity
    cur.execute("""
        SELECT
            de.entity_name,
            COUNT(f.purchase_order_key)       AS num_orders,
            COALESCE(SUM(f.order_value), 0)   AS total_value
        FROM dw.fact_purchase_order f
        JOIN dw.dim_entity de ON f.entity_key = de.entity_key
        WHERE f.order_value IS NOT NULL
          AND de.entity_name IS NOT NULL
        GROUP BY de.entity_name
        ORDER BY total_value DESC
        LIMIT 5
    """)
    filas = cur.fetchall()
    resultado = []
    for i, fila in enumerate(filas):
        resultado.append({
            "rank":        i + 1,
            "entity_name": fila[0],
            "num_orders":  int(fila[1]),
            "total_value": round(float(fila[2]), 2),
        })
    return resultado


def get_modality_distribution(cur):
    # Métrica 3: distribución de procesos SECOP II por modalidad de contratación
    # join entre fact_secop_process y dim_contracting_modality
    cur.execute("""
        SELECT
            dcm.contracting_modality,
            COUNT(f.secop_process_key)             AS num_processes,
            COALESCE(SUM(f.awarded_value), 0)      AS total_awarded
        FROM dw.fact_secop_process f
        JOIN dw.dim_contracting_modality dcm ON f.modality_key = dcm.modality_key
        WHERE dcm.contracting_modality IS NOT NULL
        GROUP BY dcm.contracting_modality
        ORDER BY num_processes DESC
        LIMIT 5
    """)
    filas = cur.fetchall()

    total = sum(int(f[1]) for f in filas)
    resultado = []
    for i, fila in enumerate(filas):
        resultado.append({
            "rank":                i + 1,
            "contracting_modality": fila[0],
            "num_processes":       int(fila[1]),
            "pct":                 round(int(fila[1]) / total * 100, 1) if total > 0 else 0,
            "total_awarded":       round(float(fila[2]), 2),
        })
    return resultado


def construir_mensajes(cur):
    ts = datetime.now(timezone.utc).isoformat()

    mensajes = [
        {
            "metric_type":  "purchase_volume_kpi",
            "description":  "KPIs generales de fact_purchase_order",
            "source_table": "dw.fact_purchase_order",
            "timestamp":    ts,
            "data":         get_purchase_volume_kpi(cur),
        },
        {
            "metric_type":  "top_entities_by_spend",
            "description":  "Top 5 entidades por valor de compra",
            "source_table": "dw.fact_purchase_order + dw.dim_entity",
            "timestamp":    ts,
            "data":         get_top_entities(cur),
        },
        {
            "metric_type":  "contracting_modality_distribution",
            "description":  "Distribución de procesos SECOP II por modalidad",
            "source_table": "dw.fact_secop_process + dw.dim_contracting_modality",
            "timestamp":    ts,
            "data":         get_modality_distribution(cur),
        },
    ]
    return mensajes


# ─── Main ──────────────────────────────────────────────────────────────────────

def main():
    print(f"[PRODUCER] Conectando a Kafka en {KAFKA_BOOTSTRAP}...")

    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",
            retries=3,
        )
        print("[PRODUCER] Conexión a Kafka exitosa.")
    except Exception as e:
        print(f"[PRODUCER] Error conectando a Kafka: {e}")
        sys.exit(1)

    print(f"[PRODUCER] Conectando a PostgreSQL DW en {DB['host']}:{DB['port']}/{DB['dbname']}...")

    try:
        conn = psycopg2.connect(**DB)
        print("[PRODUCER] Conexión a PostgreSQL exitosa.")
    except Exception as e:
        print(f"[PRODUCER] Error conectando a PostgreSQL: {e}")
        producer.close()
        sys.exit(1)

    print(f"[PRODUCER] Publicando en topic '{TOPIC}' cada {INTERVALO_SEGUNDOS}s")
    print("[PRODUCER] Métricas: purchase_volume_kpi | top_entities_by_spend | contracting_modality_distribution")
    print("[PRODUCER] Presiona Ctrl+C para detener.\n")

    ciclo = 0

    while activo:
        ciclo += 1
        print(f"[PRODUCER] ─── Ciclo {ciclo} ───────────────────────────────")

        try:
            with conn.cursor() as cur:
                mensajes = construir_mensajes(cur)

            for msg in mensajes:
                producer.send(TOPIC, value=msg)
                print(f"[PRODUCER] Enviado → {msg['metric_type']}")

            producer.flush()

        except psycopg2.OperationalError:
            print("[PRODUCER] Conexión perdida con PostgreSQL, reconectando...")
            try:
                conn = psycopg2.connect(**DB)
                print("[PRODUCER] Reconexión exitosa.")
            except Exception as e:
                print(f"[PRODUCER] No se pudo reconectar: {e}")

        except Exception as e:
            print(f"[PRODUCER] Error en ciclo {ciclo}: {e}")

        if activo:
            time.sleep(INTERVALO_SEGUNDOS)

    print(f"[PRODUCER] Detenido después de {ciclo} ciclos.")
    producer.close()
    conn.close()


if __name__ == "__main__":
    main()
