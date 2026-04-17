import os
import json
import pandas as pd
from sqlalchemy import create_engine, text


DW_DIR = "data/processed/dw"
REPORT_PATH = "reports/validation/load_dw_summary.json"
SCHEMA_NAME = "dw"

TABLE_LOAD_ORDER = [
    ("dim_time", f"{DW_DIR}/dim_time.csv"),
    ("dim_entity", f"{DW_DIR}/dim_entity.csv"),
    ("dim_supplier", f"{DW_DIR}/dim_supplier.csv"),
    ("dim_status", f"{DW_DIR}/dim_status.csv"),
    ("dim_aggregation", f"{DW_DIR}/dim_aggregation.csv"),
    ("dim_location", f"{DW_DIR}/dim_location.csv"),
    ("dim_contracting_modality", f"{DW_DIR}/dim_contracting_modality.csv"),
    ("dim_contract_type", f"{DW_DIR}/dim_contract_type.csv"),
    ("fact_purchase_order", f"{DW_DIR}/fact_purchase_order.csv"),
    ("fact_secop_process", f"{DW_DIR}/fact_secop_process.csv"),
]


def get_engine():
    host = os.getenv("PGHOST", "localhost")
    port = os.getenv("PGPORT", "5432")
    database = os.getenv("PGDATABASE", "etl_dw")
    user = os.getenv("PGUSER", "postgres")
    password = os.getenv("PGPASSWORD", "postgres")

    conn_str = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"
    return create_engine(conn_str)


def drop_table_if_exists(engine, table_name):
    with engine.begin() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS {SCHEMA_NAME}.{table_name} CASCADE;"))


def load_table(engine, table_name, file_path):
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"No se encontró el archivo para cargar: {file_path}")

    df = pd.read_csv(file_path, low_memory=False)

    # Borrar explícitamente antes de crear/cargar evita conflictos por replace
    drop_table_if_exists(engine, table_name)

    df.to_sql(
        name=table_name,
        con=engine,
        schema=SCHEMA_NAME,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=5000
    )

    return len(df), len(df.columns)


def load_dw():
    print("Starting load into PostgreSQL Data Warehouse...")

    os.makedirs("reports/validation", exist_ok=True)

    engine = get_engine()

    summary = {
        "schema": SCHEMA_NAME,
        "tables_loaded": {}
    }

    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME};"))

    for table_name, file_path in TABLE_LOAD_ORDER:
        print(f"Loading table: {table_name}")
        rows, cols = load_table(engine, table_name, file_path)

        summary["tables_loaded"][table_name] = {
            "file_path": file_path,
            "rows_loaded": int(rows),
            "columns_loaded": int(cols)
        }

    with open(REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False)

    print("Data Warehouse load completed successfully.")
    print(f"Schema: {SCHEMA_NAME}")
    for table_name, info in summary["tables_loaded"].items():
        print(f"{table_name}: {info['rows_loaded']} rows")
    print(f"Load summary saved in: {REPORT_PATH}")


if __name__ == "__main__":
    load_dw()