import os
import re
import json
import hashlib
import unicodedata
from pathlib import Path
import pandas as pd


INPUT_PATH = "data/processed/tvec_clean_v2.csv"
OUTPUT_PATH = "data/staging/tvec_orders_transformed.csv"
REPORT_PATH = "reports/validation/tvec_transformation_summary.json"


def normalize_text(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip().upper()
    value = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("utf-8")
    value = re.sub(r"[^A-Z0-9 ]+", " ", value)
    value = re.sub(r"\s+", " ", value).strip()

    if value == "":
        return pd.NA

    return value


def normalize_nit(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip()
    value = re.sub(r"\.0$", "", value)
    value = re.sub(r"[^0-9]", "", value)

    if value == "":
        return pd.NA

    return value


def first_existing_column(df, candidates):
    for col in candidates:
        if col in df.columns:
            return col
    return None


def create_hash_key(*values):
    text = "|".join([str(v) if pd.notna(v) else "" for v in values])
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def read_csv_flexible(path):
    for encoding in ["utf-8", "utf-8-sig", "latin1"]:
        for sep in [",", ";"]:
            try:
                return pd.read_csv(path, encoding=encoding, sep=sep, low_memory=False)
            except Exception:
                continue

    raise Exception(f"No se pudo leer el archivo: {path}")


def transform_tvec():
    print("Starting TVEC transformation...")

    os.makedirs("data/staging", exist_ok=True)
    os.makedirs("reports/validation", exist_ok=True)

    if not Path(INPUT_PATH).exists():
        raise FileNotFoundError(f"No se encontró el archivo limpio de TVEC: {INPUT_PATH}")

    df = read_csv_flexible(INPUT_PATH)

    source_rows = len(df)
    source_columns = len(df.columns)

    print("Columns detected in TVEC:")
    print(list(df.columns))

    column_map = {
        "order_id": first_existing_column(df, [
            "identificador_de_la_orden",
            "id_orden_compra",
            "orden_de_compra",
            "orden_compra",
            "order_id",
            "id",
            "identificador"
        ]),

        "order_reference": first_existing_column(df, [
            "orden_de_la_entidad",
            "solicitud",
            "referencia",
            "referencia_orden",
            "referencia_de_la_orden",
            "numero_orden",
            "numero_de_orden"
        ]),

        "entity_name": first_existing_column(df, [
            "entidad",
            "nombre_entidad",
            "nombre_de_la_entidad",
            "entidad_compradora",
            "comprador"
        ]),

        "entity_nit": first_existing_column(df, [
            "nit_entidad",
            "nit_de_la_entidad",
            "nit_entidad_compradora",
            "identificacion_entidad"
        ]),

        "entity_id": first_existing_column(df, [
            "id_entidad",
            "identificador_entidad"
        ]),

        "entity_branch": first_existing_column(df, [
            "rama_de_la_entidad",
            "rama_entidad"
        ]),

        "entity_sector": first_existing_column(df, [
            "sector_de_la_entidad",
            "sector_entidad"
        ]),

        "supplier_name": first_existing_column(df, [
            "proveedor",
            "nombre_proveedor",
            "nombre_del_proveedor",
            "proveedor_adjudicado"
        ]),

        "supplier_nit": first_existing_column(df, [
            "nit_proveedor",
            "nit_del_proveedor",
            "identificacion_proveedor"
        ]),

        "supplier_economic_activity": first_existing_column(df, [
            "actividad_economica_proveedor",
            "actividad_proveedor"
        ]),

        "order_date": first_existing_column(df, [
            "fecha",
            "fecha_orden",
            "fecha_de_orden",
            "fecha_de_la_orden",
            "fecha_emision",
            "fecha_creacion",
            "date"
        ]),

        "expiration_date": first_existing_column(df, [
            "fecha_vence",
            "fecha_vencimiento",
            "fecha_de_vencimiento"
        ]),

        "order_value": first_existing_column(df, [
            "valor_total",
            "valor_orden",
            "valor_de_la_orden",
            "valor",
            "total",
            "monto_total"
        ]),

        "status": first_existing_column(df, [
            "estado",
            "estado_orden",
            "estado_de_la_orden",
            "status"
        ]),

        "aggregation": first_existing_column(df, [
            "agregacion",
            "instrumento_de_agregacion",
            "instrumento_agregacion",
            "categoria",
            "segmento"
        ]),

        "city": first_existing_column(df, [
            "ciudad",
            "municipio",
            "ciudad_entidad",
            "municipio_entidad"
        ]),

        "department": first_existing_column(df, [
            "departamento",
            "departamento_entidad",
            "region"
        ]),

        "post_conflict": first_existing_column(df, [
            "espostconflicto",
            "es_postconflicto",
            "postconflicto"
        ]),

        "obligated_entity": first_existing_column(df, [
            "entidad_obigada",
            "entidad_obligada"
        ])
    }

    transformed = pd.DataFrame()

    for new_col, old_col in column_map.items():
        if old_col is not None:
            transformed[new_col] = df[old_col]
        else:
            transformed[new_col] = pd.NA

    text_columns = [
        "entity_name",
        "entity_branch",
        "entity_sector",
        "supplier_name",
        "supplier_economic_activity",
        "status",
        "aggregation",
        "city",
        "department",
        "post_conflict",
        "obligated_entity"
    ]

    for col in text_columns:
        transformed[col] = transformed[col].apply(normalize_text)

    transformed["entity_nit"] = transformed["entity_nit"].apply(normalize_nit)
    transformed["supplier_nit"] = transformed["supplier_nit"].apply(normalize_nit)

    transformed["order_date"] = pd.to_datetime(
        transformed["order_date"],
        errors="coerce"
    )

    transformed["expiration_date"] = pd.to_datetime(
        transformed["expiration_date"],
        errors="coerce"
    )

    transformed["order_value"] = pd.to_numeric(
        transformed["order_value"],
        errors="coerce"
    )

    transformed["order_year"] = transformed["order_date"].dt.year
    transformed["order_month"] = transformed["order_date"].dt.month
    transformed["order_day"] = transformed["order_date"].dt.day

    transformed["entity_match_key"] = transformed.apply(
        lambda row: row["entity_nit"] if pd.notna(row["entity_nit"]) else row["entity_name"],
        axis=1
    )

    transformed["supplier_match_key"] = transformed.apply(
        lambda row: row["supplier_nit"] if pd.notna(row["supplier_nit"]) else row["supplier_name"],
        axis=1
    )

    rows_before_entity_filter = len(transformed)
    transformed = transformed[transformed["entity_match_key"].notna()].copy()
    removed_rows_missing_entity = rows_before_entity_filter - len(transformed)

    transformed["purchase_order_key"] = transformed.apply(
        lambda row: create_hash_key(
            row["order_id"],
            row["order_reference"],
            row["entity_match_key"],
            row["supplier_match_key"],
            row["order_date"],
            row["order_value"]
        ),
        axis=1
    )

    before_dedup = len(transformed)
    transformed = transformed.drop_duplicates(subset=["purchase_order_key"])
    final_rows = len(transformed)

    ordered_columns = [
        "purchase_order_key",
        "order_id",
        "order_reference",
        "entity_name",
        "entity_nit",
        "entity_id",
        "entity_branch",
        "entity_sector",
        "supplier_name",
        "supplier_nit",
        "supplier_economic_activity",
        "order_date",
        "expiration_date",
        "order_year",
        "order_month",
        "order_day",
        "order_value",
        "status",
        "aggregation",
        "city",
        "department",
        "post_conflict",
        "obligated_entity",
        "entity_match_key",
        "supplier_match_key"
    ]

    transformed = transformed[ordered_columns]

    transformed.to_csv(OUTPUT_PATH, index=False, encoding="utf-8-sig")

    summary = {
        "source": "TVEC primary dataset",
        "input_path": INPUT_PATH,
        "output_path": OUTPUT_PATH,
        "source_rows": int(source_rows),
        "final_rows": int(final_rows),
        "removed_duplicates_by_purchase_order_key": int(before_dedup - final_rows),
        "removed_rows_missing_entity_match_key": int(removed_rows_missing_entity),
        "source_columns": int(source_columns),
        "final_columns": int(len(transformed.columns)),
        "mapped_columns": column_map,
        "nulls_after_transformation": {
            col: int(transformed[col].isna().sum())
            for col in transformed.columns
        }
    }

    with open(REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False, default=str)

    print("TVEC transformation completed successfully.")
    print(f"Source rows: {source_rows}")
    print(f"Final rows: {final_rows}")
    print(f"Removed duplicates by purchase_order_key: {before_dedup - final_rows}")
    print(f"Removed rows missing entity_match_key: {removed_rows_missing_entity}")
    print(f"Final columns: {len(transformed.columns)}")
    print(f"Transformed file saved in: {OUTPUT_PATH}")
    print(f"Transformation summary saved in: {REPORT_PATH}")
    print("Mapped columns:")
    for new_col, old_col in column_map.items():
        print(f"  {new_col}: {old_col}")


if __name__ == "__main__":
    transform_tvec()