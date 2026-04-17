import os
import re
import json
import hashlib
import unicodedata
import pandas as pd


INPUT_PATH = "data/processed/secop_processes_clean.csv"
OUTPUT_PATH = "data/staging/secop_processes_transformed.csv"
REPORT_PATH = "reports/validation/secop_transformation_summary.json"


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


def coalesce_dates(df, candidates):
    result = pd.Series(pd.NaT, index=df.index)

    for col in candidates:
        if col in df.columns:
            parsed = pd.to_datetime(df[col], errors="coerce")
            result = result.fillna(parsed)

    return result


def transform_secop_api():
    print("Starting SECOP II transformation...")

    os.makedirs("data/staging", exist_ok=True)
    os.makedirs("reports/validation", exist_ok=True)

    df = pd.read_csv(INPUT_PATH, low_memory=False)

    source_rows = len(df)
    source_columns = len(df.columns)

    print("Columns detected in SECOP II:")
    print(list(df.columns))

    column_map = {
        "process_id": first_existing_column(df, [
            "id_del_proceso",
            "proceso_de_compra",
            "referencia_del_proceso"
        ]),

        "process_reference": first_existing_column(df, [
            "referencia_del_proceso",
            "proceso_de_compra"
        ]),

        "procedure_name": first_existing_column(df, [
            "nombre_del_procedimiento"
        ]),

        "procedure_description": first_existing_column(df, [
            "descripci_n_del_procedimiento",
            "descripcion_del_procedimiento"
        ]),

        "entity_name": first_existing_column(df, [
            "entidad",
            "nombre_entidad"
        ]),

        "entity_nit": first_existing_column(df, [
            "nit_entidad"
        ]),

        "entity_code": first_existing_column(df, [
            "codigo_entidad"
        ]),

        "entity_order": first_existing_column(df, [
            "ordenentidad"
        ]),

        "entity_department": first_existing_column(df, [
            "departamento_entidad"
        ]),

        "entity_city": first_existing_column(df, [
            "ciudad_entidad"
        ]),

        "supplier_name": first_existing_column(df, [
            "nombre_del_proveedor",
            "nombre_del_proveedor_adjudicado",
            "proveedor_adjudicado"
        ]),

        "supplier_nit": first_existing_column(df, [
            "nit_del_proveedor_adjudicado",
            "codigoproveedor"
        ]),

        "supplier_code": first_existing_column(df, [
            "codigoproveedor"
        ]),

        "supplier_department": first_existing_column(df, [
            "departamento_proveedor"
        ]),

        "supplier_city": first_existing_column(df, [
            "ciudad_proveedor"
        ]),

        "contracting_modality": first_existing_column(df, [
            "modalidad_de_contratacion"
        ]),

        "modality_justification": first_existing_column(df, [
            "justificaci_n_modalidad_de",
            "justificacion_modalidad_de"
        ]),

        "procedure_status": first_existing_column(df, [
            "estado_del_procedimiento"
        ]),

        "procedure_status_id": first_existing_column(df, [
            "id_estado_del_procedimiento"
        ]),

        "contract_type": first_existing_column(df, [
            "tipo_de_contrato"
        ]),

        "contract_subtype": first_existing_column(df, [
            "subtipo_de_contrato"
        ]),

        "adjudicated": first_existing_column(df, [
            "adjudicado"
        ]),

        "award_id": first_existing_column(df, [
            "id_adjudicacion"
        ]),

        "publication_date": first_existing_column(df, [
            "fecha_de_publicacion_del",
            "fecha_de_publicacion",
            "fecha_de_ultima_publicaci"
        ]),

        "award_date": first_existing_column(df, [
            "fecha_adjudicacion",
            "fecha_de_adjudicacion"
        ]),

        "base_price": first_existing_column(df, [
            "precio_base"
        ]),

        "awarded_value": first_existing_column(df, [
            "valor_total_adjudicacion"
        ]),

        "category_code": first_existing_column(df, [
            "codigo_principal_de_categoria"
        ]),

        "process_url": first_existing_column(df, [
            "urlproceso"
        ])
    }

    transformed = pd.DataFrame()

    for new_col, old_col in column_map.items():
        if old_col is not None:
            transformed[new_col] = df[old_col]
        else:
            transformed[new_col] = pd.NA

    text_columns = [
        "procedure_name",
        "procedure_description",
        "entity_name",
        "entity_order",
        "entity_department",
        "entity_city",
        "supplier_name",
        "supplier_department",
        "supplier_city",
        "contracting_modality",
        "modality_justification",
        "procedure_status",
        "contract_type",
        "contract_subtype",
        "adjudicated"
    ]

    for col in text_columns:
        transformed[col] = transformed[col].apply(normalize_text)

    transformed["entity_nit"] = transformed["entity_nit"].apply(normalize_nit)
    transformed["supplier_nit"] = transformed["supplier_nit"].apply(normalize_nit)
    transformed["supplier_code"] = transformed["supplier_code"].apply(normalize_nit)

    publication_date_candidates = [
        "fecha_de_publicacion_del",
        "fecha_de_publicacion",
        "fecha_de_ultima_publicaci",
        "fecha_de_publicacion_fase_1",
        "fecha_de_publicacion_fase_2",
        "fecha_de_publicacion_fase_3",
        "fecha_de_apertura_de_respuesta",
        "fecha_de_apertura_efectiva",
        "fecha_de_recepcion_de"
    ]

    transformed["publication_date"] = coalesce_dates(df, publication_date_candidates)

    transformed["award_date"] = pd.to_datetime(
        transformed["award_date"],
        errors="coerce"
    )

    transformed["base_price"] = pd.to_numeric(
        transformed["base_price"],
        errors="coerce"
    )

    transformed["awarded_value"] = pd.to_numeric(
        transformed["awarded_value"],
        errors="coerce"
    )

    transformed["publication_year"] = transformed["publication_date"].dt.year
    transformed["publication_month"] = transformed["publication_date"].dt.month
    transformed["publication_day"] = transformed["publication_date"].dt.day

    rows_before_publication_filter = len(transformed)
    transformed = transformed[transformed["publication_date"].notna()].copy()
    removed_rows_missing_publication_date = rows_before_publication_filter - len(transformed)

    transformed["entity_match_key"] = transformed.apply(
        lambda row: row["entity_nit"] if pd.notna(row["entity_nit"]) else row["entity_name"],
        axis=1
    )

    transformed["supplier_match_key"] = transformed.apply(
        lambda row: row["supplier_nit"] if pd.notna(row["supplier_nit"]) else row["supplier_name"],
        axis=1
    )

    transformed["secop_process_key"] = transformed.apply(
        lambda row: create_hash_key(
            row["process_id"],
            row["process_reference"],
            row["entity_match_key"],
            row["supplier_match_key"],
            row["publication_date"],
            row["base_price"],
            row["awarded_value"]
        ),
        axis=1
    )

    before_dedup = len(transformed)
    transformed = transformed.drop_duplicates(subset=["secop_process_key"])
    final_rows = len(transformed)

    ordered_columns = [
        "secop_process_key",
        "process_id",
        "process_reference",
        "procedure_name",
        "procedure_description",
        "entity_name",
        "entity_nit",
        "entity_code",
        "entity_order",
        "entity_department",
        "entity_city",
        "supplier_name",
        "supplier_nit",
        "supplier_code",
        "supplier_department",
        "supplier_city",
        "publication_date",
        "award_date",
        "publication_year",
        "publication_month",
        "publication_day",
        "base_price",
        "awarded_value",
        "contracting_modality",
        "modality_justification",
        "procedure_status",
        "procedure_status_id",
        "contract_type",
        "contract_subtype",
        "adjudicated",
        "award_id",
        "category_code",
        "process_url",
        "entity_match_key",
        "supplier_match_key"
    ]

    transformed = transformed[ordered_columns]

    transformed.to_csv(OUTPUT_PATH, index=False, encoding="utf-8-sig")

    summary = {
        "source": "SECOP II API",
        "input_path": INPUT_PATH,
        "output_path": OUTPUT_PATH,
        "source_rows": int(source_rows),
        "final_rows": int(final_rows),
        "removed_duplicates_by_process_key": int(before_dedup - final_rows),
        "removed_rows_missing_publication_date": int(removed_rows_missing_publication_date),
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

    print("SECOP II transformation completed successfully.")
    print(f"Source rows: {source_rows}")
    print(f"Final rows: {final_rows}")
    print(f"Removed duplicates by secop_process_key: {before_dedup - final_rows}")
    print(f"Removed rows missing publication_date: {removed_rows_missing_publication_date}")
    print(f"Final columns: {len(transformed.columns)}")
    print(f"Transformed file saved in: {OUTPUT_PATH}")
    print(f"Transformation summary saved in: {REPORT_PATH}")
    print("Mapped columns:")
    for new_col, old_col in column_map.items():
        print(f"  {new_col}: {old_col}")


if __name__ == "__main__":
    transform_secop_api()