import os
import re
import json
import unicodedata
import pandas as pd


INPUT_PATH = "data/api/secop_processes_raw.csv"
OUTPUT_PATH = "data/processed/secop_processes_clean.csv"
REPORT_PATH = "reports/validation/secop_cleaning_summary.json"


def normalize_column_name(column):
    column = str(column).strip().lower()
    column = unicodedata.normalize("NFKD", column).encode("ascii", "ignore").decode("utf-8")
    column = re.sub(r"[^a-z0-9]+", "_", column)
    column = re.sub(r"_+", "_", column)
    return column.strip("_")


def clean_text(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip()
    value = re.sub(r"\s+", " ", value)

    if value == "":
        return pd.NA

    return value.upper()


def clean_money(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip()

    if value == "":
        return pd.NA

    value = re.sub(r"[^0-9,.\-]", "", value)

    if value.count(",") > 0 and value.count(".") > 0:
        value = value.replace(".", "").replace(",", ".")
    elif value.count(",") > 0:
        value = value.replace(",", ".")

    return pd.to_numeric(value, errors="coerce")


def get_text_columns(df):
    text_columns = []

    for col in df.columns:
        if pd.api.types.is_object_dtype(df[col]) or pd.api.types.is_string_dtype(df[col]):
            text_columns.append(col)

    return text_columns


def clean_secop_api():
    print("Starting SECOP II cleaning...")

    os.makedirs("data/processed", exist_ok=True)
    os.makedirs("reports/validation", exist_ok=True)

    df = pd.read_csv(INPUT_PATH, low_memory=False)

    initial_rows = len(df)
    initial_columns = len(df.columns)

    df.columns = [normalize_column_name(col) for col in df.columns]

    duplicate_rows_before = int(df.duplicated().sum())
    df = df.drop_duplicates()

    text_columns = get_text_columns(df)

    for col in text_columns:
        df[col] = df[col].apply(clean_text)

    date_columns = [col for col in df.columns if "fecha" in col]

    for col in date_columns:
        df[col] = pd.to_datetime(df[col], errors="coerce")

    money_columns = [
        col for col in df.columns
        if any(word in col for word in ["valor", "precio", "cuantia", "monto"])
    ]

    for col in money_columns:
        df[col] = df[col].apply(clean_money)

    important_columns = [
        col for col in [
            "entidad",
            "nit_entidad",
            "departamento_entidad",
            "ciudad_entidad",
            "modalidad_de_contratacion",
            "estado_del_procedimiento",
            "nombre_del_proveedor",
            "nit_del_proveedor_adjudicado"
        ]
        if col in df.columns
    ]

    nulls_in_important_columns = {
        col: int(df[col].isna().sum())
        for col in important_columns
    }

    final_rows = len(df)
    final_columns = len(df.columns)

    df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8-sig")

    summary = {
        "source": "SECOP II API",
        "input_path": INPUT_PATH,
        "output_path": OUTPUT_PATH,
        "initial_rows": int(initial_rows),
        "final_rows": int(final_rows),
        "removed_duplicate_rows": int(duplicate_rows_before),
        "initial_columns": int(initial_columns),
        "final_columns": int(final_columns),
        "date_columns_cleaned": date_columns,
        "money_columns_cleaned": money_columns,
        "important_columns_reviewed": important_columns,
        "nulls_in_important_columns": nulls_in_important_columns
    }

    with open(REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False, default=str)

    print("SECOP II cleaning completed successfully.")
    print(f"Initial rows: {initial_rows}")
    print(f"Final rows: {final_rows}")
    print(f"Removed duplicate rows: {duplicate_rows_before}")
    print(f"Clean file saved in: {OUTPUT_PATH}")
    print(f"Cleaning summary saved in: {REPORT_PATH}")


if __name__ == "__main__":
    clean_secop_api()