import os
import re
import json
import unicodedata
from pathlib import Path
import pandas as pd


OUTPUT_PATH = "data/processed/tvec_clean_v2.csv"
REPORT_PATH = "reports/validation/tvec_cleaning_summary.json"


def find_tvec_file():
    candidates = [
        "data/raw/tienda_estado_colombiano.csv",
        "data/processed/tvec_clean.csv"
    ]

    for path in candidates:
        if Path(path).exists():
            return path

    csv_files = list(Path("data/raw").glob("*.csv"))
    if csv_files:
        return str(csv_files[0])

    raise FileNotFoundError("No se encontró archivo CSV de TVEC.")


def read_csv_flexible(path):
    for encoding in ["utf-8", "utf-8-sig", "latin1"]:
        for sep in [",", ";"]:
            try:
                return pd.read_csv(path, encoding=encoding, sep=sep, low_memory=False)
            except Exception:
                continue

    raise Exception(f"No se pudo leer el archivo: {path}")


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


def clean_nit(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip()
    value = re.sub(r"\.0$", "", value)
    value = re.sub(r"[^0-9]", "", value)

    if value == "":
        return pd.NA

    return value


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


def clean_tvec():
    print("Starting TVEC cleaning...")

    os.makedirs("data/processed", exist_ok=True)
    os.makedirs("reports/validation", exist_ok=True)

    input_path = find_tvec_file()
    df = read_csv_flexible(input_path)

    initial_rows = len(df)
    initial_columns = len(df.columns)

    df.columns = [normalize_column_name(col) for col in df.columns]

    duplicate_rows_before = int(df.duplicated().sum())
    df = df.drop_duplicates()

    text_columns = [
        col for col in df.columns
        if str(df[col].dtype) in ["object", "string", "str"]
    ]

    for col in text_columns:
        df[col] = df[col].apply(clean_text)

    nit_columns = [col for col in df.columns if "nit" in col]

    for col in nit_columns:
        df[col] = df[col].apply(clean_nit)

    date_columns = [
        col for col in df.columns
        if "fecha" in col or "date" in col
    ]

    for col in date_columns:
        df[col] = pd.to_datetime(df[col], errors="coerce")

    money_columns = [
        col for col in df.columns
        if any(word in col for word in ["valor", "precio", "monto", "total", "cuantia"])
    ]

    for col in money_columns:
        df[col] = df[col].apply(clean_money)

    final_rows = len(df)

    df.to_csv(OUTPUT_PATH, index=False, encoding="utf-8-sig")

    summary = {
        "source": "TVEC primary dataset",
        "input_path": input_path,
        "output_path": OUTPUT_PATH,
        "initial_rows": int(initial_rows),
        "final_rows": int(final_rows),
        "removed_duplicate_rows": int(duplicate_rows_before),
        "initial_columns": int(initial_columns),
        "final_columns": int(len(df.columns)),
        "text_columns_cleaned": list(text_columns),
        "nit_columns_cleaned": nit_columns,
        "date_columns_cleaned": date_columns,
        "money_columns_cleaned": money_columns,
        "columns_with_nulls_after_cleaning": int((df.isna().sum() > 0).sum())
    }

    with open(REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False, default=str)

    print("TVEC cleaning completed successfully.")
    print(f"Input file: {input_path}")
    print(f"Initial rows: {initial_rows}")
    print(f"Final rows: {final_rows}")
    print(f"Removed duplicate rows: {duplicate_rows_before}")
    print(f"Clean file saved in: {OUTPUT_PATH}")
    print(f"Cleaning summary saved in: {REPORT_PATH}")


if __name__ == "__main__":
    clean_tvec()