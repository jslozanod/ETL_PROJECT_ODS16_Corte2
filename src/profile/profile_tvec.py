import os
import json
from pathlib import Path
import pandas as pd


OUTPUT_DIR = "reports/profiling"
SUMMARY_PATH = f"{OUTPUT_DIR}/tvec_profile_summary.json"
NULLS_PATH = f"{OUTPUT_DIR}/tvec_nulls.csv"
TYPES_PATH = f"{OUTPUT_DIR}/tvec_data_types.csv"
DUPLICATES_PATH = f"{OUTPUT_DIR}/tvec_duplicates.csv"
OUTLIERS_PATH = f"{OUTPUT_DIR}/tvec_outliers.csv"
FORMAT_PATH = f"{OUTPUT_DIR}/tvec_format_issues.csv"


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

    raise FileNotFoundError("No se encontró archivo CSV de TVEC en data/raw o data/processed.")


def read_csv_flexible(path):
    encodings = ["utf-8", "utf-8-sig", "latin1"]
    separators = [",", ";"]

    for encoding in encodings:
        for sep in separators:
            try:
                return pd.read_csv(path, encoding=encoding, sep=sep, low_memory=False)
            except Exception:
                continue

    raise Exception(f"No se pudo leer el archivo: {path}")


def detect_outliers_iqr(df):
    results = []

    numeric_columns = df.select_dtypes(include=["number"]).columns

    for col in numeric_columns:
        series = df[col].dropna()

        if series.empty:
            continue

        q1 = series.quantile(0.25)
        q3 = series.quantile(0.75)
        iqr = q3 - q1

        lower_limit = q1 - 1.5 * iqr
        upper_limit = q3 + 1.5 * iqr

        outlier_count = ((series < lower_limit) | (series > upper_limit)).sum()

        results.append({
            "column": col,
            "valid_values": int(series.count()),
            "lower_limit": float(lower_limit),
            "upper_limit": float(upper_limit),
            "outlier_count": int(outlier_count)
        })

    return pd.DataFrame(results)


def detect_format_issues(df):
    results = []

    text_columns = [
        col for col in df.columns
        if str(df[col].dtype) in ["object", "string", "str"]
    ]

    for col in text_columns:
        series = df[col].dropna().astype(str)

        if series.empty:
            continue

        results.append({
            "column": col,
            "leading_trailing_spaces": int(series.ne(series.str.strip()).sum()),
            "empty_strings": int(series.str.strip().eq("").sum()),
            "duplicated_spaces": int(series.str.contains(r"\s{2,}", regex=True).sum())
        })

    return pd.DataFrame(results)


def profile_tvec():
    print("Perfilando TVEC...")

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    input_path = find_tvec_file()
    df = read_csv_flexible(input_path)

    total_rows = len(df)
    total_columns = len(df.columns)
    duplicate_rows = int(df.duplicated().sum())

    nulls_df = pd.DataFrame({
        "column": df.columns,
        "null_count": df.isna().sum().values,
        "null_percentage": (df.isna().sum().values / total_rows) * 100
    }).sort_values(by="null_percentage", ascending=False)

    nulls_df.to_csv(NULLS_PATH, index=False, encoding="utf-8-sig")

    types_df = pd.DataFrame({
        "column": df.columns,
        "data_type": df.dtypes.astype(str).values,
        "unique_values": df.nunique(dropna=True).values
    })

    types_df.to_csv(TYPES_PATH, index=False, encoding="utf-8-sig")

    duplicates_df = df[df.duplicated(keep=False)]
    duplicates_df.to_csv(DUPLICATES_PATH, index=False, encoding="utf-8-sig")

    outliers_df = detect_outliers_iqr(df)
    outliers_df.to_csv(OUTLIERS_PATH, index=False, encoding="utf-8-sig")

    format_df = detect_format_issues(df)
    format_df.to_csv(FORMAT_PATH, index=False, encoding="utf-8-sig")

    summary = {
        "fuente": "Dataset principal TVEC",
        "input_path": input_path,
        "total_rows": int(total_rows),
        "total_columns": int(total_columns),
        "duplicate_rows": duplicate_rows,
        "columns_with_nulls": int((df.isna().sum() > 0).sum()),
        "archivos_generados": {
            "analisis_nulos": NULLS_PATH,
            "tipos_de_datos": TYPES_PATH,
            "duplicados": DUPLICATES_PATH,
            "outliers": OUTLIERS_PATH,
            "problemas_formato": FORMAT_PATH
        }
    }

    with open(SUMMARY_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False)

    print("Perfil TVEC generado.")
    print(f"Archivo: {input_path}")
    print(f"Filas: {total_rows} | Columnas: {total_columns}")
    print(f"Filas duplicadas: {duplicate_rows}")
    print(f"Columnas con nulos: {summary['columns_with_nulls']}")
    print(f"Reportes en: {OUTPUT_DIR}")


if __name__ == "__main__":
    profile_tvec()