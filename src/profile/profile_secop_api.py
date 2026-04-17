import os
import json
import pandas as pd


INPUT_PATH = "data/api/secop_processes_raw.csv"
OUTPUT_DIR = "reports/profiling"
SUMMARY_PATH = f"{OUTPUT_DIR}/secop_api_profile_summary.json"
NULLS_PATH = f"{OUTPUT_DIR}/secop_api_nulls.csv"
TYPES_PATH = f"{OUTPUT_DIR}/secop_api_data_types.csv"
DUPLICATES_PATH = f"{OUTPUT_DIR}/secop_api_duplicates.csv"
OUTLIERS_PATH = f"{OUTPUT_DIR}/secop_api_outliers.csv"
FORMAT_PATH = f"{OUTPUT_DIR}/secop_api_format_issues.csv"


def detect_outliers_iqr(df, columns):
    results = []

    for col in columns:
        numeric_series = pd.to_numeric(df[col], errors="coerce").dropna()

        if numeric_series.empty:
            continue

        q1 = numeric_series.quantile(0.25)
        q3 = numeric_series.quantile(0.75)
        iqr = q3 - q1

        lower_limit = q1 - 1.5 * iqr
        upper_limit = q3 + 1.5 * iqr

        outlier_count = ((numeric_series < lower_limit) | (numeric_series > upper_limit)).sum()

        results.append({
            "column": col,
            "valid_numeric_values": int(numeric_series.count()),
            "lower_limit": float(lower_limit),
            "upper_limit": float(upper_limit),
            "outlier_count": int(outlier_count)
        })

    return pd.DataFrame(results)


def detect_format_issues(df):
    results = []

    text_columns = df.select_dtypes(include=["object"]).columns

    for col in text_columns:
        series = df[col].dropna().astype(str)

        if series.empty:
            continue

        leading_trailing_spaces = series.ne(series.str.strip()).sum()
        empty_strings = series.str.strip().eq("").sum()
        duplicated_spaces = series.str.contains(r"\s{2,}", regex=True).sum()

        results.append({
            "column": col,
            "leading_trailing_spaces": int(leading_trailing_spaces),
            "empty_strings": int(empty_strings),
            "duplicated_spaces": int(duplicated_spaces)
        })

    return pd.DataFrame(results)


def profile_secop_api():
    print("Starting SECOP II API profiling...")

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    df = pd.read_csv(INPUT_PATH, low_memory=False)

    total_rows = len(df)
    total_columns = len(df.columns)
    duplicate_rows = df.duplicated().sum()

    # Null analysis
    nulls_df = pd.DataFrame({
        "column": df.columns,
        "null_count": df.isna().sum().values,
        "null_percentage": (df.isna().sum().values / total_rows) * 100
    }).sort_values(by="null_percentage", ascending=False)

    nulls_df.to_csv(NULLS_PATH, index=False, encoding="utf-8-sig")

    # Data types
    types_df = pd.DataFrame({
        "column": df.columns,
        "data_type": df.dtypes.astype(str).values,
        "unique_values": df.nunique(dropna=True).values
    })

    types_df.to_csv(TYPES_PATH, index=False, encoding="utf-8-sig")

    # Duplicates
    duplicates_df = df[df.duplicated(keep=False)]
    duplicates_df.to_csv(DUPLICATES_PATH, index=False, encoding="utf-8-sig")

    # Outliers in possible numeric money/value columns
    possible_numeric_columns = [
        col for col in df.columns
        if any(word in col.lower() for word in ["valor", "precio", "cuantia", "cuant", "monto"])
    ]

    outliers_df = detect_outliers_iqr(df, possible_numeric_columns)
    outliers_df.to_csv(OUTLIERS_PATH, index=False, encoding="utf-8-sig")

    # Inconsistent formatting
    format_df = detect_format_issues(df)
    format_df.to_csv(FORMAT_PATH, index=False, encoding="utf-8-sig")

    summary = {
        "source": "SECOP II API",
        "input_path": INPUT_PATH,
        "total_rows": int(total_rows),
        "total_columns": int(total_columns),
        "duplicate_rows": int(duplicate_rows),
        "columns_with_nulls": int((df.isna().sum() > 0).sum()),
        "possible_numeric_columns_analyzed_for_outliers": possible_numeric_columns,
        "output_files": {
            "null_analysis": NULLS_PATH,
            "data_types": TYPES_PATH,
            "duplicates": DUPLICATES_PATH,
            "outliers": OUTLIERS_PATH,
            "format_issues": FORMAT_PATH
        }
    }

    with open(SUMMARY_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False)

    print("SECOP II API profiling completed successfully.")
    print(f"Rows analyzed: {total_rows}")
    print(f"Columns analyzed: {total_columns}")
    print(f"Duplicate rows: {duplicate_rows}")
    print(f"Columns with nulls: {summary['columns_with_nulls']}")
    print(f"Reports saved in: {OUTPUT_DIR}")


if __name__ == "__main__":
    profile_secop_api()