import os
import json
import pandas as pd


TVEC_PATH = "data/staging/tvec_orders_transformed.csv"
SECOP_PATH = "data/staging/secop_processes_transformed.csv"

OUTPUT_DIR = "data/staging"
REPORT_DIR = "reports/validation"

ENTITY_MATCHES_PATH = f"{OUTPUT_DIR}/entity_integration_matches.csv"
SUPPLIER_MATCHES_PATH = f"{OUTPUT_DIR}/supplier_integration_matches.csv"
INTEGRATION_REPORT_PATH = f"{REPORT_DIR}/integration_summary.json"


def read_csv(path):
    return pd.read_csv(path, low_memory=False)


def clean_key(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip()

    if value == "" or value.lower() in ["nan", "none", "null", "<na>"]:
        return pd.NA

    return value


def valid_key_series(series):
    return series.apply(clean_key)


def build_unique_dimension(df, key_col, keep_cols):
    available_cols = [col for col in keep_cols if col in df.columns]

    temp = df[[key_col] + available_cols].copy()
    temp[key_col] = valid_key_series(temp[key_col])
    temp = temp.dropna(subset=[key_col])

    # This avoids many-to-many explosions in the merge.
    temp = (
        temp.sort_values(by=[key_col])
        .drop_duplicates(subset=[key_col], keep="first")
        .reset_index(drop=True)
    )

    return temp


def build_entity_integration(tvec_df, secop_df):
    tvec_entities = build_unique_dimension(
        tvec_df,
        key_col="entity_match_key",
        keep_cols=[
            "entity_nit",
            "entity_name",
            "entity_id",
            "entity_sector",
            "entity_branch",
            "city"
        ]
    )

    secop_entities = build_unique_dimension(
        secop_df,
        key_col="entity_match_key",
        keep_cols=[
            "entity_nit",
            "entity_name",
            "entity_department",
            "entity_city"
        ]
    )

    matches = tvec_entities.merge(
        secop_entities,
        on="entity_match_key",
        how="inner",
        suffixes=("_tvec", "_secop")
    )

    return tvec_entities, secop_entities, matches


def build_supplier_integration(tvec_df, secop_df):
    tvec_suppliers = build_unique_dimension(
        tvec_df,
        key_col="supplier_match_key",
        keep_cols=[
            "supplier_nit",
            "supplier_name",
            "supplier_economic_activity"
        ]
    )

    secop_suppliers = build_unique_dimension(
        secop_df,
        key_col="supplier_match_key",
        keep_cols=[
            "supplier_nit",
            "supplier_name"
        ]
    )

    matches = tvec_suppliers.merge(
        secop_suppliers,
        on="supplier_match_key",
        how="inner",
        suffixes=("_tvec", "_secop")
    )

    return tvec_suppliers, secop_suppliers, matches


def build_name_based_supplier_integration(tvec_df, secop_df):
    tvec_name_suppliers = build_unique_dimension(
        tvec_df,
        key_col="supplier_name",
        keep_cols=[
            "supplier_nit",
            "supplier_economic_activity"
        ]
    )

    secop_name_suppliers = build_unique_dimension(
        secop_df,
        key_col="supplier_name",
        keep_cols=[
            "supplier_nit"
        ]
    )

    matches = tvec_name_suppliers.merge(
        secop_name_suppliers,
        on="supplier_name",
        how="inner",
        suffixes=("_tvec", "_secop")
    )

    return tvec_name_suppliers, secop_name_suppliers, matches


def build_name_based_entity_integration(tvec_df, secop_df):
    tvec_name_entities = build_unique_dimension(
        tvec_df,
        key_col="entity_name",
        keep_cols=[
            "entity_nit",
            "entity_id",
            "entity_sector",
            "entity_branch",
            "city"
        ]
    )

    secop_name_entities = build_unique_dimension(
        secop_df,
        key_col="entity_name",
        keep_cols=[
            "entity_nit",
            "entity_department",
            "entity_city"
        ]
    )

    matches = tvec_name_entities.merge(
        secop_name_entities,
        on="entity_name",
        how="inner",
        suffixes=("_tvec", "_secop")
    )

    return tvec_name_entities, secop_name_entities, matches


def calculate_match_rate(matches_count, base_count):
    if base_count == 0:
        return 0.0

    return round((matches_count / base_count) * 100, 2)


def count_non_null(df, column):
    if column not in df.columns:
        return 0

    return int(df[column].apply(clean_key).notna().sum())


def count_unique_non_null(df, column):
    if column not in df.columns:
        return 0

    return int(df[column].apply(clean_key).dropna().nunique())


def integrate_sources():
    print("Starting integration analysis between TVEC and SECOP II...")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    os.makedirs(REPORT_DIR, exist_ok=True)

    tvec_df = read_csv(TVEC_PATH)
    secop_df = read_csv(SECOP_PATH)

    print(f"TVEC rows: {len(tvec_df)}")
    print(f"SECOP II rows: {len(secop_df)}")

    # Match by preferred integration key: NIT when available, otherwise normalized name.
    tvec_entities, secop_entities, entity_matches = build_entity_integration(tvec_df, secop_df)
    tvec_suppliers, secop_suppliers, supplier_matches = build_supplier_integration(tvec_df, secop_df)

    # Additional diagnostic matches by normalized names only.
    tvec_name_entities, secop_name_entities, entity_name_matches = build_name_based_entity_integration(tvec_df, secop_df)
    tvec_name_suppliers, secop_name_suppliers, supplier_name_matches = build_name_based_supplier_integration(tvec_df, secop_df)

    entity_matches.to_csv(ENTITY_MATCHES_PATH, index=False, encoding="utf-8-sig")
    supplier_matches.to_csv(SUPPLIER_MATCHES_PATH, index=False, encoding="utf-8-sig")

    tvec_entity_count = len(tvec_entities)
    secop_entity_count = len(secop_entities)
    entity_match_count = len(entity_matches)

    tvec_supplier_count = len(tvec_suppliers)
    secop_supplier_count = len(secop_suppliers)
    supplier_match_count = len(supplier_matches)

    entity_name_match_count = len(entity_name_matches)
    supplier_name_match_count = len(supplier_name_matches)

    report = {
        "integration_strategy": (
            "Conformed dimensions based on entity, supplier and time attributes. "
            "The project does not force a row-level merge because TVEC purchase orders "
            "and SECOP II processes have different business grains."
        ),

        "source_row_counts": {
            "tvec_rows": int(len(tvec_df)),
            "secop_rows": int(len(secop_df))
        },

        "diagnostics": {
            "tvec_entity_nit_non_null": count_non_null(tvec_df, "entity_nit"),
            "secop_entity_nit_non_null": count_non_null(secop_df, "entity_nit"),
            "tvec_supplier_nit_non_null": count_non_null(tvec_df, "supplier_nit"),
            "secop_supplier_nit_non_null": count_non_null(secop_df, "supplier_nit"),
            "tvec_unique_entity_nit": count_unique_non_null(tvec_df, "entity_nit"),
            "secop_unique_entity_nit": count_unique_non_null(secop_df, "entity_nit"),
            "tvec_unique_supplier_nit": count_unique_non_null(tvec_df, "supplier_nit"),
            "secop_unique_supplier_nit": count_unique_non_null(secop_df, "supplier_nit"),
            "tvec_unique_entity_names": count_unique_non_null(tvec_df, "entity_name"),
            "secop_unique_entity_names": count_unique_non_null(secop_df, "entity_name"),
            "tvec_unique_supplier_names": count_unique_non_null(tvec_df, "supplier_name"),
            "secop_unique_supplier_names": count_unique_non_null(secop_df, "supplier_name")
        },

        "entity_integration": {
            "tvec_unique_entity_keys": int(tvec_entity_count),
            "secop_unique_entity_keys": int(secop_entity_count),
            "matched_entity_keys": int(entity_match_count),
            "entity_match_rate_over_tvec": calculate_match_rate(entity_match_count, tvec_entity_count),
            "entity_match_rate_over_secop": calculate_match_rate(entity_match_count, secop_entity_count),
            "matched_entity_names": int(entity_name_match_count),
            "entity_name_match_rate_over_tvec": calculate_match_rate(entity_name_match_count, len(tvec_name_entities)),
            "entity_name_match_rate_over_secop": calculate_match_rate(entity_name_match_count, len(secop_name_entities)),
            "output_file": ENTITY_MATCHES_PATH
        },

        "supplier_integration": {
            "tvec_unique_supplier_keys": int(tvec_supplier_count),
            "secop_unique_supplier_keys": int(secop_supplier_count),
            "matched_supplier_keys": int(supplier_match_count),
            "supplier_match_rate_over_tvec": calculate_match_rate(supplier_match_count, tvec_supplier_count),
            "supplier_match_rate_over_secop": calculate_match_rate(supplier_match_count, secop_supplier_count),
            "matched_supplier_names": int(supplier_name_match_count),
            "supplier_name_match_rate_over_tvec": calculate_match_rate(supplier_name_match_count, len(tvec_name_suppliers)),
            "supplier_name_match_rate_over_secop": calculate_match_rate(supplier_name_match_count, len(secop_name_suppliers)),
            "output_file": SUPPLIER_MATCHES_PATH
        },

        "design_decision": {
            "reason": (
                "A direct one-to-one merge was avoided because the two datasets represent "
                "different business events. TVEC is modeled at purchase order level, while "
                "SECOP II is modeled at contracting process level."
            ),
            "matching_priority": [
                "NIT-based matching through entity_match_key and supplier_match_key",
                "Normalized name matching as a diagnostic fallback",
                "Temporal attributes used later through shared dim_time"
            ],
            "modeling_impact": [
                "Preserve fact_purchase_order for TVEC",
                "Create fact_secop_process for SECOP II",
                "Share conformed dimensions such as dim_entity, dim_supplier and dim_time"
            ]
        }
    }

    with open(INTEGRATION_REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4, ensure_ascii=False)

    print("Integration analysis completed successfully.")
    print("")
    print("ENTITY INTEGRATION")
    print(f"Unique TVEC entity keys: {tvec_entity_count}")
    print(f"Unique SECOP entity keys: {secop_entity_count}")
    print(f"Matched entity keys: {entity_match_count}")
    print(f"Entity match rate over TVEC: {report['entity_integration']['entity_match_rate_over_tvec']}%")
    print(f"Entity match rate over SECOP: {report['entity_integration']['entity_match_rate_over_secop']}%")
    print(f"Matched entity names: {entity_name_match_count}")
    print("")
    print("SUPPLIER INTEGRATION")
    print(f"Unique TVEC supplier keys: {tvec_supplier_count}")
    print(f"Unique SECOP supplier keys: {secop_supplier_count}")
    print(f"Matched supplier keys: {supplier_match_count}")
    print(f"Supplier match rate over TVEC: {report['supplier_integration']['supplier_match_rate_over_tvec']}%")
    print(f"Supplier match rate over SECOP: {report['supplier_integration']['supplier_match_rate_over_secop']}%")
    print(f"Matched supplier names: {supplier_name_match_count}")
    print("")
    print("DIAGNOSTICS")
    print(f"TVEC supplier NIT non-null: {report['diagnostics']['tvec_supplier_nit_non_null']}")
    print(f"SECOP supplier NIT non-null: {report['diagnostics']['secop_supplier_nit_non_null']}")
    print(f"TVEC unique supplier names: {report['diagnostics']['tvec_unique_supplier_names']}")
    print(f"SECOP unique supplier names: {report['diagnostics']['secop_unique_supplier_names']}")
    print("")
    print(f"Entity matches saved in: {ENTITY_MATCHES_PATH}")
    print(f"Supplier matches saved in: {SUPPLIER_MATCHES_PATH}")
    print(f"Integration report saved in: {INTEGRATION_REPORT_PATH}")


if __name__ == "__main__":
    integrate_sources()