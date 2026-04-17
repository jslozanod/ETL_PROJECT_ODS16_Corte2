import os
import json
import pandas as pd


TVEC_PATH = "data/staging/tvec_orders_transformed.csv"
SECOP_PATH = "data/staging/secop_processes_transformed.csv"

DW_DIR = "data/processed/dw"
REPORT_PATH = "reports/validation/facts_build_summary.json"

FACT_PURCHASE_ORDER_PATH = f"{DW_DIR}/fact_purchase_order.csv"
FACT_SECOP_PROCESS_PATH = f"{DW_DIR}/fact_secop_process.csv"


def read_csv(path):
    return pd.read_csv(path, low_memory=False)


def clean_key(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip()

    if value == "" or value.lower() in ["nan", "none", "null", "<na>"]:
        return pd.NA

    return value


def safe_key(value):
    value = clean_key(value)
    if pd.isna(value):
        return "__MISSING__"
    return str(value)


def build_date_key(series):
    dates = pd.to_datetime(series, errors="coerce")
    return dates.dt.strftime("%Y%m%d").replace("NaT", pd.NA)


def make_tuple_key(*values):
    return tuple(safe_key(value) for value in values)


def load_dimensions():
    dimensions = {
        "dim_time": read_csv(f"{DW_DIR}/dim_time.csv"),
        "dim_entity": read_csv(f"{DW_DIR}/dim_entity.csv"),
        "dim_supplier": read_csv(f"{DW_DIR}/dim_supplier.csv"),
        "dim_status": read_csv(f"{DW_DIR}/dim_status.csv"),
        "dim_aggregation": read_csv(f"{DW_DIR}/dim_aggregation.csv"),
        "dim_location": read_csv(f"{DW_DIR}/dim_location.csv"),
        "dim_contracting_modality": read_csv(f"{DW_DIR}/dim_contracting_modality.csv"),
        "dim_contract_type": read_csv(f"{DW_DIR}/dim_contract_type.csv")
    }

    return dimensions


def build_mapping_from_column(df, business_col, surrogate_col):
    temp = df[[business_col, surrogate_col]].copy()
    temp[business_col] = temp[business_col].apply(clean_key)
    temp = temp.dropna(subset=[business_col])
    temp = temp.drop_duplicates(subset=[business_col], keep="first")

    return dict(zip(temp[business_col].astype(str), temp[surrogate_col]))


def build_status_mapping(dim_status):
    mapping = {}

    for _, row in dim_status.iterrows():
        key = make_tuple_key(row["status_name"], row["status_source"])
        mapping[key] = row["status_key"]

    return mapping


def build_location_mapping(dim_location):
    mapping = {}

    for _, row in dim_location.iterrows():
        key = make_tuple_key(row.get("city"), row.get("department"))
        mapping[key] = row["location_key"]

    return mapping


def build_modality_mapping(dim_modality):
    mapping = {}

    for _, row in dim_modality.iterrows():
        key = make_tuple_key(
            row.get("contracting_modality"),
            row.get("modality_justification")
        )
        mapping[key] = row["modality_key"]

    return mapping


def build_contract_type_mapping(dim_contract_type):
    mapping = {}

    for _, row in dim_contract_type.iterrows():
        key = make_tuple_key(
            row.get("contract_type"),
            row.get("contract_subtype")
        )
        mapping[key] = row["contract_type_key"]

    return mapping


def to_nullable_int(series):
    return pd.to_numeric(series, errors="coerce").astype("Int64")


def build_fact_purchase_order(tvec_df, mappings):
    fact = pd.DataFrame()

    fact["purchase_order_key"] = tvec_df["purchase_order_key"]

    fact["order_id"] = tvec_df["order_id"]
    fact["order_reference"] = tvec_df["order_reference"]

    fact["order_date_key"] = build_date_key(tvec_df["order_date"])
    fact["expiration_date_key"] = build_date_key(tvec_df["expiration_date"])

    fact["entity_key"] = (
        tvec_df["entity_match_key"]
        .apply(clean_key)
        .astype("string")
        .map(mappings["entity"])
    )

    fact["supplier_key"] = (
        tvec_df["supplier_match_key"]
        .apply(clean_key)
        .astype("string")
        .map(mappings["supplier"])
    )

    fact["status_key"] = tvec_df["status"].apply(
        lambda value: mappings["status"].get(make_tuple_key(value, "TVEC"))
    )

    fact["aggregation_key"] = (
        tvec_df["aggregation"]
        .apply(clean_key)
        .astype("string")
        .map(mappings["aggregation"])
    )

    fact["location_key"] = tvec_df.apply(
        lambda row: mappings["location"].get(
            make_tuple_key(row.get("city"), row.get("department"))
        ),
        axis=1
    )

    fact["order_year"] = tvec_df["order_year"]
    fact["order_month"] = tvec_df["order_month"]
    fact["order_day"] = tvec_df["order_day"]

    fact["order_value"] = pd.to_numeric(tvec_df["order_value"], errors="coerce")

    fact["post_conflict"] = tvec_df["post_conflict"]
    fact["obligated_entity"] = tvec_df["obligated_entity"]

    key_columns = [
        "order_date_key",
        "expiration_date_key",
        "entity_key",
        "supplier_key",
        "status_key",
        "aggregation_key",
        "location_key",
        "order_year",
        "order_month",
        "order_day"
    ]

    for col in key_columns:
        fact[col] = to_nullable_int(fact[col])

    return fact


def build_fact_secop_process(secop_df, mappings):
    fact = pd.DataFrame()

    fact["secop_process_key"] = secop_df["secop_process_key"]

    fact["process_id"] = secop_df["process_id"]
    fact["process_reference"] = secop_df["process_reference"]

    fact["publication_date_key"] = build_date_key(secop_df["publication_date"])
    fact["award_date_key"] = build_date_key(secop_df["award_date"])

    fact["entity_key"] = (
        secop_df["entity_match_key"]
        .apply(clean_key)
        .astype("string")
        .map(mappings["entity"])
    )

    fact["supplier_key"] = (
        secop_df["supplier_match_key"]
        .apply(clean_key)
        .astype("string")
        .map(mappings["supplier"])
    )

    fact["status_key"] = secop_df["procedure_status"].apply(
        lambda value: mappings["status"].get(make_tuple_key(value, "SECOP II"))
    )

    fact["entity_location_key"] = secop_df.apply(
        lambda row: mappings["location"].get(
            make_tuple_key(row.get("entity_city"), row.get("entity_department"))
        ),
        axis=1
    )

    fact["supplier_location_key"] = secop_df.apply(
        lambda row: mappings["location"].get(
            make_tuple_key(row.get("supplier_city"), row.get("supplier_department"))
        ),
        axis=1
    )

    fact["modality_key"] = secop_df.apply(
        lambda row: mappings["modality"].get(
            make_tuple_key(
                row.get("contracting_modality"),
                row.get("modality_justification")
            )
        ),
        axis=1
    )

    fact["contract_type_key"] = secop_df.apply(
        lambda row: mappings["contract_type"].get(
            make_tuple_key(
                row.get("contract_type"),
                row.get("contract_subtype")
            )
        ),
        axis=1
    )

    fact["publication_year"] = secop_df["publication_year"]
    fact["publication_month"] = secop_df["publication_month"]
    fact["publication_day"] = secop_df["publication_day"]

    fact["base_price"] = pd.to_numeric(secop_df["base_price"], errors="coerce")
    fact["awarded_value"] = pd.to_numeric(secop_df["awarded_value"], errors="coerce")

    fact["adjudicated"] = secop_df["adjudicated"]
    fact["award_id"] = secop_df["award_id"]
    fact["category_code"] = secop_df["category_code"]
    fact["process_url"] = secop_df["process_url"]

    key_columns = [
        "publication_date_key",
        "award_date_key",
        "entity_key",
        "supplier_key",
        "status_key",
        "entity_location_key",
        "supplier_location_key",
        "modality_key",
        "contract_type_key",
        "publication_year",
        "publication_month",
        "publication_day"
    ]

    for col in key_columns:
        fact[col] = to_nullable_int(fact[col])

    return fact


def validate_fact_summary(fact_df, fact_name, business_key):
    summary = {
        "rows": int(len(fact_df)),
        "columns": int(len(fact_df.columns)),
        "duplicated_business_keys": int(fact_df[business_key].duplicated().sum()),
        "nulls_by_column": {
            col: int(fact_df[col].isna().sum())
            for col in fact_df.columns
        }
    }

    return summary


def build_facts():
    print("Starting fact tables build...")

    os.makedirs(DW_DIR, exist_ok=True)
    os.makedirs("reports/validation", exist_ok=True)

    tvec_df = read_csv(TVEC_PATH)
    secop_df = read_csv(SECOP_PATH)
    dimensions = load_dimensions()

    mappings = {
        "entity": build_mapping_from_column(
            dimensions["dim_entity"],
            "entity_match_key",
            "entity_key"
        ),
        "supplier": build_mapping_from_column(
            dimensions["dim_supplier"],
            "supplier_match_key",
            "supplier_key"
        ),
        "aggregation": build_mapping_from_column(
            dimensions["dim_aggregation"],
            "aggregation_name",
            "aggregation_key"
        ),
        "status": build_status_mapping(dimensions["dim_status"]),
        "location": build_location_mapping(dimensions["dim_location"]),
        "modality": build_modality_mapping(dimensions["dim_contracting_modality"]),
        "contract_type": build_contract_type_mapping(dimensions["dim_contract_type"])
    }

    fact_purchase_order = build_fact_purchase_order(tvec_df, mappings)
    fact_secop_process = build_fact_secop_process(secop_df, mappings)

    fact_purchase_order.to_csv(
        FACT_PURCHASE_ORDER_PATH,
        index=False,
        encoding="utf-8-sig"
    )

    fact_secop_process.to_csv(
        FACT_SECOP_PROCESS_PATH,
        index=False,
        encoding="utf-8-sig"
    )

    summary = {
        "input_files": {
            "tvec": TVEC_PATH,
            "secop": SECOP_PATH
        },
        "output_files": {
            "fact_purchase_order": FACT_PURCHASE_ORDER_PATH,
            "fact_secop_process": FACT_SECOP_PROCESS_PATH
        },
        "fact_purchase_order": validate_fact_summary(
            fact_purchase_order,
            "fact_purchase_order",
            "purchase_order_key"
        ),
        "fact_secop_process": validate_fact_summary(
            fact_secop_process,
            "fact_secop_process",
            "secop_process_key"
        ),
        "grain": {
            "fact_purchase_order": "One row represents one TVEC purchase order.",
            "fact_secop_process": "One row represents one SECOP II contracting process."
        },
        "design_decision": (
            "The project builds two fact tables because TVEC and SECOP II have different "
            "business grains. Both facts share conformed dimensions such as entity, supplier, "
            "time, status and location."
        )
    }

    with open(REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False, default=str)

    print("Fact tables build completed successfully.")
    print("")
    print("FACT ROW COUNTS")
    print(f"fact_purchase_order: {len(fact_purchase_order)}")
    print(f"fact_secop_process: {len(fact_secop_process)}")
    print("")
    print("DUPLICATED BUSINESS KEYS")
    print(
        "fact_purchase_order:",
        summary["fact_purchase_order"]["duplicated_business_keys"]
    )
    print(
        "fact_secop_process:",
        summary["fact_secop_process"]["duplicated_business_keys"]
    )
    print("")
    print(f"Fact purchase order saved in: {FACT_PURCHASE_ORDER_PATH}")
    print(f"Fact SECOP process saved in: {FACT_SECOP_PROCESS_PATH}")
    print(f"Summary saved in: {REPORT_PATH}")


if __name__ == "__main__":
    build_facts()