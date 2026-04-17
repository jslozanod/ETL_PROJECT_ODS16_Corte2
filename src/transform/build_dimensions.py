import os
import json
import pandas as pd


TVEC_PATH = "data/staging/tvec_orders_transformed.csv"
SECOP_PATH = "data/staging/secop_processes_transformed.csv"

OUTPUT_DIR = "data/processed/dw"
REPORT_PATH = "reports/validation/dimensions_build_summary.json"


def read_csv(path):
    return pd.read_csv(path, low_memory=False)


def clean_key(value):
    if pd.isna(value):
        return pd.NA

    value = str(value).strip()

    if value == "" or value.lower() in ["nan", "none", "null", "<na>"]:
        return pd.NA

    return value


def first_valid(series):
    cleaned = series.dropna()

    for value in cleaned:
        value = clean_key(value)
        if pd.notna(value):
            return value

    return pd.NA


def bool_any(series):
    return bool(series.fillna(False).astype(bool).any())


def build_dim_time(tvec_df, secop_df):
    date_sources = []

    if "order_date" in tvec_df.columns:
        date_sources.append(tvec_df["order_date"])

    if "expiration_date" in tvec_df.columns:
        date_sources.append(tvec_df["expiration_date"])

    if "publication_date" in secop_df.columns:
        date_sources.append(secop_df["publication_date"])

    if "award_date" in secop_df.columns:
        date_sources.append(secop_df["award_date"])

    all_dates = pd.concat(date_sources, ignore_index=True)
    all_dates = pd.to_datetime(all_dates, errors="coerce").dropna().drop_duplicates()

    dim_time = pd.DataFrame({
        "date": all_dates
    })

    dim_time["date_key"] = dim_time["date"].dt.strftime("%Y%m%d").astype(int)
    dim_time["year"] = dim_time["date"].dt.year
    dim_time["quarter"] = dim_time["date"].dt.quarter
    dim_time["month"] = dim_time["date"].dt.month
    dim_time["day"] = dim_time["date"].dt.day
    dim_time["day_of_week"] = dim_time["date"].dt.dayofweek + 1
    dim_time["month_name"] = dim_time["date"].dt.month_name()

    dim_time = dim_time[
        [
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "day",
            "day_of_week"
        ]
    ].sort_values("date_key")

    return dim_time


def build_dim_entity(tvec_df, secop_df):
    tvec_entities = pd.DataFrame({
        "entity_match_key": tvec_df.get("entity_match_key", pd.Series(dtype="object")),
        "entity_nit": tvec_df.get("entity_nit", pd.Series(dtype="object")),
        "entity_name": tvec_df.get("entity_name", pd.Series(dtype="object")),
        "entity_id": tvec_df.get("entity_id", pd.Series(dtype="object")),
        "entity_sector": tvec_df.get("entity_sector", pd.Series(dtype="object")),
        "entity_branch": tvec_df.get("entity_branch", pd.Series(dtype="object")),
        "entity_order": pd.NA,
        "entity_department": pd.NA,
        "entity_city": tvec_df.get("city", pd.Series(dtype="object")),
        "appears_in_tvec": True,
        "appears_in_secop": False
    })

    secop_entities = pd.DataFrame({
        "entity_match_key": secop_df.get("entity_match_key", pd.Series(dtype="object")),
        "entity_nit": secop_df.get("entity_nit", pd.Series(dtype="object")),
        "entity_name": secop_df.get("entity_name", pd.Series(dtype="object")),
        "entity_id": secop_df.get("entity_code", pd.Series(dtype="object")),
        "entity_sector": pd.NA,
        "entity_branch": pd.NA,
        "entity_order": secop_df.get("entity_order", pd.Series(dtype="object")),
        "entity_department": secop_df.get("entity_department", pd.Series(dtype="object")),
        "entity_city": secop_df.get("entity_city", pd.Series(dtype="object")),
        "appears_in_tvec": False,
        "appears_in_secop": True
    })

    entities = pd.concat([tvec_entities, secop_entities], ignore_index=True)
    entities["entity_match_key"] = entities["entity_match_key"].apply(clean_key)
    entities = entities.dropna(subset=["entity_match_key"])

    dim_entity = (
        entities
        .groupby("entity_match_key", as_index=False)
        .agg({
            "entity_nit": first_valid,
            "entity_name": first_valid,
            "entity_id": first_valid,
            "entity_sector": first_valid,
            "entity_branch": first_valid,
            "entity_order": first_valid,
            "entity_department": first_valid,
            "entity_city": first_valid,
            "appears_in_tvec": bool_any,
            "appears_in_secop": bool_any
        })
    )

    dim_entity.insert(0, "entity_key", range(1, len(dim_entity) + 1))

    return dim_entity


def build_dim_supplier(tvec_df, secop_df):
    tvec_suppliers = pd.DataFrame({
        "supplier_match_key": tvec_df.get("supplier_match_key", pd.Series(dtype="object")),
        "supplier_nit": tvec_df.get("supplier_nit", pd.Series(dtype="object")),
        "supplier_name": tvec_df.get("supplier_name", pd.Series(dtype="object")),
        "supplier_code": pd.NA,
        "supplier_economic_activity": tvec_df.get("supplier_economic_activity", pd.Series(dtype="object")),
        "supplier_department": pd.NA,
        "supplier_city": pd.NA,
        "appears_in_tvec": True,
        "appears_in_secop": False
    })

    secop_suppliers = pd.DataFrame({
        "supplier_match_key": secop_df.get("supplier_match_key", pd.Series(dtype="object")),
        "supplier_nit": secop_df.get("supplier_nit", pd.Series(dtype="object")),
        "supplier_name": secop_df.get("supplier_name", pd.Series(dtype="object")),
        "supplier_code": secop_df.get("supplier_code", pd.Series(dtype="object")),
        "supplier_economic_activity": pd.NA,
        "supplier_department": secop_df.get("supplier_department", pd.Series(dtype="object")),
        "supplier_city": secop_df.get("supplier_city", pd.Series(dtype="object")),
        "appears_in_tvec": False,
        "appears_in_secop": True
    })

    suppliers = pd.concat([tvec_suppliers, secop_suppliers], ignore_index=True)
    suppliers["supplier_match_key"] = suppliers["supplier_match_key"].apply(clean_key)
    suppliers = suppliers.dropna(subset=["supplier_match_key"])

    dim_supplier = (
        suppliers
        .groupby("supplier_match_key", as_index=False)
        .agg({
            "supplier_nit": first_valid,
            "supplier_name": first_valid,
            "supplier_code": first_valid,
            "supplier_economic_activity": first_valid,
            "supplier_department": first_valid,
            "supplier_city": first_valid,
            "appears_in_tvec": bool_any,
            "appears_in_secop": bool_any
        })
    )

    dim_supplier.insert(0, "supplier_key", range(1, len(dim_supplier) + 1))

    return dim_supplier


def build_dim_status(tvec_df, secop_df):
    tvec_status = pd.DataFrame({
        "status_name": tvec_df.get("status", pd.Series(dtype="object")),
        "status_source": "TVEC"
    })

    secop_status = pd.DataFrame({
        "status_name": secop_df.get("procedure_status", pd.Series(dtype="object")),
        "status_source": "SECOP II"
    })

    statuses = pd.concat([tvec_status, secop_status], ignore_index=True)
    statuses["status_name"] = statuses["status_name"].apply(clean_key)
    statuses = statuses.dropna(subset=["status_name"])
    statuses = statuses.drop_duplicates().reset_index(drop=True)

    statuses.insert(0, "status_key", range(1, len(statuses) + 1))

    return statuses


def build_dim_aggregation(tvec_df):
    dim_aggregation = pd.DataFrame({
        "aggregation_name": tvec_df.get("aggregation", pd.Series(dtype="object"))
    })

    dim_aggregation["aggregation_name"] = dim_aggregation["aggregation_name"].apply(clean_key)
    dim_aggregation = dim_aggregation.dropna(subset=["aggregation_name"])
    dim_aggregation = dim_aggregation.drop_duplicates().reset_index(drop=True)
    dim_aggregation.insert(0, "aggregation_key", range(1, len(dim_aggregation) + 1))

    return dim_aggregation


def build_dim_location(tvec_df, secop_df):
    tvec_locations = pd.DataFrame({
        "city": tvec_df.get("city", pd.Series(dtype="object")),
        "department": tvec_df.get("department", pd.Series(dtype="object")),
        "source": "TVEC"
    })

    secop_entity_locations = pd.DataFrame({
        "city": secop_df.get("entity_city", pd.Series(dtype="object")),
        "department": secop_df.get("entity_department", pd.Series(dtype="object")),
        "source": "SECOP_ENTITY"
    })

    secop_supplier_locations = pd.DataFrame({
        "city": secop_df.get("supplier_city", pd.Series(dtype="object")),
        "department": secop_df.get("supplier_department", pd.Series(dtype="object")),
        "source": "SECOP_SUPPLIER"
    })

    locations = pd.concat(
        [tvec_locations, secop_entity_locations, secop_supplier_locations],
        ignore_index=True
    )

    locations["city"] = locations["city"].apply(clean_key)
    locations["department"] = locations["department"].apply(clean_key)

    locations = locations.dropna(subset=["city"], how="all")
    locations = locations.drop_duplicates(subset=["city", "department"]).reset_index(drop=True)
    locations.insert(0, "location_key", range(1, len(locations) + 1))

    return locations


def build_dim_contracting_modality(secop_df):
    dim_modality = pd.DataFrame({
        "contracting_modality": secop_df.get("contracting_modality", pd.Series(dtype="object")),
        "modality_justification": secop_df.get("modality_justification", pd.Series(dtype="object"))
    })

    dim_modality["contracting_modality"] = dim_modality["contracting_modality"].apply(clean_key)
    dim_modality["modality_justification"] = dim_modality["modality_justification"].apply(clean_key)

    dim_modality = dim_modality.dropna(subset=["contracting_modality"])
    dim_modality = dim_modality.drop_duplicates().reset_index(drop=True)
    dim_modality.insert(0, "modality_key", range(1, len(dim_modality) + 1))

    return dim_modality


def build_dim_contract_type(secop_df):
    dim_contract_type = pd.DataFrame({
        "contract_type": secop_df.get("contract_type", pd.Series(dtype="object")),
        "contract_subtype": secop_df.get("contract_subtype", pd.Series(dtype="object"))
    })

    dim_contract_type["contract_type"] = dim_contract_type["contract_type"].apply(clean_key)
    dim_contract_type["contract_subtype"] = dim_contract_type["contract_subtype"].apply(clean_key)

    dim_contract_type = dim_contract_type.dropna(subset=["contract_type"])
    dim_contract_type = dim_contract_type.drop_duplicates().reset_index(drop=True)
    dim_contract_type.insert(0, "contract_type_key", range(1, len(dim_contract_type) + 1))

    return dim_contract_type


def save_dimension(df, filename):
    path = f"{OUTPUT_DIR}/{filename}"
    df.to_csv(path, index=False, encoding="utf-8-sig")
    return path


def build_dimensions():
    print("Starting dimensional model build...")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    os.makedirs("reports/validation", exist_ok=True)

    tvec_df = read_csv(TVEC_PATH)
    secop_df = read_csv(SECOP_PATH)

    dim_time = build_dim_time(tvec_df, secop_df)
    dim_entity = build_dim_entity(tvec_df, secop_df)
    dim_supplier = build_dim_supplier(tvec_df, secop_df)
    dim_status = build_dim_status(tvec_df, secop_df)
    dim_aggregation = build_dim_aggregation(tvec_df)
    dim_location = build_dim_location(tvec_df, secop_df)
    dim_contracting_modality = build_dim_contracting_modality(secop_df)
    dim_contract_type = build_dim_contract_type(secop_df)

    output_files = {
        "dim_time": save_dimension(dim_time, "dim_time.csv"),
        "dim_entity": save_dimension(dim_entity, "dim_entity.csv"),
        "dim_supplier": save_dimension(dim_supplier, "dim_supplier.csv"),
        "dim_status": save_dimension(dim_status, "dim_status.csv"),
        "dim_aggregation": save_dimension(dim_aggregation, "dim_aggregation.csv"),
        "dim_location": save_dimension(dim_location, "dim_location.csv"),
        "dim_contracting_modality": save_dimension(dim_contracting_modality, "dim_contracting_modality.csv"),
        "dim_contract_type": save_dimension(dim_contract_type, "dim_contract_type.csv")
    }

    summary = {
        "input_files": {
            "tvec": TVEC_PATH,
            "secop": SECOP_PATH
        },
        "dimension_row_counts": {
            "dim_time": int(len(dim_time)),
            "dim_entity": int(len(dim_entity)),
            "dim_supplier": int(len(dim_supplier)),
            "dim_status": int(len(dim_status)),
            "dim_aggregation": int(len(dim_aggregation)),
            "dim_location": int(len(dim_location)),
            "dim_contracting_modality": int(len(dim_contracting_modality)),
            "dim_contract_type": int(len(dim_contract_type))
        },
        "output_files": output_files,
        "modeling_decision": (
            "The dimensional model uses conformed dimensions to integrate TVEC and SECOP II. "
            "This preserves the original TVEC purchase order grain and adds SECOP II as a second fact source."
        )
    }

    with open(REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False, default=str)

    print("Dimensional model build completed successfully.")
    print("")
    print("DIMENSION ROW COUNTS")
    for name, count in summary["dimension_row_counts"].items():
        print(f"{name}: {count}")

    print("")
    print(f"Dimensions saved in: {OUTPUT_DIR}")
    print(f"Summary saved in: {REPORT_PATH}")


if __name__ == "__main__":
    build_dimensions()