import os
import json
import pandas as pd
import great_expectations as gx


DW_DIR = "data/processed/dw"
OUTPUT_DIR = "reports/validation"
GX_REPORT_PATH = f"{OUTPUT_DIR}/gx_validation_summary.json"


VALIDATION_CONFIG = {
    "dim_time": {
        "path": f"{DW_DIR}/dim_time.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "date_key",
                "justification": "date_key is required to connect facts with dim_time."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "date_key",
                "justification": "Each date_key must be unique in dim_time."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "date",
                "justification": "The date column is mandatory for temporal analysis."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_be_between",
                "column": "month",
                "min_value": 1,
                "max_value": 12,
                "justification": "Month must be between 1 and 12."
            }
        ]
    },

    "dim_entity": {
        "path": f"{DW_DIR}/dim_entity.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_key",
                "justification": "entity_key is the surrogate key of dim_entity."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "entity_key",
                "justification": "entity_key must be unique."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_match_key",
                "justification": "entity_match_key is required for integration logic."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_name",
                "justification": "entity_name improves interpretability in analytics."
            }
        ]
    },

    "dim_supplier": {
        "path": f"{DW_DIR}/dim_supplier.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_key",
                "justification": "supplier_key is the surrogate key of dim_supplier."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "supplier_key",
                "justification": "supplier_key must be unique."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_match_key",
                "justification": "supplier_match_key is required for integration logic."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_name",
                "justification": "supplier_name is important for business interpretation."
            }
        ]
    },

    "fact_purchase_order": {
        "path": f"{DW_DIR}/fact_purchase_order.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "purchase_order_key",
                "justification": "purchase_order_key preserves the grain of TVEC."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "purchase_order_key",
                "justification": "There must be no duplicated purchase order grain."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_key",
                "justification": "Each purchase order must be linked to an entity."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "order_date_key",
                "justification": "Each purchase order must be linked to time."
            },
            {
                "expectation": "expect_column_values_to_be_between",
                "column": "order_value",
                "min_value": 0,
                "max_value": None,
                "justification": "Order value cannot be negative."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_key",
                "justification": "Supplier can be incomplete in some public records."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "location_key",
                "justification": "Location improves analysis but may be incomplete."
            }
        ]
    },

    "fact_secop_process": {
        "path": f"{DW_DIR}/fact_secop_process.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "secop_process_key",
                "justification": "secop_process_key preserves the grain of SECOP II."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "secop_process_key",
                "justification": "There must be no duplicated SECOP process grain."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_key",
                "justification": "Each SECOP process must be linked to an entity."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "publication_date_key",
                "justification": "Each SECOP process must be linked to publication date."
            },
            {
                "expectation": "expect_column_values_to_be_between",
                "column": "base_price",
                "min_value": 0,
                "max_value": None,
                "justification": "Base price cannot be negative."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_key",
                "justification": "Supplier may be incomplete in SECOP II."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "award_date_key",
                "justification": "Award date may be missing for not-awarded processes."
            }
        ]
    }
}


def get_batch_from_dataframe(df, asset_name):
    context = gx.get_context(mode="ephemeral")

    data_source = context.data_sources.add_pandas(name=f"{asset_name}_source")
    data_asset = data_source.add_dataframe_asset(name=f"{asset_name}_asset")
    batch_definition = data_asset.add_batch_definition_whole_dataframe(
        name=f"{asset_name}_batch_definition"
    )

    batch = batch_definition.get_batch(batch_parameters={"dataframe": df})
    return batch


def build_expectation(rule):
    expectation_name = rule["expectation"]
    column = rule["column"]

    if expectation_name == "expect_column_values_to_not_be_null":
        return gx.expectations.ExpectColumnValuesToNotBeNull(column=column)

    if expectation_name == "expect_column_values_to_be_unique":
        return gx.expectations.ExpectColumnValuesToBeUnique(column=column)

    if expectation_name == "expect_column_values_to_be_between":
        return gx.expectations.ExpectColumnValuesToBeBetween(
            column=column,
            min_value=rule.get("min_value"),
            max_value=rule.get("max_value")
        )

    raise ValueError(f"Unsupported expectation: {expectation_name}")


def run_expectation(batch, rule):
    expectation = build_expectation(rule)
    result = batch.validate(expectation)

    result_data = getattr(result, "result", {}) or {}

    return {
        "expectation": rule["expectation"],
        "column": rule["column"],
        "success": bool(result.success),
        "justification": rule["justification"],
        "unexpected_count": int(result_data.get("unexpected_count", 0) or 0),
        "unexpected_percent": float(result_data.get("unexpected_percent", 0) or 0)
    }


def validate_table(table_name, table_config):
    print(f"Validating table: {table_name}")

    path = table_config["path"]

    if not os.path.exists(path):
        raise FileNotFoundError(f"Validation input not found: {path}")

    df = pd.read_csv(path, low_memory=False)
    batch = get_batch_from_dataframe(df, table_name)

    critical_results = []
    non_critical_results = []

    for rule in table_config["critical"]:
        critical_results.append(run_expectation(batch, rule))

    for rule in table_config["non_critical"]:
        non_critical_results.append(run_expectation(batch, rule))

    critical_success = all(result["success"] for result in critical_results)
    non_critical_success = all(result["success"] for result in non_critical_results)

    return {
        "table": table_name,
        "path": path,
        "rows": int(len(df)),
        "columns": int(len(df.columns)),
        "critical_success": critical_success,
        "non_critical_success": non_critical_success,
        "critical_results": critical_results,
        "non_critical_results": non_critical_results
    }


def validate_with_gx():
    print("Starting Great Expectations validation...")

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    table_results = []
    pipeline_should_stop = False

    for table_name, table_config in VALIDATION_CONFIG.items():
        result = validate_table(table_name, table_config)
        table_results.append(result)

        if not result["critical_success"]:
            pipeline_should_stop = True

    summary = {
        "tool": "Great Expectations",
        "validation_stage": "After transformation and before load",
        "critical_rule_behavior": "Critical failures stop the pipeline.",
        "non_critical_rule_behavior": "Non-critical failures are logged for review.",
        "pipeline_should_stop": pipeline_should_stop,
        "tables_validated": len(table_results),
        "results": table_results
    }

    with open(GX_REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False, default=str)

    print("Great Expectations validation completed.")
    print(f"Validation summary saved in: {GX_REPORT_PATH}")
    print(f"Pipeline should stop: {pipeline_should_stop}")

    print("")
    print("VALIDATION SUMMARY")
    for table_result in table_results:
        print(
            f"{table_result['table']} | "
            f"critical_success={table_result['critical_success']} | "
            f"non_critical_success={table_result['non_critical_success']}"
        )

    if pipeline_should_stop:
        raise Exception(
            "Critical validation failures were found. Pipeline stopped before load."
        )


if __name__ == "__main__":
    validate_with_gx()