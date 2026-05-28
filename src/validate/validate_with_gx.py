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
                "justification": "date_key es la FK que conecta los facts con dim_time."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "date_key",
                "justification": "No puede haber dos filas con el mismo date_key en la dimensión."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "date",
                "justification": "Sin fecha no hay análisis temporal posible."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_be_between",
                "column": "month",
                "min_value": 1,
                "max_value": 12,
                "justification": "El mes debe estar entre 1 y 12 — validación de rango básica."
            }
        ]
    },

    "dim_entity": {
        "path": f"{DW_DIR}/dim_entity.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_key",
                "justification": "entity_key es la surrogate key de la dimensión de entidades."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "entity_key",
                "justification": "Sin unicidad en entity_key el modelo dimensional queda roto."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_match_key",
                "justification": "entity_match_key es necesaria para el proceso de integración NIT/nombre."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_name",
                "justification": "entity_name ayuda a interpretar el análisis pero no rompe el modelo si falta."
            }
        ]
    },

    "dim_supplier": {
        "path": f"{DW_DIR}/dim_supplier.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_key",
                "justification": "supplier_key es la surrogate key de la dimensión de proveedores."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "supplier_key",
                "justification": "Sin unicidad en supplier_key el modelo dimensional queda roto."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_match_key",
                "justification": "supplier_match_key es necesaria para el proceso de integración."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_name",
                "justification": "supplier_name es útil para el análisis pero puede estar incompleto."
            }
        ]
    },

    "fact_purchase_order": {
        "path": f"{DW_DIR}/fact_purchase_order.csv",
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "purchase_order_key",
                "justification": "purchase_order_key define el grain de TVEC — no puede ser nulo."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "purchase_order_key",
                "justification": "No pueden existir dos órdenes de compra con la misma clave."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_key",
                "justification": "Toda orden de compra debe tener una entidad asociada."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "order_date_key",
                "justification": "Toda orden de compra debe tener posición temporal."
            },
            {
                "expectation": "expect_column_values_to_be_between",
                "column": "order_value",
                "min_value": 0,
                "max_value": None,
                "justification": "Un valor negativo en una orden de compra no tiene sentido en el dominio."
            }
        ],
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_key",
                "justification": "Algunos registros públicos no tienen proveedor registrado."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "location_key",
                "justification": "La localización puede estar incompleta en algunos registros de TVEC."
            }
        ]
    },

    "fact_secop_process": {
        "path": f"{DW_DIR}/fact_secop_process.csv",
        # Para SECOP II solo ponemos reglas críticas en el grain.
        # La API devuelve muchos campos opcionales, procesos sin adjudicar, precios en 0.
        # Bloquear el pipeline por eso sería un error — solo paramos si el grain se rompe.
        "critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "secop_process_key",
                "justification": "secop_process_key es la clave del grain de SECOP II."
            },
            {
                "expectation": "expect_column_values_to_be_unique",
                "column": "secop_process_key",
                "justification": "No puede haber procesos duplicados en el grain."
            }
        ],
        # reglas no críticas: se graban en el reporte pero el pipeline sigue
        "non_critical": [
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "entity_key",
                "justification": "El matching puede ser incompleto para entidades de SECOP II sin NIT."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "publication_date_key",
                "justification": "Algunos registros de SECOP II no tienen fecha de publicación parseable."
            },
            {
                "expectation": "expect_column_values_to_be_between",
                "column": "base_price",
                "min_value": 0,
                "max_value": None,
                "justification": "El precio base no debería ser negativo — la API puede devolver 0 o nulos."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "supplier_key",
                "justification": "Procesos sin adjudicar en SECOP II pueden no tener proveedor."
            },
            {
                "expectation": "expect_column_values_to_not_be_null",
                "column": "award_date_key",
                "justification": "El 90% de los procesos no están adjudicados — fecha de adjudicación ausente es normal."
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

    raise ValueError(f"Tipo de expectativa no soportado: {expectation_name}")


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
    print(f"  validando {table_name}...")

    path = table_config["path"]

    if not os.path.exists(path):
        raise FileNotFoundError(f"No se encontró el archivo para validar: {path}")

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
    print("Validando tablas con Great Expectations...")

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    table_results = []
    pipeline_should_stop = False

    for table_name, table_config in VALIDATION_CONFIG.items():
        result = validate_table(table_name, table_config)
        table_results.append(result)

        if not result["critical_success"]:
            pipeline_should_stop = True

    summary = {
        "herramienta": "Great Expectations",
        "etapa": "después de transformación, antes de carga al DW",
        "reglas_criticas": "Si falla una regla crítica, el pipeline se detiene.",
        "reglas_no_criticas": "Si falla una regla no crítica, se registra en el reporte pero el pipeline sigue.",
        "pipeline_should_stop": pipeline_should_stop,
        "tablas_validadas": len(table_results),
        "resultados": table_results
    }

    with open(GX_REPORT_PATH, "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=4, ensure_ascii=False, default=str)

    print("Validación GX completada.")
    print(f"Reporte guardado en: {GX_REPORT_PATH}")
    print(f"pipeline_should_stop: {pipeline_should_stop}")

    print("")
    for table_result in table_results:
        critico = "OK" if table_result['critical_success'] else "FALLO"
        no_critico = "OK" if table_result['non_critical_success'] else "advertencia"
        print(f"  {table_result['table']} → crítico: {critico} | no crítico: {no_critico}")

    if pipeline_should_stop:
        raise Exception(
            "Hay fallos en reglas críticas de GX. El pipeline no cargará datos hasta resolver esto."
        )


if __name__ == "__main__":
    validate_with_gx()