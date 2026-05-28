from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


PROJECT_DIR = "/opt/airflow/project"


with DAG(
    dag_id="etl_ods16_pipeline",
    description="TVEC + SECOP II ETL pipeline with GX validation and PostgreSQL load",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["etl", "ods16", "tvec", "secop", "gx", "docker"],
) as dag:

    check_tvec_source = BashOperator(
        task_id="check_tvec_source",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -c \"from pathlib import Path; "
            "p=Path('data/raw/tienda_estado_colombiano.csv'); "
            "assert p.exists(), 'Archivo TVEC no encontrado en data/raw/'; "
            "print(f'Archivo TVEC encontrado: {p}')\""
        ),
    )

    extract_secop_api = BashOperator(
        task_id="extract_secop_api",
        bash_command=f"cd {PROJECT_DIR} && python src/extract/extract_secop_api.py",
    )

    profile_tvec = BashOperator(
        task_id="profile_tvec",
        bash_command=f"cd {PROJECT_DIR} && python src/profile/profile_tvec.py",
    )

    profile_secop_api = BashOperator(
        task_id="profile_secop_api",
        bash_command=f"cd {PROJECT_DIR} && python src/profile/profile_secop_api.py",
    )

    clean_tvec = BashOperator(
        task_id="clean_tvec",
        bash_command=f"cd {PROJECT_DIR} && python src/clean/clean_tvec.py",
    )

    clean_secop_api = BashOperator(
        task_id="clean_secop_api",
        bash_command=f"cd {PROJECT_DIR} && python src/clean/clean_secop_api.py",
    )

    transform_tvec = BashOperator(
        task_id="transform_tvec",
        bash_command=f"cd {PROJECT_DIR} && python src/transform/transform_tvec.py",
    )

    transform_secop_api = BashOperator(
        task_id="transform_secop_api",
        bash_command=f"cd {PROJECT_DIR} && python src/transform/transform_secop_api.py",
    )

    integrate_sources = BashOperator(
        task_id="integrate_sources",
        bash_command=f"cd {PROJECT_DIR} && python src/transform/integrate_sources.py",
    )

    build_dimensions = BashOperator(
        task_id="build_dimensions",
        bash_command=f"cd {PROJECT_DIR} && python src/transform/build_dimensions.py",
    )

    build_facts = BashOperator(
        task_id="build_facts",
        bash_command=f"cd {PROJECT_DIR} && python src/transform/build_facts.py",
    )

    validate_with_gx = BashOperator(
        task_id="validate_with_gx",
        bash_command=f"cd {PROJECT_DIR} && python src/validate/validate_with_gx.py",
    )

    load_dw = BashOperator(
        task_id="load_dw",
        bash_command=f"cd {PROJECT_DIR} && python src/load/load_dw.py",
    )

    check_tvec_source >> profile_tvec >> clean_tvec >> transform_tvec
    extract_secop_api >> profile_secop_api >> clean_secop_api >> transform_secop_api

    [transform_tvec, transform_secop_api] >> integrate_sources
    integrate_sources >> build_dimensions >> build_facts >> validate_with_gx >> load_dw