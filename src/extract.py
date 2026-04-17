import pandas as pd

REQUIRED_COLS = [
    "Año","Identificador de la Orden","Rama de la Entidad","Orden de la Entidad",
    "Sector de la Entidad","Entidad","Solicitante","Fecha","Fecha vence",
    "Proveedor","Estado","Solicitud","Items","Total","Agregacion","Ciudad",
    "Entidad Obigada","EsPostconflicto","NIT Proveedor",
    "Actividad Economica Proveedor","NIT Entidad","ID Entidad"
]

def extract(csv_path: str) -> pd.DataFrame:
    df = pd.read_csv(csv_path, dtype=str, low_memory=False)

    missing = [c for c in REQUIRED_COLS if c not in df.columns]
    if missing:
        raise ValueError(f"Faltan columnas en el CSV: {missing}")

    return df