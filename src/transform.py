import re
import pandas as pd

COL_RENAME = {
    "Año": "anio",
    "Identificador de la Orden": "identificador_de_la_orden",
    "Rama de la Entidad": "rama_de_la_entidad",
    "Orden de la Entidad": "orden_de_la_entidad",
    "Sector de la Entidad": "sector_de_la_entidad",
    "Entidad": "entidad",
    "Solicitante": "solicitante",
    "Fecha": "fecha",
    "Fecha vence": "fecha_vence",
    "Proveedor": "proveedor",
    "Estado": "estado",
    "Solicitud": "solicitud",
    "Items": "items",
    "Total": "total",
    "Agregacion": "agregacion",
    "Ciudad": "ciudad",
    "Entidad Obigada": "entidad_obigada",  # viene así en el CSV
    "EsPostconflicto": "es_postconflicto",
    "NIT Proveedor": "nit_proveedor",
    "Actividad Economica Proveedor": "actividad_economica_proveedor",
    "NIT Entidad": "nit_entidad",
    "ID Entidad": "id_entidad",
}

def _parse_money(x):
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return None
    s = str(x).strip()
    if s == "" or s.lower() in {"nan", "none"}:
        return None

    # deja solo digitos, coma, punto y signo menos
    s = re.sub(r"[^0-9,.\-]", "", s)

    # 1.234.567,89 -> 1234567.89
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".")
    # 12345,67 -> 12345.67
    elif "," in s and "." not in s:
        s = s.replace(",", ".")

    try:
        return float(s)
    except:
        return None

def _clean_id_int(x):
    # "243.596" -> 243596 (deja solo dígitos)
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return None
    s = str(x).strip()
    if s == "" or s.lower() in {"nan", "none"}:
        return None

    s = re.sub(r"[^0-9]", "", s)
    if s == "":
        return None
    try:
        return int(s)
    except:
        return None

def transform(raw: pd.DataFrame):
    df = raw.copy().rename(columns=COL_RENAME)

    # ---------- fechas ----------
    df["fecha"] = pd.to_datetime(df["fecha"], errors="coerce").dt.date
    df["fecha_vence"] = pd.to_datetime(df["fecha_vence"], errors="coerce").dt.date

    # NaT -> None (para SQL)
    df["fecha_vence"] = df["fecha_vence"].where(pd.notna(df["fecha_vence"]), None)

    # ---------- anio ----------
    # limpiar dejando solo dígitos (por si viene "2024.0", " 2024 ", etc.)
    anio_clean = df["anio"].astype(str).str.strip()
    anio_clean = anio_clean.str.replace(r"[^0-9]", "", regex=True)
    anio_clean = anio_clean.replace({"": None, "nan": None, "None": None})
    df["anio"] = pd.to_numeric(anio_clean, errors="coerce").astype("Int64")

    # ---------- total / solicitud ----------
    df["total"] = df["total"].apply(_parse_money)
    df["solicitud"] = df["solicitud"].apply(_clean_id_int).astype("Int64")

    # ---------- limpiar textos ----------
    text_cols = [
        "identificador_de_la_orden", "rama_de_la_entidad", "orden_de_la_entidad", "sector_de_la_entidad",
        "entidad", "solicitante", "proveedor", "estado", "items", "agregacion", "ciudad",
        "entidad_obigada", "es_postconflicto", "nit_proveedor", "actividad_economica_proveedor",
        "nit_entidad", "id_entidad"
    ]
    for c in text_cols:
        df[c] = df[c].astype(str).str.strip().replace({"nan": None, "None": None, "": None})

    # ---------- quitar filas críticas ----------
    df = df.dropna(subset=[
        "identificador_de_la_orden", "fecha", "entidad", "proveedor", "estado", "agregacion"
    ])

    # ---- dimensiones ----
    dim_tiempo = df[["fecha"]].drop_duplicates().copy()
    d = pd.to_datetime(dim_tiempo["fecha"])
    dim_tiempo["anio"] = d.dt.year
    dim_tiempo["mes"] = d.dt.month
    dim_tiempo["dia"] = d.dt.day
    dim_tiempo["trimestre"] = d.dt.quarter

    dim_entidad = df[[
        "rama_de_la_entidad", "orden_de_la_entidad", "sector_de_la_entidad", "entidad", "solicitante"
    ]].drop_duplicates()

    dim_proveedor = df[["proveedor"]].drop_duplicates()
    dim_estado = df[["estado"]].drop_duplicates()
    dim_agregacion = df[["agregacion"]].drop_duplicates()

    # ---- fact raw (sin keys) ----
    fact_raw = df[[
        "identificador_de_la_orden", "fecha", "fecha_vence",
        "rama_de_la_entidad", "orden_de_la_entidad", "sector_de_la_entidad", "entidad", "solicitante",
        "proveedor", "estado", "agregacion",
        "solicitud", "items", "total"
    ]].copy()

    return dim_tiempo, dim_entidad, dim_proveedor, dim_estado, dim_agregacion, fact_raw