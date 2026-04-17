import psycopg2
from psycopg2.extras import execute_values

DB_CONFIG = {
    "host": "localhost",
    "database": "dw_ODS16",
    "user": "postgres",
    "password": "Papofutbol",
    "port": 5432
}

def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def load_to_dw(dim_tiempo, dim_entidad, dim_proveedor, dim_estado, dim_agregacion, fact_raw):
    conn = get_connection()
    cur = conn.cursor()

    # ---------- INSERT DIMS ----------
    execute_values(
        cur,
        """
        INSERT INTO dim_tiempo (fecha, anio, mes, dia, trimestre)
        VALUES %s
        ON CONFLICT (fecha) DO NOTHING
        """,
        dim_tiempo[["fecha", "anio", "mes", "dia", "trimestre"]].values
    )

    execute_values(
        cur,
        """
        INSERT INTO dim_entidad (rama_de_la_entidad, orden_de_la_entidad, sector_de_la_entidad, entidad, solicitante)
        VALUES %s
        ON CONFLICT (rama_de_la_entidad, orden_de_la_entidad, sector_de_la_entidad, entidad, solicitante) DO NOTHING
        """,
        dim_entidad[["rama_de_la_entidad","orden_de_la_entidad","sector_de_la_entidad","entidad","solicitante"]].values
    )

    execute_values(
        cur,
        """
        INSERT INTO dim_proveedor (proveedor)
        VALUES %s
        ON CONFLICT (proveedor) DO NOTHING
        """,
        dim_proveedor[["proveedor"]].values
    )

    execute_values(
        cur,
        """
        INSERT INTO dim_estado (estado)
        VALUES %s
        ON CONFLICT (estado) DO NOTHING
        """,
        dim_estado[["estado"]].values
    )

    execute_values(
        cur,
        """
        INSERT INTO dim_agregacion (agregacion)
        VALUES %s
        ON CONFLICT (agregacion) DO NOTHING
        """,
        dim_agregacion[["agregacion"]].values
    )

    conn.commit()

    # ---------- MAPAS ----------
    cur.execute("SELECT tiempo_key, fecha FROM dim_tiempo;")
    tiempo_map = {r[1]: r[0] for r in cur.fetchall()}

    cur.execute("""
        SELECT entidad_key, rama_de_la_entidad, orden_de_la_entidad, sector_de_la_entidad, entidad, solicitante
        FROM dim_entidad;
    """)
    entidad_map = {(r[1], r[2], r[3], r[4], r[5]): r[0] for r in cur.fetchall()}

    cur.execute("SELECT proveedor_key, proveedor FROM dim_proveedor;")
    proveedor_map = {r[1]: r[0] for r in cur.fetchall()}

    cur.execute("SELECT estado_key, estado FROM dim_estado;")
    estado_map = {r[1]: r[0] for r in cur.fetchall()}

    cur.execute("SELECT agregacion_key, agregacion FROM dim_agregacion;")
    agregacion_map = {r[1]: r[0] for r in cur.fetchall()}

    # ---------- FACT ROWS ----------
    fact_rows = []
    for _, row in fact_raw.iterrows():
        tiempo_key = tiempo_map.get(row["fecha"])
        entidad_key = entidad_map.get((
            row["rama_de_la_entidad"], row["orden_de_la_entidad"], row["sector_de_la_entidad"],
            row["entidad"], row["solicitante"]
        ))
        proveedor_key = proveedor_map.get(row["proveedor"])
        estado_key = estado_map.get(row["estado"])
        agregacion_key = agregacion_map.get(row["agregacion"])

        if None in [tiempo_key, entidad_key, proveedor_key, estado_key, agregacion_key]:
            continue

        # solicitud
        solicitud = row["solicitud"]
        if solicitud is not None and str(solicitud) not in {"nan", "None"}:
            try:
                solicitud = int(solicitud)
            except:
                solicitud = None
        else:
            solicitud = None

        # total
        total = row["total"]
        if total is not None and str(total) not in {"nan", "None"}:
            try:
                total = float(total)
            except:
                total = None
        else:
            total = None

        # fecha_vence (NaT/nan -> NULL)
        fecha_vence = row["fecha_vence"]
        if fecha_vence is None or str(fecha_vence) in {"NaT", "nan", "None"}:
            fecha_vence = None

        # items (nan -> NULL)
        items = row["items"]
        if items is None or str(items) in {"nan", "None"}:
            items = None

        fact_rows.append((
            row["identificador_de_la_orden"],
            int(tiempo_key), int(entidad_key), int(proveedor_key), int(estado_key), int(agregacion_key),
            solicitud,
            fecha_vence,
            items,
            total
        ))

    # ---------- INSERT FACT ----------
    execute_values(
        cur,
        """
        INSERT INTO fact_orden_compra
        (identificador_de_la_orden, tiempo_key, entidad_key, proveedor_key, estado_key, agregacion_key,
         solicitud, fecha_vence, items, total)
        VALUES %s
        ON CONFLICT (identificador_de_la_orden) DO NOTHING
        """,
        fact_rows,
        page_size=2000
    )

    conn.commit()
    cur.close()
    conn.close()