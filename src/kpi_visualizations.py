import os
import psycopg2
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.patheffects as pe
from matplotlib.ticker import FuncFormatter

DB_CONFIG = {
    "host": "localhost",
    "database": "dw_ODS16",
    "user": "postgres",
    "password": "Papofutbol",
    "port": 5432
}

PROCESSED_DIR = os.path.join("data", "processed")
VIZ_DIR = os.path.join("reports", "visualizations")

# --- tema dashboard oscuro ---
BG = "#0B0F14"
PANEL = "#0F1621"
GRID = "#2A3441"
TEXT = "#E8EEF6"
MUTED = "#A6B3C2"
ACCENT = "#00C2FF"
ACCENT2 = "#00FFAA"
ACCENT3 = "#A78BFA"
ACCENT4 = "#FF4DCC"

plt.rcParams.update({
    "figure.facecolor": BG,
    "axes.facecolor": PANEL,
    "axes.edgecolor": GRID,
    "axes.labelcolor": TEXT,
    "xtick.color": TEXT,
    "ytick.color": TEXT,
    "text.color": TEXT,
    "font.size": 11,
    "axes.titleweight": "bold",
})

def ensure_dirs():
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    os.makedirs(VIZ_DIR, exist_ok=True)

def get_connection():
    return psycopg2.connect(**DB_CONFIG)

def run_query(sql: str) -> pd.DataFrame:
    conn = get_connection()
    try:
        # Warning de pandas es normal con psycopg2. No afecta.
        return pd.read_sql(sql, conn)
    finally:
        conn.close()

def save_csv(df: pd.DataFrame, name: str):
    path = os.path.join(PROCESSED_DIR, name)
    df.to_csv(path, index=False)
    print(f"Saved CSV: {path}")

def save_fig(name: str):
    path = os.path.join(VIZ_DIR, name)
    plt.tight_layout()
    plt.savefig(path, dpi=220, facecolor=BG)
    plt.close()
    print(f"Saved PNG: {path}")

def style_axes(ax, title: str, subtitle: str | None = None):
    ax.set_title(title, pad=14)
    if subtitle:
        ax.text(0, 1.02, subtitle, transform=ax.transAxes, color=MUTED, fontsize=10, va="bottom")
    ax.grid(True, axis="both", alpha=0.35, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for s in ax.spines.values():
        s.set_color(GRID)

def bar_shadow(bars):
    for b in bars:
        b.set_path_effects([pe.SimplePatchShadow(offset=(2, -2), alpha=0.35), pe.Normal()])

def fmt_thousands_es(n: float) -> str:
    return f"{n:,.0f}".replace(",", ".")

def money_compact(x, pos=None):
    # formato compacto: 1.2K / 3.4M / 5.6B (billones en inglés = miles de millones)
    if x is None:
        return "$0"
    x = float(x)
    sign = "-" if x < 0 else ""
    x = abs(x)
    if x >= 1_000_000_000:
        return f"{sign}${x/1_000_000_000:.1f}B"
    if x >= 1_000_000:
        return f"{sign}${x/1_000_000:.1f}M"
    if x >= 1_000:
        return f"{sign}${x/1_000:.1f}K"
    return f"{sign}${x:.0f}"

def count_compact(x, pos=None):
    x = float(x)
    if x >= 1_000_000:
        return f"{x/1_000_000:.1f}M"
    if x >= 1_000:
        return f"{x/1_000:.1f}K"
    return f"{x:.0f}"

def add_bar_labels(ax, bars, is_money=False):
    for b in bars:
        v = b.get_width()
        label = money_compact(v) if is_money else fmt_thousands_es(v)
        ax.text(
            v,
            b.get_y() + b.get_height()/2,
            "  " + label,
            va="center",
            color=TEXT,
            path_effects=[pe.withStroke(linewidth=3, foreground=BG)]
        )

# ======================
# KPI SQL (9 KPIs)
# ======================

Q1 = """
SELECT t.anio, t.mes, COUNT(*) AS ordenes, SUM(f.total) AS gasto_total
FROM fact_orden_compra f
JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
WHERE f.total IS NOT NULL
GROUP BY t.anio, t.mes
ORDER BY t.anio, t.mes;
"""

Q2 = """
SELECT e.estado, COUNT(*) AS ordenes
FROM fact_orden_compra f
JOIN dim_estado e ON f.estado_key = e.estado_key
GROUP BY e.estado
ORDER BY ordenes DESC;
"""

Q3 = """
SELECT en.entidad, COUNT(*) AS ordenes, SUM(f.total) AS gasto_total, AVG(f.total) AS ticket_promedio
FROM fact_orden_compra f
JOIN dim_entidad en ON f.entidad_key = en.entidad_key
WHERE f.total IS NOT NULL
GROUP BY en.entidad
ORDER BY gasto_total DESC
LIMIT 10;
"""

Q4 = """
SELECT p.proveedor, COUNT(*) AS ordenes, SUM(f.total) AS gasto_total, AVG(f.total) AS ticket_promedio
FROM fact_orden_compra f
JOIN dim_proveedor p ON f.proveedor_key = p.proveedor_key
WHERE f.total IS NOT NULL
GROUP BY p.proveedor
ORDER BY gasto_total DESC
LIMIT 10;
"""

Q5 = """
SELECT s.estado,
       COUNT(*) AS ordenes_con_vencimiento,
       AVG((f.fecha_vence - t.fecha)) AS dias_promedio_vencimiento
FROM fact_orden_compra f
JOIN dim_estado s ON f.estado_key = s.estado_key
JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
WHERE f.fecha_vence IS NOT NULL
GROUP BY s.estado
ORDER BY dias_promedio_vencimiento DESC;
"""

Q6 = """
WITH tot AS (
  SELECT SUM(total) AS total_gasto
  FROM fact_orden_compra
  WHERE total IS NOT NULL
),
top10 AS (
  SELECT SUM(x.total) AS gasto_top10
  FROM (
    SELECT entidad_key, SUM(total) AS total
    FROM fact_orden_compra
    WHERE total IS NOT NULL
    GROUP BY entidad_key
    ORDER BY total DESC
    LIMIT 10
  ) x
)
SELECT
  top10.gasto_top10,
  tot.total_gasto,
  100.0 * top10.gasto_top10 / tot.total_gasto AS pct_gasto_top10_entidades
FROM top10, tot;
"""

Q7 = """
WITH tot AS (
  SELECT SUM(total) AS total_gasto
  FROM fact_orden_compra
  WHERE total IS NOT NULL
),
top10 AS (
  SELECT SUM(x.total) AS gasto_top10
  FROM (
    SELECT proveedor_key, SUM(total) AS total
    FROM fact_orden_compra
    WHERE total IS NOT NULL
    GROUP BY proveedor_key
    ORDER BY total DESC
    LIMIT 10
  ) x
)
SELECT
  top10.gasto_top10,
  tot.total_gasto,
  100.0 * top10.gasto_top10 / tot.total_gasto AS pct_gasto_top10_proveedores
FROM top10, tot;
"""

Q8 = """
SELECT
  t.anio,
  AVG(f.total) AS ticket_promedio,
  percentile_cont(0.50) WITHIN GROUP (ORDER BY f.total) AS ticket_mediana
FROM fact_orden_compra f
JOIN dim_tiempo t ON f.tiempo_key = t.tiempo_key
WHERE f.total IS NOT NULL
GROUP BY t.anio
ORDER BY t.anio;
"""

Q9 = """
SELECT
  e.entidad,
  p.proveedor,
  COUNT(*) AS num_ordenes,
  AVG(f.total) AS ticket_promedio,
  SUM(f.total) AS gasto_total
FROM fact_orden_compra f
JOIN dim_entidad e ON f.entidad_key = e.entidad_key
JOIN dim_proveedor p ON f.proveedor_key = p.proveedor_key
WHERE f.total IS NOT NULL
GROUP BY e.entidad, p.proveedor
HAVING COUNT(*) >= 30 AND AVG(f.total) <= 5000000
ORDER BY num_ordenes DESC, gasto_total DESC
LIMIT 20;
"""

# ======================
# PLOTS
# ======================

def plot_kpi_1():
    df = run_query(Q1)
    save_csv(df, "kpi_1_gasto_ordenes_por_mes.csv")

    df["periodo"] = pd.to_datetime(df["anio"].astype(str) + "-" + df["mes"].astype(str) + "-01")

    plt.figure(figsize=(13, 5.8))
    ax = plt.gca()
    ax.plot(df["periodo"], df["gasto_total"], linewidth=3.2, color=ACCENT)

    style_axes(ax, "KPI 1 — Gasto total por mes", "Valores en $ (escala compacta). Fuente: DW (PostgreSQL)")
    ax.set_xlabel("Mes")
    ax.set_ylabel("Gasto total")
    ax.yaxis.set_major_formatter(FuncFormatter(money_compact))

    save_fig("kpi_1_gasto_total_por_mes.png")

def plot_kpi_2():
    df = run_query(Q2)
    save_csv(df, "kpi_2_ordenes_por_estado.csv")

    top = df.head(12).sort_values("ordenes")

    plt.figure(figsize=(13, 6.2))
    ax = plt.gca()
    bars = ax.barh(top["estado"], top["ordenes"], color=ACCENT2)
    bar_shadow(bars)

    style_axes(ax, "KPI 2 — Órdenes por estado (Top 12)", "Cantidad de órdenes")
    ax.set_xlabel("Órdenes")
    ax.xaxis.set_major_formatter(FuncFormatter(count_compact))
    add_bar_labels(ax, bars, is_money=False)

    save_fig("kpi_2_ordenes_por_estado_top12.png")

def plot_kpi_3():
    df = run_query(Q3)
    save_csv(df, "kpi_3_top10_entidades_por_gasto.csv")

    df2 = df.sort_values("gasto_total")

    plt.figure(figsize=(13, 6.2))
    ax = plt.gca()
    bars = ax.barh(df2["entidad"], df2["gasto_total"], color=ACCENT3)
    bar_shadow(bars)

    style_axes(ax, "KPI 3 — Top 10 entidades por gasto", "Gasto total (escala compacta)")
    ax.set_xlabel("Gasto total")
    ax.xaxis.set_major_formatter(FuncFormatter(money_compact))
    add_bar_labels(ax, bars, is_money=True)

    save_fig("kpi_3_top10_entidades_por_gasto.png")

def plot_kpi_4():
    df = run_query(Q4)
    save_csv(df, "kpi_4_top10_proveedores_por_gasto.csv")

    df2 = df.sort_values("gasto_total")

    plt.figure(figsize=(13, 6.2))
    ax = plt.gca()
    bars = ax.barh(df2["proveedor"], df2["gasto_total"], color=ACCENT)
    bar_shadow(bars)

    style_axes(ax, "KPI 4 — Top 10 proveedores por gasto", "Gasto total (escala compacta)")
    ax.set_xlabel("Gasto total")
    ax.xaxis.set_major_formatter(FuncFormatter(money_compact))
    add_bar_labels(ax, bars, is_money=True)

    save_fig("kpi_4_top10_proveedores_por_gasto.png")

def plot_kpi_5():
    df = run_query(Q5)
    save_csv(df, "kpi_5_dias_promedio_hasta_vencimiento_por_estado.csv")

    df2 = df.sort_values("dias_promedio_vencimiento")

    plt.figure(figsize=(13, 6.2))
    ax = plt.gca()
    bars = ax.barh(df2["estado"], df2["dias_promedio_vencimiento"], color=ACCENT2)
    bar_shadow(bars)

    style_axes(ax, "KPI 5 — Días promedio hasta vencimiento por estado", "Promedio de (Fecha vence - Fecha)")
    ax.set_xlabel("Días promedio")
    add_bar_labels(ax, bars, is_money=False)

    save_fig("kpi_5_dias_promedio_vencimiento_por_estado.png")

def donut_chart(ax, pct, title, subtitle, color_main):
    sizes = [pct, 100 - pct]
    colors = [color_main, GRID]

    ax.pie(
        sizes,
        startangle=90,
        colors=colors,
        wedgeprops=dict(width=0.35, edgecolor=PANEL)
    )

    ax.text(0, 0.05, f"{pct:.2f}%", ha="center", va="center",
            fontsize=36, weight="bold", color=TEXT)
    ax.text(0, -0.18, "Top 10", ha="center", va="center",
            fontsize=12, color=MUTED)

    ax.set_title(title, pad=18, fontsize=16, fontweight="bold")
    ax.text(0.5, 1.03, subtitle, transform=ax.transAxes, ha="center",
            fontsize=10, color=MUTED)
    ax.set_aspect("equal")

def plot_kpi_6_concentracion_entidades():
    df = run_query(Q6)
    save_csv(df, "kpi_6_pct_gasto_top10_entidades.csv")

    gasto_top10 = float(df["gasto_top10"].iloc[0])
    gasto_total = float(df["total_gasto"].iloc[0])
    pct = float(df["pct_gasto_top10_entidades"].iloc[0])
    resto = gasto_total - gasto_top10

    plt.figure(figsize=(10.5, 6.2))
    ax = plt.gca()

    donut_chart(
        ax,
        pct=pct,
        title="KPI 6 — Concentración de gasto (Top 10 Entidades)",
        subtitle="Top 10 vs Resto del gasto total",
        color_main=ACCENT3
    )

    plt.figtext(
        0.5, 0.05,
        f"Top 10: {fmt_thousands_es(gasto_top10)} | Resto: {fmt_thousands_es(resto)} | Total: {fmt_thousands_es(gasto_total)}",
        ha="center", color=TEXT, fontsize=11
    )

    save_fig("kpi_6_concentracion_top10_entidades_donut.png")

def plot_kpi_7_concentracion_proveedores():
    df = run_query(Q7)
    save_csv(df, "kpi_7_pct_gasto_top10_proveedores.csv")

    gasto_top10 = float(df["gasto_top10"].iloc[0])
    gasto_total = float(df["total_gasto"].iloc[0])
    pct = float(df["pct_gasto_top10_proveedores"].iloc[0])
    resto = gasto_total - gasto_top10

    plt.figure(figsize=(10.5, 6.2))
    ax = plt.gca()

    donut_chart(
        ax,
        pct=pct,
        title="KPI 7 — Concentración de gasto (Top 10 Proveedores)",
        subtitle="Top 10 vs Resto del gasto total",
        color_main=ACCENT2
    )

    plt.figtext(
        0.5, 0.05,
        f"Top 10: {fmt_thousands_es(gasto_top10)} | Resto: {fmt_thousands_es(resto)} | Total: {fmt_thousands_es(gasto_total)}",
        ha="center", color=TEXT, fontsize=11
    )

    save_fig("kpi_7_concentracion_top10_proveedores_donut.png")

def plot_kpi_8():
    df = run_query(Q8)
    save_csv(df, "kpi_8_ticket_promedio_y_mediana_por_anio.csv")

    plt.figure(figsize=(12, 5.6))
    ax = plt.gca()
    ax.plot(df["anio"], df["ticket_promedio"], marker="o", linewidth=3, color=ACCENT)
    ax.plot(df["anio"], df["ticket_mediana"], marker="o", linewidth=3, color=ACCENT2)

    style_axes(ax, "KPI 8 — Ticket promedio vs mediana por año", "Valores en $ (escala compacta)")
    ax.set_xlabel("Año")
    ax.set_ylabel("Ticket")
    ax.yaxis.set_major_formatter(FuncFormatter(money_compact))
    ax.legend(["Promedio", "Mediana"])

    save_fig("kpi_8_ticket_promedio_vs_mediana_por_anio.png")

def plot_kpi_9():
    df = run_query(Q9)
    save_csv(df, "kpi_9_fraccionamiento_entidad_proveedor.csv")

    df2 = df.head(15).sort_values("num_ordenes")
    labels = df2["entidad"].str.slice(0, 28) + " | " + df2["proveedor"].str.slice(0, 18)

    plt.figure(figsize=(13, 7.2))
    ax = plt.gca()
    bars = ax.barh(labels, df2["num_ordenes"], color=ACCENT4)
    bar_shadow(bars)

    style_axes(ax, "KPI 9 — Señal de fraccionamiento (Top 15)", "Muchas órdenes pequeñas por entidad-proveedor")
    ax.set_xlabel("Número de órdenes")
    ax.xaxis.set_major_formatter(FuncFormatter(count_compact))
    add_bar_labels(ax, bars, is_money=False)

    save_fig("kpi_9_fraccionamiento_top15.png")

def main():
    ensure_dirs()
    plot_kpi_1()
    plot_kpi_2()
    plot_kpi_3()
    plot_kpi_4()
    plot_kpi_5()
    plot_kpi_6_concentracion_entidades()
    plot_kpi_7_concentracion_proveedores()
    plot_kpi_8()
    plot_kpi_9()
    print("\n KPIs generados. Revisa /data/processed y /reports/visualizations")

if __name__ == "__main__":
    main()