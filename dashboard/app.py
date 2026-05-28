"""
Colombia Procurement Intelligence Center
Dashboard Ejecutivo — ETL ODS16 · Entrega Final
Streamlit + PostgreSQL (schema dw) + Plotly

KPIs cubiertos:
  KPI-01  Gasto Total TVEC
  KPI-02  Total Órdenes de Compra
  KPI-03  Ticket Promedio por Orden
  KPI-04  HHI Concentración de Proveedores
  KPI-05  Participación del Top 10 de Proveedores
  KPI-06  Tasa de Adjudicación SECOP II
  KPI-07  Ciclo Promedio de Adjudicación (días)
  KPI-08  Tasa de Contratación Directa
  KPI-09  Eficiencia de Precio (ratio adjudicado / base)
  KPI-10  Cobertura de Integración de Entidades
"""

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st
from sqlalchemy import create_engine


# ═══════════════════════════════════════════════════════════════════════════════
#  CONFIGURACIÓN
# ═══════════════════════════════════════════════════════════════════════════════

st.set_page_config(
    page_title="Colombia Procurement Intelligence Center",
    page_icon="🏛️",
    layout="wide",
    initial_sidebar_state="expanded",
)

ROOT_DIR    = Path(__file__).resolve().parents[1]
REPORTS_DIR = ROOT_DIR / "reports" / "validation"

# Paleta
C_TVEC   = "#00C2FF"
C_SECOP  = "#7C4DFF"
C_OK     = "#21C77A"
C_WARN   = "#F5A623"
C_DANGER = "#EF4444"
C_TEXT   = "#F3F6FB"
C_MUTED  = "#A9B4C7"
TMPL     = "plotly_dark"


# ═══════════════════════════════════════════════════════════════════════════════
#  CSS GLOBAL
# ═══════════════════════════════════════════════════════════════════════════════

st.markdown("""
<style>
/* ── fondo ── */
.stApp {
    background:
        radial-gradient(circle at 80% 5%,  rgba(124,77,255,.11), transparent 28%),
        radial-gradient(circle at  5% 90%, rgba(0,194,255,.08),  transparent 28%),
        #080E1C;
}
.block-container { padding-top:.9rem; padding-bottom:2rem; max-width:1640px; }

/* ── metric cards ── */
div[data-testid="stMetric"] {
    background: linear-gradient(145deg,#111828,#0d1421);
    border: 1px solid rgba(255,255,255,.07);
    padding: 16px 18px 10px;
    border-radius: 16px;
    box-shadow: 0 4px 22px rgba(0,0,0,.28);
    transition: border-color .2s;
}
div[data-testid="stMetric"]:hover { border-color:rgba(0,194,255,.35); }
div[data-testid="stMetricLabel"] p  { color:#A9B4C7!important; font-size:.85rem!important; font-weight:500!important; }
div[data-testid="stMetricValue"]    { color:#F3F6FB!important; font-size:1.4rem!important; }
div[data-testid="stMetricDelta"]    { font-size:.78rem!important; }

/* ── hero header ── */
.hero {
    padding: 1.4rem 1.8rem;
    border-radius: 20px;
    background: linear-gradient(135deg, rgba(0,194,255,.09), rgba(124,77,255,.13));
    border: 1px solid rgba(255,255,255,.07);
    margin-bottom: 1.1rem;
}
.hero-title { font-size:1.95rem; font-weight:700; color:#F3F6FB; margin-bottom:.25rem; }
.hero-sub   { font-size:.95rem; color:#C7D2E3; margin-bottom:.65rem; }
.badge {
    display:inline-block; padding:.22rem .55rem; border-radius:999px;
    margin:.15rem .25rem .15rem 0; font-size:.75rem; font-weight:600;
    background:rgba(255,255,255,.07); color:#E9EEF7;
    border:1px solid rgba(255,255,255,.10);
}

/* ── insight box ── */
.insight {
    background: rgba(255,255,255,.03);
    border-left: 3px solid #00C2FF;
    border-radius: 10px;
    padding: .8rem 1rem;
    margin-top: .6rem;
    font-size: .91rem;
    color: #D5DDEA;
    line-height: 1.55;
}
.insight b { color:#F3F6FB; }

/* ── section label ── */
.slabel {
    font-size:.72rem; font-weight:700; letter-spacing:.13em;
    color:#7C4DFF; text-transform:uppercase; margin-bottom:.35rem; margin-top:.1rem;
}

/* ── risk pills ── */
.pill-ok     { display:inline-block; padding:2px 11px; border-radius:999px; background:#064e3b; color:#6ee7b7; font-size:.77rem; font-weight:700; }
.pill-warn   { display:inline-block; padding:2px 11px; border-radius:999px; background:#78350f; color:#fcd34d; font-size:.77rem; font-weight:700; }
.pill-danger { display:inline-block; padding:2px 11px; border-radius:999px; background:#7f1d1d; color:#fca5a5; font-size:.77rem; font-weight:700; }

/* ── sidebar ── */
[data-testid="stSidebar"] { background:#09101E; border-right:1px solid rgba(255,255,255,.05); }
.scard {
    background:rgba(255,255,255,.03); border:1px solid rgba(255,255,255,.07);
    border-radius:12px; padding:.75rem .9rem; margin-bottom:.65rem;
}
.scard-title { font-weight:700; color:#F3F6FB; font-size:.86rem; margin-bottom:.25rem; }
.scard-body  { color:#A9B4C7; font-size:.80rem; line-height:1.5; }

/* ── misc ── */
hr { border-color:rgba(255,255,255,.06)!important; margin:.8rem 0!important; }
div[data-testid="stTabs"] button { font-weight:600!important; }
</style>
""", unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════════════════════════
#  CONEXIÓN DW
# ═══════════════════════════════════════════════════════════════════════════════

@st.cache_resource
def get_engine():
    def _conn():
        return psycopg2.connect(
            host="localhost", port=5434, dbname="etl_dw",
            user="postgres", password="postgres", client_encoding="utf8",
        )
    return create_engine("postgresql+psycopg2://", creator=_conn)


# ═══════════════════════════════════════════════════════════════════════════════
#  CARGA DE DATOS DESDE EL DATA WAREHOUSE
# ═══════════════════════════════════════════════════════════════════════════════

def _bool(s: pd.Series) -> pd.Series:
    return s.astype(str).str.strip().str.lower().isin(["true", "1", "yes", "si"])

def _json(path: Path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


@st.cache_data(show_spinner=False)
def load_all():
    engine = get_engine()
    with engine.connect() as conn:

        # ── TVEC: órdenes de compra con todas sus dimensiones ──────────────────
        tvec = pd.read_sql("""
            SELECT
                f.purchase_order_key,
                f.order_value,
                f.order_year,
                f.order_month,
                f.entity_key,
                f.supplier_key,
                de.entity_name,
                de.entity_nit,
                de.entity_sector,
                de.entity_branch,
                de.entity_department,
                de.entity_city,
                ds.supplier_name,
                ds.supplier_nit,
                da.aggregation_name,
                dl.city             AS location_city,
                dl.department       AS location_department
            FROM dw.fact_purchase_order f
            LEFT JOIN dw.dim_entity      de ON f.entity_key      = de.entity_key
            LEFT JOIN dw.dim_supplier    ds ON f.supplier_key     = ds.supplier_key
            LEFT JOIN dw.dim_aggregation da ON f.aggregation_key  = da.aggregation_key
            LEFT JOIN dw.dim_location    dl ON f.location_key     = dl.location_key
        """, conn)

        # ── SECOP II: procesos contractuales + ciclo de adjudicación ───────────
        secop = pd.read_sql("""
            SELECT
                f.secop_process_key,
                f.base_price,
                f.awarded_value,
                f.adjudicated,
                f.publication_year,
                f.publication_month,
                f.entity_key,
                f.supplier_key,
                de.entity_name,
                de.entity_nit,
                de.entity_department,
                ds.supplier_name,
                dcm.contracting_modality,
                dct.contract_type,
                dt_pub.date::date                              AS publication_date,
                dt_awd.date::date                              AS award_date,
                (dt_awd.date::date - dt_pub.date::date)        AS cycle_days
            FROM dw.fact_secop_process f
            LEFT JOIN dw.dim_entity               de     ON f.entity_key          = de.entity_key
            LEFT JOIN dw.dim_supplier             ds     ON f.supplier_key         = ds.supplier_key
            LEFT JOIN dw.dim_contracting_modality dcm    ON f.modality_key         = dcm.modality_key
            LEFT JOIN dw.dim_contract_type        dct    ON f.contract_type_key    = dct.contract_type_key
            LEFT JOIN dw.dim_time                 dt_pub ON f.publication_date_key = dt_pub.date_key
            LEFT JOIN dw.dim_time                 dt_awd ON f.award_date_key       = dt_awd.date_key
        """, conn)

        dim_entity   = pd.read_sql("SELECT * FROM dw.dim_entity",   conn)
        dim_supplier = pd.read_sql("SELECT * FROM dw.dim_supplier",  conn)

    # flags de integración
    for col in ["appears_in_tvec", "appears_in_secop"]:
        for df in [dim_entity, dim_supplier]:
            df[f"{col}_bool"] = _bool(df[col]) if col in df.columns else False

    return {
        "tvec":         tvec,
        "secop":        secop,
        "dim_entity":   dim_entity,
        "dim_supplier": dim_supplier,
        "gx":           _json(REPORTS_DIR / "gx_validation_summary.json"),
        "integration":  _json(REPORTS_DIR / "integration_summary.json"),
        "load_sum":     _json(REPORTS_DIR / "load_dw_summary.json"),
    }


data         = load_all()
tvec_raw     = data["tvec"]
secop_raw    = data["secop"]
dim_entity   = data["dim_entity"]
dim_supplier = data["dim_supplier"]
gx_sum       = data["gx"]
integ        = data["integration"] or {}


# ═══════════════════════════════════════════════════════════════════════════════
#  FORMATEADORES
# ═══════════════════════════════════════════════════════════════════════════════

def fmt_int(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "—"
    return f"{int(round(v)):,}".replace(",", ".")


def fmt_money(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "—"
    v = float(v)
    for thr, suf in [(1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")]:
        if abs(v) >= thr:
            return f"${v/thr:,.1f}{suf}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"${v:,.0f}".replace(",", ".")


def fmt_pct(v, d=1):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "—"
    return f"{float(v):.{d}f}%"


def fmt_days(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "—"
    return f"{float(v):.0f} días"


# ═══════════════════════════════════════════════════════════════════════════════
#  CÁLCULO DE KPIs PROFESIONALES
# ═══════════════════════════════════════════════════════════════════════════════

def kpi_hhi(df, group_col, value_col):
    """
    Herfindahl-Hirschman Index (0 – 10 000).
    Fórmula: Σ (cuota_i × 100)²
      < 1 500  → mercado competitivo
      1 500 – 2 500 → concentración moderada
      > 2 500  → alta concentración / riesgo de monopolio
    """
    total = df[value_col].fillna(0).sum()
    if total == 0:
        return 0.0
    shares = df.groupby(group_col)[value_col].sum() / total * 100
    return float((shares ** 2).sum())


def hhi_meta(hhi):
    if hhi < 1500:
        return "Mercado Competitivo", C_OK, "pill-ok"
    if hhi < 2500:
        return "Concentración Moderada", C_WARN, "pill-warn"
    return "Alta Concentración", C_DANGER, "pill-danger"


def kpi_top10_share(df, group_col, value_col):
    total = df[value_col].fillna(0).sum()
    if total == 0:
        return 0.0
    return df.groupby(group_col)[value_col].sum().nlargest(10).sum() / total * 100


def kpi_award_rate(secop_df):
    if secop_df.empty:
        return 0.0
    adj = _bool(secop_df["adjudicated"].astype(str))
    return adj.sum() / len(secop_df) * 100


def kpi_avg_cycle(secop_df):
    sub = secop_df[secop_df["cycle_days"].notna() & (secop_df["cycle_days"] >= 0)]
    return float(sub["cycle_days"].mean()) if not sub.empty else None


def kpi_direct_rate(secop_df):
    if secop_df.empty:
        return 0.0
    mask = secop_df["contracting_modality"].str.contains("directa", case=False, na=False)
    return mask.sum() / len(secop_df) * 100


def kpi_price_efficiency(secop_df):
    """Mediana de (valor adjudicado / precio base) para procesos adjudicados."""
    sub = secop_df[
        secop_df["base_price"].fillna(0).gt(0) &
        secop_df["awarded_value"].fillna(0).gt(0)
    ]
    if sub.empty:
        return None
    return float((sub["awarded_value"] / sub["base_price"]).median())


def kpi_yoy_growth(df, year_col, value_col):
    yearly = df.groupby(year_col)[value_col].sum().sort_index()
    if len(yearly) < 2:
        return None
    last, prev = yearly.iloc[-1], yearly.iloc[-2]
    return (last - prev) / prev * 100 if prev else None


# ═══════════════════════════════════════════════════════════════════════════════
#  HELPERS DE GRÁFICOS
# ═══════════════════════════════════════════════════════════════════════════════

def style(fig, title="", height=None):
    kw = dict(
        template=TMPL, title=title,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=C_TEXT, family="Arial"),
        margin=dict(l=20, r=20, t=58 if title else 18, b=20),
        title_font=dict(size=15, color=C_TEXT),
        legend_title_text="",
    )
    if height:
        kw["height"] = height
    fig.update_layout(**kw)
    return fig


def gauge_hhi(val):
    label, color, _ = hhi_meta(val)
    fig = go.Figure(go.Indicator(
        mode="gauge+number",
        value=round(val),
        title={
            "text": f"KPI-04 · Índice HHI de Proveedores<br>"
                    f"<sup style='font-size:11px'>{label}</sup>",
            "font": {"size": 13, "color": C_TEXT},
        },
        number={"font": {"size": 34, "color": C_TEXT}},
        gauge={
            "axis": {
                "range": [0, 10000],
                "tickcolor": C_MUTED, "tickwidth": 1,
                "tickvals": [0, 1500, 2500, 5000, 7500, 10000],
            },
            "bar": {"color": color, "thickness": 0.22},
            "bgcolor": "rgba(0,0,0,0)",
            "borderwidth": 0,
            "steps": [
                {"range": [0, 1500],    "color": "rgba(33,199,122,.11)"},
                {"range": [1500, 2500], "color": "rgba(245,166,35,.11)"},
                {"range": [2500, 10000],"color": "rgba(239,68,68,.11)"},
            ],
            "threshold": {
                "line": {"color": "white", "width": 3},
                "thickness": 0.72,
                "value": val,
            },
        },
    ))
    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=C_TEXT),
        height=265,
        margin=dict(l=30, r=30, t=75, b=5),
    )
    return fig


# ═══════════════════════════════════════════════════════════════════════════════
#  SIDEBAR — FILTROS GLOBALES
# ═══════════════════════════════════════════════════════════════════════════════

st.sidebar.markdown("## 🏛️ Control Center")
st.sidebar.caption("Colombia Procurement Intelligence · ETL ODS16")
st.sidebar.markdown("---")

all_years = sorted(
    pd.concat([
        tvec_raw["order_year"].dropna(),
        secop_raw["publication_year"].dropna(),
    ]).astype(int).unique().tolist(),
    reverse=True,
)

top_n      = st.sidebar.slider("Top N en rankings", 5, 20, 10)
sel_year   = st.sidebar.selectbox("Año", ["Todos"] + all_years)

all_depts  = sorted(tvec_raw["location_department"].dropna().astype(str).unique().tolist())
sel_dept   = st.sidebar.selectbox("Departamento", ["Todos"] + all_depts)

all_ents   = sorted(tvec_raw["entity_name"].dropna().astype(str).unique().tolist())
sel_entity = st.sidebar.selectbox("Entidad", ["Todos"] + all_ents)

st.sidebar.markdown("---")
st.sidebar.markdown("""
<div class="scard">
    <div class="scard-title">📡 Arquitectura del pipeline</div>
    <div class="scard-body">
        Datos en vivo desde <b>PostgreSQL</b> (schema <code>dw</code>).<br>
        Orquestado con <b>Apache Airflow</b> · Validado con <b>Great Expectations</b> ·
        Métricas en <b>Apache Kafka</b>.
    </div>
</div>
<div class="scard">
    <div class="scard-title">📂 Fuentes de datos</div>
    <div class="scard-body">
        <b>TVEC</b> · 160,783 órdenes de compra<br>
        <b>SECOP II API</b> · 48,666 procesos contractuales<br>
        <b>Integración:</b> ~51 % entidades coincidentes
    </div>
</div>
<div class="scard">
    <div class="scard-title">📊 10 KPIs cubiertos</div>
    <div class="scard-body">
        Gasto total · Ticket promedio · HHI · Top-10 share ·
        Tasa adjudicación · Ciclo contractual · Contratación directa ·
        Eficiencia de precio · YoY growth · Cobertura integración
    </div>
</div>
""", unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════════════════════════
#  FILTRAR DATOS
# ═══════════════════════════════════════════════════════════════════════════════

tvec  = tvec_raw.copy()
secop = secop_raw.copy()

if sel_year != "Todos":
    tvec  = tvec[tvec["order_year"]        == int(sel_year)]
    secop = secop[secop["publication_year"] == int(sel_year)]

if sel_dept != "Todos":
    tvec  = tvec[tvec["location_department"]  == sel_dept]
    secop = secop[secop["entity_department"]   == sel_dept]

if sel_entity != "Todos":
    tvec  = tvec[tvec["entity_name"]  == sel_entity]
    secop = secop[secop["entity_name"] == sel_entity]


# ═══════════════════════════════════════════════════════════════════════════════
#  CALCULAR KPIs
# ═══════════════════════════════════════════════════════════════════════════════

total_tvec_value  = float(tvec["order_value"].fillna(0).sum())
total_orders      = len(tvec)
avg_order         = float(tvec["order_value"].fillna(0).mean()) if total_orders else 0.0
total_processes   = len(secop)
total_awarded     = float(secop["awarded_value"].fillna(0).sum())
total_base        = float(secop["base_price"].fillna(0).sum())

hhi               = kpi_hhi(tvec, "supplier_name", "order_value")
top10_pct         = kpi_top10_share(tvec, "supplier_name", "order_value")
award_rate        = kpi_award_rate(secop)
avg_cycle         = kpi_avg_cycle(secop)
direct_rate       = kpi_direct_rate(secop)
price_eff         = kpi_price_efficiency(secop)
yoy               = kpi_yoy_growth(tvec_raw, "order_year", "order_value")

ent_integ         = integ.get("entity_integration", {})
sup_integ         = integ.get("supplier_integration", {})
integ_rate        = float(ent_integ.get("entity_match_rate_over_tvec", 0) or 0)
matched_ents      = int(ent_integ.get("matched_entity_keys", 0) or 0)
matched_sups      = int(sup_integ.get("matched_supplier_keys", 0) or 0)


# ═══════════════════════════════════════════════════════════════════════════════
#  HEADER PRINCIPAL
# ═══════════════════════════════════════════════════════════════════════════════

year_lbl   = "Todos los años" if sel_year   == "Todos" else str(sel_year)
dept_lbl   = "Todos los depts" if sel_dept  == "Todos" else sel_dept
entity_lbl = "Todas las entidades" if sel_entity == "Todos" else sel_entity[:45]

st.markdown(f"""
<div class="hero">
    <div class="hero-title">🏛️ Colombia Procurement Intelligence Center</div>
    <div class="hero-sub">
        Plataforma de analítica de compras públicas · Integración TVEC + SECOP II API ·
        Filtros activos: <b>{year_lbl}</b> · <b>{dept_lbl}</b> · <b>{entity_lbl}</b>
    </div>
    <span class="badge">Apache Airflow</span>
    <span class="badge">Great Expectations</span>
    <span class="badge">Apache Kafka</span>
    <span class="badge">PostgreSQL DW</span>
    <span class="badge">TVEC + SECOP II</span>
    <span class="badge">Streamlit</span>
</div>
""", unsafe_allow_html=True)

tab1, tab2, tab3, tab4 = st.tabs([
    "📊 Executive KPIs",
    "🎯 Concentración de Mercado",
    "📋 Análisis Contractual",
    "🔍 Calidad e Integración",
])


# ═══════════════════════════════════════════════════════════════════════════════
#  TAB 1 — EXECUTIVE KPIs
# ═══════════════════════════════════════════════════════════════════════════════

with tab1:

    # ── fila 1: KPIs monetarios y de volumen ──────────────────────────────────
    st.markdown('<p class="slabel">Volumen y Escala</p>', unsafe_allow_html=True)
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric(
        "💰 KPI-01 · Gasto Total TVEC",
        fmt_money(total_tvec_value),
        delta=f"YoY {fmt_pct(yoy)}" if yoy is not None else None,
        delta_color="normal",
        help="Suma total del valor de órdenes de compra TVEC (fact_purchase_order.order_value)",
    )
    c2.metric(
        "📦 KPI-02 · Órdenes de Compra",
        fmt_int(total_orders),
        help="Número total de órdenes únicas en fact_purchase_order",
    )
    c3.metric(
        "🎯 KPI-03 · Ticket Promedio TVEC",
        fmt_money(avg_order),
        help="Valor promedio por orden de compra. Indica la escala media de cada transacción.",
    )
    c4.metric(
        "📋 Procesos SECOP II",
        fmt_int(total_processes),
        help="Número total de procesos contractuales en fact_secop_process",
    )
    c5.metric(
        "🏆 Valor Adjudicado SECOP",
        fmt_money(total_awarded),
        help="Suma total del valor adjudicado en procesos SECOP II",
    )

    # ── fila 2: KPIs de concentración y eficiencia ────────────────────────────
    st.markdown('<p class="slabel">Concentración · Eficiencia · Transparencia</p>', unsafe_allow_html=True)
    hhi_l, hhi_c, hhi_pill = hhi_meta(hhi)
    c6, c7, c8, c9, c10 = st.columns(5)
    c6.metric(
        "🏭 KPI-04 · HHI Proveedores",
        f"{hhi:,.0f}",
        help="Herfindahl-Hirschman Index: <1500 competitivo · 1500-2500 moderado · >2500 concentrado",
    )
    c7.metric(
        "📊 KPI-05 · Share Top 10 Prov.",
        fmt_pct(top10_pct),
        help="% del valor total capturado por los 10 mayores proveedores",
    )
    c8.metric(
        "✅ KPI-06 · Tasa Adjudicación",
        fmt_pct(award_rate),
        help="% de procesos SECOP II con adjudicatario registrado",
    )
    c9.metric(
        "🔄 KPI-08 · Contratación Directa",
        fmt_pct(direct_rate),
        help="% de procesos SECOP II bajo modalidad Contratación Directa (sin competencia abierta)",
    )
    c10.metric(
        "🤝 KPI-10 · Integración Entidades",
        fmt_pct(integ_rate),
        help="% de entidades TVEC que también aparecen en SECOP II",
    )

    st.markdown("---")

    # ── línea de tendencia + donut ────────────────────────────────────────────
    col_l, col_r = st.columns((1.25, 0.75))

    with col_l:
        st.markdown('<p class="slabel">Evolución Anual del Gasto TVEC</p>', unsafe_allow_html=True)
        yearly = (
            tvec_raw.groupby("order_year")["order_value"].sum()
            .reset_index().sort_values("order_year")
        )
        fig_trend = go.Figure()
        fig_trend.add_trace(go.Scatter(
            x=yearly["order_year"], y=yearly["order_value"],
            mode="lines+markers",
            line=dict(color=C_TVEC, width=3),
            marker=dict(size=8, color=C_TVEC),
            fill="tozeroy", fillcolor="rgba(0,194,255,.07)",
            name="Gasto total TVEC",
        ))
        if sel_year != "Todos" and int(sel_year) in yearly["order_year"].values:
            sel_val = yearly.loc[yearly["order_year"] == int(sel_year), "order_value"].values[0]
            fig_trend.add_trace(go.Scatter(
                x=[int(sel_year)], y=[sel_val],
                mode="markers",
                marker=dict(size=14, color=C_WARN, symbol="star"),
                name=f"Año {sel_year} (filtro activo)",
            ))
        style(fig_trend, height=310)
        fig_trend.update_xaxes(title_text="Año", dtick=1)
        fig_trend.update_yaxes(title_text="Valor total COP")
        st.plotly_chart(fig_trend, use_container_width=True)

    with col_r:
        st.markdown('<p class="slabel">Distribución Modalidades SECOP II</p>', unsafe_allow_html=True)
        mod_g = secop_raw.groupby("contracting_modality").size().reset_index(name="n")
        mod_g = mod_g.sort_values("n", ascending=False)
        top6  = mod_g.head(6).copy()
        rest  = mod_g.iloc[6:]["n"].sum()
        if rest > 0:
            top6 = pd.concat(
                [top6, pd.DataFrame([{"contracting_modality": "Otras", "n": rest}])],
                ignore_index=True,
            )
        fig_donut = px.pie(
            top6, names="contracting_modality", values="n",
            hole=0.52,
            color_discrete_sequence=px.colors.sequential.Purp_r,
        )
        fig_donut.update_traces(textposition="outside", textfont_size=10)
        style(fig_donut, height=310)
        st.plotly_chart(fig_donut, use_container_width=True)

    # ── Heatmap mensual ───────────────────────────────────────────────────────
    st.markdown('<p class="slabel">KPI-01 · Estacionalidad del Gasto (Heatmap año × mes)</p>', unsafe_allow_html=True)
    heat_src = tvec_raw[tvec_raw["order_year"].notna() & tvec_raw["order_month"].notna()]
    pivot = (
        heat_src.groupby(["order_year", "order_month"])["order_value"].sum()
        .reset_index()
        .pivot(index="order_year", columns="order_month", values="order_value")
        .fillna(0)
    )
    month_names = ["Ene", "Feb", "Mar", "Abr", "May", "Jun",
                   "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]
    pivot.columns = [month_names[int(c) - 1] for c in pivot.columns]
    pivot.index   = [int(y) for y in pivot.index]
    fig_heat = px.imshow(
        pivot, color_continuous_scale="Blues",
        labels=dict(color="COP"), aspect="auto",
        text_auto=False,
    )
    style(fig_heat, height=240)
    fig_heat.update_coloraxes(colorbar_title="COP")
    fig_heat.update_xaxes(title_text="Mes")
    fig_heat.update_yaxes(title_text="Año")
    st.plotly_chart(fig_heat, use_container_width=True)

    # ── Insight ejecutivo ─────────────────────────────────────────────────────
    top_ent = tvec.groupby("entity_name")["order_value"].sum().nlargest(1)
    top_sup = tvec.groupby("supplier_name")["order_value"].sum().nlargest(1)
    st.markdown(f"""
    <div class="insight">
        💡 <b>Lectura ejecutiva:</b>
        El sistema registra <b>{fmt_int(total_orders)}</b> órdenes de compra TVEC
        por un valor total de <b>{fmt_money(total_tvec_value)}</b>
        (ticket promedio <b>{fmt_money(avg_order)}</b>).
        La entidad con mayor gasto es <b>{top_ent.index[0] if not top_ent.empty else '—'}</b>
        ({fmt_money(top_ent.values[0] if not top_ent.empty else 0)}).
        El proveedor líder es <b>{top_sup.index[0] if not top_sup.empty else '—'}</b>
        ({fmt_money(top_sup.values[0] if not top_sup.empty else 0)}).
        En SECOP II, la tasa de adjudicación es <b>{fmt_pct(award_rate)}</b> sobre
        <b>{fmt_int(total_processes)}</b> procesos publicados.
        {'El gasto creció un ' + fmt_pct(yoy) + ' interanual.' if yoy is not None else ''}
    </div>
    """, unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════════════════════════
#  TAB 2 — CONCENTRACIÓN DE MERCADO
# ═══════════════════════════════════════════════════════════════════════════════

with tab2:
    st.markdown('<p class="slabel">KPI-04 · KPI-05 · Riesgo de Concentración de Mercado</p>', unsafe_allow_html=True)

    gauge_col, tree_col = st.columns((0.52, 1.48))

    with gauge_col:
        st.plotly_chart(gauge_hhi(hhi), use_container_width=True)
        _, _, pill_class = hhi_meta(hhi)
        st.markdown(f"""
        <div style="text-align:center; margin-top:-8px">
            <span class="{pill_class}">{hhi_meta(hhi)[0]}</span>
        </div>
        <div class="insight" style="margin-top:14px; font-size:.88rem">
            El <b>Índice HHI</b> mide la concentración del mercado de proveedores públicos.
            Valor actual: <b>{hhi:,.0f} / 10,000</b>.<br>
            Los top 10 proveedores capturan <b>{fmt_pct(top10_pct)}</b> del gasto total.
            Un HHI alto implica menor competencia, mayor riesgo de dependencia y menor
            presión sobre precios.
        </div>
        """, unsafe_allow_html=True)

    with tree_col:
        # Treemap sector → entidad
        tree_df = tvec.groupby(["entity_sector", "entity_name"])["order_value"].sum().reset_index()
        tree_df = tree_df[tree_df["order_value"] > 0].nlargest(50, "order_value")
        tree_df["entity_sector"] = tree_df["entity_sector"].fillna("Sin Sector")
        fig_tree = px.treemap(
            tree_df,
            path=["entity_sector", "entity_name"],
            values="order_value",
            color="order_value",
            color_continuous_scale="Blues",
        )
        fig_tree.update_traces(
            textinfo="label+percent root",
            hovertemplate="<b>%{label}</b><br>Valor: %{value:,.0f} COP<br>% total: %{percentRoot:.1%}<extra></extra>",
        )
        style(fig_tree, "Treemap de Gasto por Sector y Entidad (Top 50)", height=370)
        st.plotly_chart(fig_tree, use_container_width=True)

    st.markdown("---")
    col_a, col_b = st.columns(2)

    with col_a:
        # Gráfico Pareto de proveedores (barras + línea acumulada)
        sup_df = tvec.groupby("supplier_name")["order_value"].sum().nlargest(top_n).reset_index()
        t_val  = tvec["order_value"].fillna(0).sum()
        sup_df["pct"]      = sup_df["order_value"] / t_val * 100
        sup_df["pct_acum"] = sup_df["pct"].cumsum()
        sup_df["short"]    = sup_df["supplier_name"].str[:32]

        fig_pareto = go.Figure()
        fig_pareto.add_trace(go.Bar(
            x=sup_df["short"], y=sup_df["order_value"],
            marker_color=C_TVEC, name="Valor COP",
            hovertemplate="%{x}<br>Valor: %{y:,.0f} COP<extra></extra>",
        ))
        fig_pareto.add_trace(go.Scatter(
            x=sup_df["short"], y=sup_df["pct_acum"],
            mode="lines+markers", yaxis="y2",
            line=dict(color=C_WARN, width=2),
            marker=dict(size=6),
            name="% Acumulado",
            hovertemplate="%{y:.1f}% acumulado<extra></extra>",
        ))
        fig_pareto.update_layout(
            yaxis2=dict(
                overlaying="y", side="right",
                range=[0, 105], ticksuffix="%",
                showgrid=False, title="% Acumulado",
            ),
            legend=dict(orientation="h", y=1.08),
        )
        style(fig_pareto, f"KPI-05 · Pareto Top {top_n} Proveedores", height=360)
        fig_pareto.update_xaxes(tickangle=-32, title_text="")
        fig_pareto.update_yaxes(title_text="Valor total COP")
        st.plotly_chart(fig_pareto, use_container_width=True)

    with col_b:
        # Top entidades — barras con escala de color
        ent_df = tvec.groupby("entity_name")["order_value"].sum().nlargest(top_n).reset_index()
        ent_df["pct"]   = ent_df["order_value"] / t_val * 100
        ent_df["short"] = ent_df["entity_name"].str[:42]
        fig_ent = px.bar(
            ent_df.sort_values("order_value"),
            x="order_value", y="short",
            orientation="h",
            color="pct",
            color_continuous_scale="Blues",
            hover_data={"pct": ":.2f"},
        )
        fig_ent.update_coloraxes(colorbar_title="% del total")
        style(fig_ent, f"Top {top_n} Entidades por Gasto TVEC", height=360)
        fig_ent.update_xaxes(title_text="Valor total COP")
        fig_ent.update_yaxes(title_text="")
        st.plotly_chart(fig_ent, use_container_width=True)

    # Concentración geográfica
    st.markdown('<p class="slabel">Concentración Territorial por Departamento</p>', unsafe_allow_html=True)
    dept_df = (
        tvec.groupby("location_department")["order_value"].sum()
        .reset_index()
        .dropna(subset=["location_department"])
        .nlargest(top_n, "order_value")
    )
    dept_df["pct"] = dept_df["order_value"] / t_val * 100
    fig_dept = px.bar(
        dept_df.sort_values("order_value"),
        x="order_value", y="location_department",
        orientation="h",
        color="pct",
        color_continuous_scale="Teal",
        hover_data={"pct": ":.2f"},
    )
    fig_dept.update_coloraxes(colorbar_title="% total")
    style(fig_dept, f"Top {top_n} Departamentos por Valor TVEC", height=290)
    fig_dept.update_xaxes(title_text="Valor total COP")
    fig_dept.update_yaxes(title_text="")
    st.plotly_chart(fig_dept, use_container_width=True)

    # Insight de concentración
    top_sup_name = sup_df.iloc[0]["supplier_name"] if not sup_df.empty else "—"
    top_sup_pct  = sup_df.iloc[0]["pct"] if not sup_df.empty else 0
    st.markdown(f"""
    <div class="insight">
        💡 <b>Insight de concentración:</b>
        El proveedor con mayor participación individual es <b>{top_sup_name[:60]}</b>
        con el <b>{fmt_pct(top_sup_pct)}</b> del gasto total.
        Los top 10 proveedores concentran el <b>{fmt_pct(top10_pct)}</b> del valor.
        El índice HHI de <b>{hhi:,.0f}</b> clasifica el mercado como
        <b>{hhi_meta(hhi)[0]}</b>.
        {'⚠️ Una concentración alta puede implicar riesgo de cartelización, dependencia institucional y menor presión competitiva sobre precios.' if hhi >= 1500 else '✅ La diversificación de proveedores es saludable en el período analizado.'}
    </div>
    """, unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════════════════════════
#  TAB 3 — ANÁLISIS CONTRACTUAL SECOP II
# ═══════════════════════════════════════════════════════════════════════════════

with tab3:
    st.markdown('<p class="slabel">KPI-06 · KPI-07 · KPI-08 · KPI-09 · Eficiencia y Transparencia SECOP II</p>', unsafe_allow_html=True)

    k1, k2, k3, k4 = st.columns(4)
    k1.metric(
        "✅ KPI-06 · Tasa de Adjudicación",
        fmt_pct(award_rate),
        help="% de procesos SECOP II adjudicados sobre el total publicado",
    )
    k2.metric(
        "⏱️ KPI-07 · Ciclo Adjudicación",
        fmt_days(avg_cycle) if avg_cycle else "—",
        help="Promedio de días entre fecha de publicación y fecha de adjudicación",
    )
    k3.metric(
        "🔄 KPI-08 · Contratación Directa",
        fmt_pct(direct_rate),
        help="% de procesos bajo Contratación Directa (sin proceso abierto de selección)",
    )
    k4.metric(
        "💹 KPI-09 · Eficiencia de Precio",
        f"{price_eff:.2f}×" if price_eff else "—",
        help="Mediana de (valor adjudicado / precio base). 1.0x = ejecutado en presupuesto. >1x = sobrecoste.",
    )

    st.markdown("---")
    col1, col2 = st.columns(2)

    with col1:
        # Funnel: pipeline SECOP
        total_s   = len(secop)
        with_base = int(secop["base_price"].notna().sum())
        awarded_n = int(_bool(secop["adjudicated"].astype(str)).sum())
        with_val  = int((secop["awarded_value"].fillna(0) > 0).sum())

        fig_funnel = go.Figure(go.Funnel(
            y=["📋 Procesos publicados",
               "💲 Con precio base registrado",
               "✅ Adjudicados",
               "🏆 Con valor adjudicado > 0"],
            x=[total_s, with_base, awarded_n, with_val],
            textinfo="value+percent initial",
            marker=dict(color=[C_SECOP, "#9B6DFF", C_OK, C_TVEC]),
            connector=dict(line=dict(color="rgba(255,255,255,.15)", width=2)),
        ))
        style(fig_funnel, "KPI-06 · Pipeline de Procesos SECOP II", height=330)
        st.plotly_chart(fig_funnel, use_container_width=True)

    with col2:
        # Scatter: precio base vs valor adjudicado (hasta 4000 puntos)
        sc_df = secop[
            secop["base_price"].fillna(0).gt(0) &
            secop["awarded_value"].fillna(0).gt(0)
        ].sample(min(4000, len(secop)), random_state=42)

        fig_sc = px.scatter(
            sc_df,
            x="base_price", y="awarded_value",
            color="contracting_modality",
            opacity=0.50,
            log_x=True, log_y=True,
            hover_data=["entity_name", "contracting_modality"],
        )
        mx = max(sc_df["base_price"].max(), sc_df["awarded_value"].max())
        fig_sc.add_shape(
            type="line", x0=1, y0=1, x1=mx, y1=mx,
            line=dict(color=C_WARN, dash="dash", width=2),
            name="y = x (precio justo)",
        )
        style(fig_sc, "KPI-09 · Precio Base vs. Valor Adjudicado (escala log)", height=330)
        fig_sc.update_xaxes(title_text="Precio base COP (log)")
        fig_sc.update_yaxes(title_text="Valor adjudicado COP (log)")
        st.plotly_chart(fig_sc, use_container_width=True)

    st.markdown("---")
    col3, col4 = st.columns(2)

    with col3:
        # Ciclo promedio por modalidad
        cyc_df = (
            secop[secop["cycle_days"].notna() &
                  secop["cycle_days"].between(0, 730)]
            .groupby("contracting_modality")["cycle_days"]
            .agg(avg_days="mean", n="count")
            .reset_index()
            .sort_values("avg_days", ascending=False)
            .head(top_n)
        )
        if not cyc_df.empty:
            fig_cyc = px.bar(
                cyc_df.sort_values("avg_days"),
                x="avg_days", y="contracting_modality",
                orientation="h",
                color="avg_days",
                color_continuous_scale="RdYlGn_r",
                hover_data={"n": True},
            )
            fig_cyc.update_coloraxes(showscale=False)
            style(fig_cyc, "KPI-07 · Ciclo Promedio de Adjudicación por Modalidad", height=320)
            fig_cyc.update_xaxes(title_text="Días promedio")
            fig_cyc.update_yaxes(title_text="")
            st.plotly_chart(fig_cyc, use_container_width=True)
        else:
            st.info("No hay datos suficientes de ciclo de adjudicación para el filtro actual.")

    with col4:
        # Valor adjudicado por tipo de contrato
        ct_df = (
            secop[secop["awarded_value"].fillna(0).gt(0)]
            .groupby("contract_type")
            .agg(total=("awarded_value", "sum"), n=("secop_process_key", "count"))
            .reset_index()
            .sort_values("total", ascending=False)
            .head(top_n)
        )
        ct_df["short"] = ct_df["contract_type"].str[:40]
        fig_ct = px.bar(
            ct_df.sort_values("total"),
            x="total", y="short",
            orientation="h",
            color="n",
            color_continuous_scale="Purples",
            hover_data={"n": True},
        )
        fig_ct.update_coloraxes(colorbar_title="# Procesos")
        style(fig_ct, "Valor Adjudicado por Tipo de Contrato", height=320)
        fig_ct.update_xaxes(title_text="Valor adjudicado COP")
        fig_ct.update_yaxes(title_text="")
        st.plotly_chart(fig_ct, use_container_width=True)

    # Insight contractual
    direct_n = int(secop["contracting_modality"].str.contains("directa", case=False, na=False).sum())
    st.markdown(f"""
    <div class="insight">
        💡 <b>Insight de transparencia y eficiencia:</b>
        De los <b>{fmt_int(total_processes)}</b> procesos SECOP II, <b>{fmt_int(direct_n)}</b>
        ({fmt_pct(direct_rate)}) se realizaron por Contratación Directa, modalidad que prescinde
        de convocatoria abierta. La tasa de adjudicación es <b>{fmt_pct(award_rate)}</b>.
        El ciclo promedio de adjudicación es <b>{fmt_days(avg_cycle) if avg_cycle else 'no disponible'}</b>.
        La mediana de eficiencia de precio es <b>{f'{price_eff:.2f}×' if price_eff else 'N/A'}</b>
        {'— los procesos se ejecutan en promedio <b>por encima</b> del presupuesto base estimado.' if price_eff and price_eff > 1.05 else '— los procesos se ejecutan dentro del presupuesto base estimado.' if price_eff else '.'}
        En el gráfico de dispersión, los puntos sobre la línea diagonal (y = x) indican
        sobrecoste respecto al valor base.
    </div>
    """, unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════════════════════════
#  TAB 4 — CALIDAD E INTEGRACIÓN
# ═══════════════════════════════════════════════════════════════════════════════

with tab4:
    st.markdown('<p class="slabel">KPI-10 · Salud del Pipeline ETL y Cobertura de Integración</p>', unsafe_allow_html=True)

    q1, q2, q3, q4, q5 = st.columns(5)
    q1.metric("📋 Filas TVEC cargadas",     fmt_int(len(tvec_raw)))
    q2.metric("📋 Filas SECOP II cargadas",  fmt_int(len(secop_raw)))
    q3.metric("🤝 Entidades integradas",     fmt_int(matched_ents))
    q4.metric("🏭 Proveedores integrados",   fmt_int(matched_sups))
    q5.metric("🔍 GX Pipeline Stop",
              str(gx_sum.get("pipeline_should_stop", "N/A") if gx_sum else "N/A"),
              help="False = todas las reglas críticas aprobadas → load ejecutado")

    st.markdown("---")
    qa, qb = st.columns(2)

    with qa:
        # Cobertura integración — entidades y proveedores
        tvec_only_e  = int(ent_integ.get("tvec_unique_entity_keys", 0) or 0) - matched_ents
        secop_only_e = int(ent_integ.get("secop_unique_entity_keys", 0) or 0) - matched_ents
        tvec_only_s  = int(sup_integ.get("tvec_unique_supplier_keys", 0) or 0) - matched_sups
        secop_only_s = int(sup_integ.get("secop_unique_supplier_keys", 0) or 0) - matched_sups

        integ_df = pd.DataFrame({
            "Dimensión": ["Entidades", "Entidades", "Entidades",
                          "Proveedores", "Proveedores", "Proveedores"],
            "Categoría": ["Solo TVEC", "Solo SECOP II", "Ambas fuentes"] * 2,
            "Cantidad":  [tvec_only_e, secop_only_e, matched_ents,
                          tvec_only_s, secop_only_s, matched_sups],
        })
        fig_integ = px.bar(
            integ_df, x="Dimensión", y="Cantidad", color="Categoría",
            barmode="stack",
            color_discrete_map={
                "Solo TVEC":    C_TVEC,
                "Solo SECOP II": C_SECOP,
                "Ambas fuentes": C_OK,
            },
        )
        style(fig_integ, "KPI-10 · Cobertura de Integración TVEC ↔ SECOP II", height=310)
        fig_integ.update_xaxes(title_text="")
        fig_integ.update_yaxes(title_text="Dimensiones únicas")
        st.plotly_chart(fig_integ, use_container_width=True)

    with qb:
        # Great Expectations resumen
        gx_rows = []
        if gx_sum:
            for t in gx_sum.get("resultados", []):
                gx_rows.append({
                    "Tabla":             t["table"],
                    "Filas":             f"{t['rows']:,}",
                    "Críticas":          "✅ OK" if t["critical_success"] else "❌ FALLÓ",
                    "No críticas":       "✅ OK" if t["non_critical_success"] else "⚠️ Obs.",
                })
        st.markdown("#### 🔍 Resumen Great Expectations")
        if gx_rows:
            st.dataframe(pd.DataFrame(gx_rows), use_container_width=True, hide_index=True)
        else:
            st.info("No hay resultados GX disponibles en reports/validation/")

    # Hallazgos no críticos
    st.markdown("---")
    nc_rows = []
    if gx_sum:
        for t in gx_sum.get("resultados", []):
            for r in t.get("non_critical_results", []):
                if not r.get("success"):
                    nc_rows.append({
                        "Tabla":    t["table"],
                        "Columna":  r["column"],
                        "Registros afectados": r["unexpected_count"],
                        "% afectado": f"{r['unexpected_percent']:.1f}%",
                        "Justificación": r["justification"],
                    })
    if nc_rows:
        st.markdown("#### ⚠️ Hallazgos No Críticos (registrados · no bloquean el pipeline)")
        st.dataframe(pd.DataFrame(nc_rows), use_container_width=True, hide_index=True)
    else:
        st.success("✅ No hay hallazgos no críticos registrados en la última ejecución del pipeline.")

    # Pipeline health summary
    st.markdown(f"""
    <div class="insight">
        🔧 <b>Salud del pipeline ETL (última ejecución):</b>
        El Data Warehouse contiene <b>{fmt_int(len(tvec_raw))}</b> órdenes TVEC y
        <b>{fmt_int(len(secop_raw))}</b> procesos SECOP II, cargados tras pasar las validaciones
        de <b>Great Expectations</b>.
        La cobertura de integración de entidades es del <b>{fmt_pct(integ_rate)}</b>
        (<b>{fmt_int(matched_ents)}</b> entidades en ambas fuentes).
        La cobertura de proveedores es del <b>{fmt_pct(float(sup_integ.get('supplier_match_rate_over_tvec', 0) or 0))}</b>
        (<b>{fmt_int(matched_sups)}</b> proveedores en ambas fuentes).
        La bandera <code>pipeline_should_stop = {str(gx_sum.get('pipeline_should_stop') if gx_sum else 'N/A')}</code>
        confirma que las reglas críticas de calidad fueron superadas y el load fue autorizado.
    </div>
    """, unsafe_allow_html=True)
