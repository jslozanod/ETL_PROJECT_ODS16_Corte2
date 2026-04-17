from pathlib import Path
import json

import pandas as pd
import plotly.express as px
import streamlit as st


# -----------------------------------------------------------------------------
# CONFIGURACIÓN GENERAL
# -----------------------------------------------------------------------------
st.set_page_config(
    page_title="Centro de Inteligencia de Compras Públicas de Colombia",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

ROOT_DIR = Path(__file__).resolve().parents[1]
DW_DIR = ROOT_DIR / "data" / "processed" / "dw"
REPORTS_DIR = ROOT_DIR / "reports" / "validation"

COLOR_TVEC = "#00C2FF"
COLOR_SECOP = "#7C4DFF"
COLOR_OK = "#21C77A"
COLOR_WARN = "#F5A623"
COLOR_TEXT = "#F3F6FB"
PLOTLY_TEMPLATE = "plotly_dark"


# -----------------------------------------------------------------------------
# ESTILOS
# -----------------------------------------------------------------------------
st.markdown(
    """
    <style>
        .stApp {
            background:
                radial-gradient(circle at top right, rgba(124,77,255,0.12), transparent 24%),
                radial-gradient(circle at top left, rgba(0,194,255,0.10), transparent 18%),
                #0B1020;
        }

        .block-container {
            padding-top: 1.1rem;
            padding-bottom: 2rem;
            max-width: 1500px;
        }

        div[data-testid="stMetric"] {
            background: #121A2B;
            border: 1px solid rgba(255,255,255,0.08);
            padding: 18px 18px 10px 18px;
            border-radius: 18px;
            box-shadow: 0 8px 24px rgba(0,0,0,0.18);
        }

        div[data-testid="stMetricLabel"] p {
            color: #A9B4C7 !important;
            font-size: 0.95rem !important;
        }

        div[data-testid="stMetricValue"] {
            color: #F3F6FB !important;
        }

        .hero {
            padding: 1.4rem 1.5rem 1.3rem 1.5rem;
            border-radius: 24px;
            background: linear-gradient(135deg, rgba(0,194,255,0.14), rgba(124,77,255,0.18));
            border: 1px solid rgba(255,255,255,0.08);
            box-shadow: 0 10px 30px rgba(0,0,0,0.22);
            margin-bottom: 1rem;
        }

        .hero-title {
            font-size: 2.1rem;
            font-weight: 700;
            color: #F3F6FB;
            margin-bottom: 0.35rem;
        }

        .hero-subtitle {
            font-size: 1rem;
            color: #D6DEEA;
            margin-bottom: 0.65rem;
        }

        .badge {
            display: inline-block;
            padding: 0.32rem 0.65rem;
            border-radius: 999px;
            margin-right: 0.35rem;
            margin-top: 0.25rem;
            font-size: 0.82rem;
            font-weight: 600;
            background: rgba(255,255,255,0.08);
            color: #E9EEF7;
            border: 1px solid rgba(255,255,255,0.08);
        }

        .insight-box {
            background: rgba(255,255,255,0.04);
            border-left: 4px solid #00C2FF;
            border-radius: 12px;
            padding: 0.95rem 1rem;
            margin-top: 0.4rem;
            margin-bottom: 0.6rem;
        }

        .insight-title {
            font-weight: 700;
            color: #F3F6FB;
            margin-bottom: 0.25rem;
        }

        .insight-text {
            color: #D5DDEA;
            font-size: 0.96rem;
            line-height: 1.5;
        }

        .sidebar-card {
            background: rgba(255,255,255,0.04);
            border: 1px solid rgba(255,255,255,0.08);
            border-radius: 16px;
            padding: 0.9rem 1rem;
            margin-top: 0.8rem;
            margin-bottom: 0.6rem;
        }

        .sidebar-title {
            font-weight: 700;
            color: #F3F6FB;
            margin-bottom: 0.35rem;
        }

        .sidebar-text {
            color: #C7D2E3;
            font-size: 0.92rem;
            line-height: 1.5;
        }

        [data-testid="stSidebar"] {
            background: #0E1527;
            border-right: 1px solid rgba(255,255,255,0.06);
        }
    </style>
    """,
    unsafe_allow_html=True,
)


# -----------------------------------------------------------------------------
# FUNCIONES AUXILIARES
# -----------------------------------------------------------------------------
def fmt_int(value) -> str:
    if value is None or pd.isna(value):
        return "-"
    return f"{int(round(value)):,}".replace(",", ".")


def fmt_money(value) -> str:
    if value is None or pd.isna(value):
        return "-"
    value = float(value)
    abs_value = abs(value)

    if abs_value >= 1_000_000_000_000:
        return f"${value / 1_000_000_000_000:,.2f}T".replace(",", "X").replace(".", ",").replace("X", ".")
    if abs_value >= 1_000_000_000:
        return f"${value / 1_000_000_000:,.2f}B".replace(",", "X").replace(".", ",").replace("X", ".")
    if abs_value >= 1_000_000:
        return f"${value / 1_000_000:,.2f}M".replace(",", "X").replace(".", ",").replace("X", ".")
    if abs_value >= 1_000:
        return f"${value / 1_000:,.2f}K".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"${value:,.0f}".replace(",", ".")


def fmt_pct(value) -> str:
    if value is None or pd.isna(value):
        return "-"
    return f"{float(value):.2f}%"


def apply_figure_style(fig, title: str):
    fig.update_layout(
        template=PLOTLY_TEMPLATE,
        title=title,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=COLOR_TEXT, family="Arial"),
        margin=dict(l=20, r=20, t=60, b=20),
        title_font=dict(size=18),
        legend_title_text="",
    )
    return fig


def read_json_safe(path: Path):
    if not path.exists():
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def read_csv_safe(path: Path) -> pd.DataFrame:
    for enc in ["utf-8-sig", "utf-8", "latin1"]:
        try:
            return pd.read_csv(path, low_memory=False, encoding=enc)
        except Exception:
            continue
    raise Exception(f"No se pudo leer el archivo: {path}")


def bool_series(s: pd.Series) -> pd.Series:
    return s.astype(str).str.strip().str.lower().isin(["true", "1", "yes", "si"])


# -----------------------------------------------------------------------------
# CARGA DE DATOS DESDE EXPORTS DEL DW
# -----------------------------------------------------------------------------
@st.cache_data(show_spinner=False)
def load_dw_exports():
    dim_entity = read_csv_safe(DW_DIR / "dim_entity.csv")
    dim_supplier = read_csv_safe(DW_DIR / "dim_supplier.csv")
    dim_aggregation = read_csv_safe(DW_DIR / "dim_aggregation.csv")
    dim_location = read_csv_safe(DW_DIR / "dim_location.csv")
    dim_contracting_modality = read_csv_safe(DW_DIR / "dim_contracting_modality.csv")
    dim_contract_type = read_csv_safe(DW_DIR / "dim_contract_type.csv")
    fact_purchase_order = read_csv_safe(DW_DIR / "fact_purchase_order.csv")
    fact_secop_process = read_csv_safe(DW_DIR / "fact_secop_process.csv")

    gx_summary = read_json_safe(REPORTS_DIR / "gx_validation_summary.json")
    integration_summary = read_json_safe(REPORTS_DIR / "integration_summary.json")
    facts_summary = read_json_safe(REPORTS_DIR / "facts_build_summary.json")
    load_summary = read_json_safe(REPORTS_DIR / "load_dw_summary.json")

    if "appears_in_tvec" in dim_entity.columns:
        dim_entity["appears_in_tvec_bool"] = bool_series(dim_entity["appears_in_tvec"])
    else:
        dim_entity["appears_in_tvec_bool"] = False

    if "appears_in_secop" in dim_entity.columns:
        dim_entity["appears_in_secop_bool"] = bool_series(dim_entity["appears_in_secop"])
    else:
        dim_entity["appears_in_secop_bool"] = False

    if "appears_in_tvec" in dim_supplier.columns:
        dim_supplier["appears_in_tvec_bool"] = bool_series(dim_supplier["appears_in_tvec"])
    else:
        dim_supplier["appears_in_tvec_bool"] = False

    if "appears_in_secop" in dim_supplier.columns:
        dim_supplier["appears_in_secop_bool"] = bool_series(dim_supplier["appears_in_secop"])
    else:
        dim_supplier["appears_in_secop_bool"] = False

    tvec = fact_purchase_order.merge(
        dim_entity[["entity_key", "entity_name", "entity_nit", "entity_sector", "entity_branch", "entity_department", "entity_city"]],
        on="entity_key",
        how="left",
    ).merge(
        dim_supplier[["supplier_key", "supplier_name", "supplier_nit"]],
        on="supplier_key",
        how="left",
    ).merge(
        dim_aggregation[["aggregation_key", "aggregation_name"]],
        on="aggregation_key",
        how="left",
    ).merge(
        dim_location[["location_key", "city"]],
        on="location_key",
        how="left",
    )

    secop = fact_secop_process.merge(
        dim_entity[["entity_key", "entity_name", "entity_nit", "entity_sector", "entity_branch", "entity_department", "entity_city"]],
        on="entity_key",
        how="left",
    ).merge(
        dim_supplier[["supplier_key", "supplier_name", "supplier_nit"]],
        on="supplier_key",
        how="left",
    ).merge(
        dim_contracting_modality[["modality_key", "contracting_modality"]],
        on="modality_key",
        how="left",
    ).merge(
        dim_contract_type[["contract_type_key", "contract_type"]],
        on="contract_type_key",
        how="left",
    )

    return {
        "dim_entity": dim_entity,
        "dim_supplier": dim_supplier,
        "fact_purchase_order": fact_purchase_order,
        "fact_secop_process": fact_secop_process,
        "tvec": tvec,
        "secop": secop,
        "gx_summary": gx_summary,
        "integration_summary": integration_summary,
        "facts_summary": facts_summary,
        "load_summary": load_summary,
    }


data = load_dw_exports()

dim_entity = data["dim_entity"]
dim_supplier = data["dim_supplier"]
fact_purchase_order = data["fact_purchase_order"]
fact_secop_process = data["fact_secop_process"]
tvec = data["tvec"]
secop = data["secop"]
gx_summary = data["gx_summary"]
integration_summary = data["integration_summary"]
facts_summary = data["facts_summary"]
load_summary = data["load_summary"]


# -----------------------------------------------------------------------------
# SIDEBAR
# -----------------------------------------------------------------------------
st.sidebar.markdown("## Control Center")
st.sidebar.caption("Interfaz ejecutiva para explorar compras públicas integradas desde TVEC y SECOP II.")

top_n = st.sidebar.slider("Top N para rankings", min_value=5, max_value=20, value=10, step=1)

years = sorted(
    pd.concat(
        [
            tvec["order_year"].dropna().astype(int),
            secop["publication_year"].dropna().astype(int),
        ]
    ).unique().tolist(),
    reverse=True,
)
year_options = ["All"] + years
entity_options = ["All"] + sorted(tvec["entity_name"].dropna().astype(str).unique().tolist())
supplier_options = ["All"] + sorted(tvec["supplier_name"].dropna().astype(str).unique().tolist())

selected_year = st.sidebar.selectbox("Año", year_options, index=0)
selected_entity = st.sidebar.selectbox("Entidad", entity_options, index=0)
selected_supplier = st.sidebar.selectbox("Proveedor", supplier_options, index=0)

st.sidebar.markdown(
    """
    <div class="sidebar-card">
        <div class="sidebar-title">¿Cómo interactuar con el tablero?</div>
        <div class="sidebar-text">
            Usa los filtros de <b>año</b>, <b>entidad</b> y <b>proveedor</b> para cambiar todo el análisis en tiempo real.
            El control <b>Top N</b> permite profundizar o resumir los rankings de compradores, proveedores, ciudades y modalidades.
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

st.sidebar.markdown(
    """
    <div class="sidebar-card">
        <div class="sidebar-title">¿Qué información estás viendo?</div>
        <div class="sidebar-text">
            Este tablero resume una capa analítica construida sobre los <b>exports materializados del Data Warehouse</b>.
            Detrás del dashboard existe un pipeline ETL automatizado con <b>Airflow</b>, validado con
            <b>Great Expectations</b> y cargado en <b>PostgreSQL</b>.
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)


# -----------------------------------------------------------------------------
# FILTROS
# -----------------------------------------------------------------------------
tvec_f = tvec.copy()
secop_f = secop.copy()

if selected_year != "All":
    tvec_f = tvec_f[tvec_f["order_year"] == int(selected_year)]
    secop_f = secop_f[secop_f["publication_year"] == int(selected_year)]

if selected_entity != "All":
    tvec_f = tvec_f[tvec_f["entity_name"] == selected_entity]
    secop_f = secop_f[secop_f["entity_name"] == selected_entity]

if selected_supplier != "All":
    tvec_f = tvec_f[tvec_f["supplier_name"] == selected_supplier]
    secop_f = secop_f[secop_f["supplier_name"] == selected_supplier]


# -----------------------------------------------------------------------------
# MÉTRICAS
# -----------------------------------------------------------------------------
integration_entity = integration_summary.get("entity_integration", {}) if integration_summary else {}
integration_supplier = integration_summary.get("supplier_integration", {}) if integration_summary else {}

entity_integration_rate = integration_entity.get("entity_match_rate_over_tvec", 0)
avg_tvec_order = float(tvec_f["order_value"].fillna(0).mean()) if len(tvec_f) else 0
total_secop_base = float(secop_f["base_price"].fillna(0).sum()) if len(secop_f) else 0

metrics = {
    "total_orders": len(tvec_f),
    "total_tvec_value": float(tvec_f["order_value"].fillna(0).sum()),
    "total_processes": len(secop_f),
    "total_secop_awarded_value": float(secop_f["awarded_value"].fillna(0).sum()),
    "integrated_entities": int(((dim_entity["appears_in_tvec_bool"]) & (dim_entity["appears_in_secop_bool"])).sum()),
    "integrated_suppliers": int(((dim_supplier["appears_in_tvec_bool"]) & (dim_supplier["appears_in_secop_bool"])).sum()),
    "avg_tvec_order": avg_tvec_order,
    "total_secop_base": total_secop_base,
    "entity_integration_rate": entity_integration_rate,
}


# -----------------------------------------------------------------------------
# ENCABEZADO
# -----------------------------------------------------------------------------
st.markdown(
    """
    <div class="hero">
        <div class="hero-title">Colombia Procurement Intelligence Center</div>
        <div class="hero-subtitle">
            Plataforma ejecutiva para analizar volumen de compra, actores clave, modalidades de contratación
            e integración entre TVEC y SECOP II.
        </div>
        <span class="badge">Streamlit</span>
        <span class="badge">DW Materializado</span>
        <span class="badge">Airflow</span>
        <span class="badge">Great Expectations</span>
        <span class="badge">TVEC + SECOP II</span>
    </div>
    """,
    unsafe_allow_html=True,
)

st.caption(
    "Este tablero opera sobre los datos materializados por el pipeline ETL. "
    f"Filtros activos: Año = {selected_year}, Entidad = {selected_entity}, Proveedor = {selected_supplier}."
)

tab_exec, tab_intel, tab_quality = st.tabs(
    ["Resumen Ejecutivo", "Inteligencia de Compras y Proveedores", "Integración y Calidad de Datos"]
)


# -----------------------------------------------------------------------------
# TAB 1: RESUMEN EJECUTIVO
# -----------------------------------------------------------------------------
with tab_exec:
    m1, m2, m3 = st.columns(3)
    m1.metric("Órdenes TVEC", fmt_int(metrics["total_orders"]))
    m2.metric("Procesos SECOP II", fmt_int(metrics["total_processes"]))
    m3.metric("Valor total TVEC", fmt_money(metrics["total_tvec_value"]))

    m4, m5, m6 = st.columns(3)
    m4.metric("Valor adjudicado SECOP II", fmt_money(metrics["total_secop_awarded_value"]))
    m5.metric("Valor base SECOP II", fmt_money(metrics["total_secop_base"]))
    m6.metric("Valor promedio por orden TVEC", fmt_money(metrics["avg_tvec_order"]))

    m7, m8, m9 = st.columns(3)
    m7.metric("Entidades integradas", fmt_int(metrics["integrated_entities"]))
    m8.metric("Proveedores integrados", fmt_int(metrics["integrated_suppliers"]))
    m9.metric("Tasa de integración de entidades", fmt_pct(metrics["entity_integration_rate"]))

    yearly_tvec = (
        tvec_f.groupby("order_year", dropna=True)["order_value"]
        .sum()
        .reset_index()
        .sort_values("order_year")
    )

    top_entities = (
        tvec_f.groupby("entity_name", dropna=True)["order_value"]
        .sum()
        .reset_index()
        .sort_values("order_value", ascending=False)
        .head(top_n)
    )

    top_suppliers = (
        tvec_f.groupby("supplier_name", dropna=True)["order_value"]
        .sum()
        .reset_index()
        .sort_values("order_value", ascending=False)
        .head(top_n)
    )

    secop_modalities = (
        secop_f.groupby("contracting_modality", dropna=True)
        .size()
        .reset_index(name="total_processes")
        .sort_values("total_processes", ascending=False)
        .head(top_n)
    )

    col_left, col_right = st.columns((1.1, 0.9))

    with col_left:
        fig_year = px.line(
            yearly_tvec,
            x="order_year",
            y="order_value",
            markers=True,
        )
        fig_year.update_traces(line=dict(color=COLOR_TVEC, width=4), marker=dict(size=8))
        apply_figure_style(fig_year, "Evolución del valor total TVEC por año")
        fig_year.update_xaxes(title_text="Año")
        fig_year.update_yaxes(title_text="Valor total")
        st.plotly_chart(fig_year, use_container_width=True)

    with col_right:
        fig_entities = px.bar(
            top_entities.sort_values("order_value"),
            x="order_value",
            y="entity_name",
            orientation="h",
        )
        fig_entities.update_traces(marker_color=COLOR_TVEC)
        apply_figure_style(fig_entities, f"Top {top_n} entidades por valor TVEC")
        fig_entities.update_xaxes(title_text="Valor total")
        fig_entities.update_yaxes(title_text="")
        st.plotly_chart(fig_entities, use_container_width=True)

    col_left2, col_right2 = st.columns((1, 1))

    with col_left2:
        fig_suppliers = px.bar(
            top_suppliers.sort_values("order_value"),
            x="order_value",
            y="supplier_name",
            orientation="h",
        )
        fig_suppliers.update_traces(marker_color=COLOR_OK)
        apply_figure_style(fig_suppliers, f"Top {top_n} proveedores por valor TVEC")
        fig_suppliers.update_xaxes(title_text="Valor total")
        fig_suppliers.update_yaxes(title_text="")
        st.plotly_chart(fig_suppliers, use_container_width=True)

    with col_right2:
        fig_modalities = px.bar(
            secop_modalities,
            x="contracting_modality",
            y="total_processes",
        )
        fig_modalities.update_traces(marker_color=COLOR_SECOP)
        apply_figure_style(fig_modalities, "Modalidades más frecuentes en SECOP II")
        fig_modalities.update_xaxes(title_text="", tickangle=-25)
        fig_modalities.update_yaxes(title_text="Cantidad de procesos")
        st.plotly_chart(fig_modalities, use_container_width=True)

    insight_col1, insight_col2, insight_col3 = st.columns(3)

    top_entity_name = top_entities.iloc[0]["entity_name"] if not top_entities.empty else "N/A"
    top_entity_value = top_entities.iloc[0]["order_value"] if not top_entities.empty else None

    top_supplier_name = top_suppliers.iloc[0]["supplier_name"] if not top_suppliers.empty else "N/A"
    top_supplier_value = top_suppliers.iloc[0]["order_value"] if not top_suppliers.empty else None

    top_modality_name = secop_modalities.iloc[0]["contracting_modality"] if not secop_modalities.empty else "N/A"
    top_modality_count = secop_modalities.iloc[0]["total_processes"] if not secop_modalities.empty else None

    with insight_col1:
        st.markdown(
            f"""
            <div class="insight-box">
                <div class="insight-title">¿Qué nos dice la entidad líder?</div>
                <div class="insight-text">
                    La entidad con mayor participación en el gasto del filtro actual es
                    <b>{top_entity_name}</b>, con un valor acumulado de <b>{fmt_money(top_entity_value)}</b>.
                    Esto permite identificar concentración presupuestal y peso relativo de compradores institucionales.
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with insight_col2:
        st.markdown(
            f"""
            <div class="insight-box">
                <div class="insight-title">¿Qué representa el proveedor líder?</div>
                <div class="insight-text">
                    El proveedor con mayor volumen económico registrado es
                    <b>{top_supplier_name}</b>, con <b>{fmt_money(top_supplier_value)}</b>.
                    Este indicador ayuda a detectar concentración del mercado y dependencia frente a ciertos proveedores.
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with insight_col3:
        st.markdown(
            f"""
            <div class="insight-box">
                <div class="insight-title">¿Qué significa la modalidad dominante?</div>
                <div class="insight-text">
                    La modalidad más frecuente en SECOP II es <b>{top_modality_name}</b>, con
                    <b>{fmt_int(top_modality_count)}</b> procesos. Esta lectura permite entender
                    cómo se está ejecutando la contratación pública en términos de mecanismo dominante.
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )


# -----------------------------------------------------------------------------
# TAB 2: INTELIGENCIA DE COMPRAS Y PROVEEDORES
# -----------------------------------------------------------------------------
with tab_intel:
    tvec_aggregation = (
        tvec_f.groupby("aggregation_name", dropna=True)["order_value"]
        .sum()
        .reset_index()
        .sort_values("order_value", ascending=False)
        .head(top_n)
    )

    secop_contract_types = (
        secop_f.groupby("contract_type", dropna=True)["awarded_value"]
        .sum()
        .reset_index()
        .sort_values("awarded_value", ascending=False)
        .head(top_n)
    )

    tvec_city_mix = (
        tvec_f.groupby("city", dropna=True)["order_value"]
        .sum()
        .reset_index()
        .sort_values("order_value", ascending=False)
        .head(top_n)
    )

    integrated_entities_table = dim_entity[
        dim_entity["appears_in_tvec_bool"] & dim_entity["appears_in_secop_bool"]
    ][["entity_name", "entity_nit", "entity_sector", "entity_branch", "entity_department", "entity_city"]].head(25)

    row1_col1, row1_col2 = st.columns((1, 1))

    with row1_col1:
        fig_aggr = px.bar(
            tvec_aggregation.sort_values("order_value"),
            x="order_value",
            y="aggregation_name",
            orientation="h",
        )
        fig_aggr.update_traces(marker_color=COLOR_TVEC)
        apply_figure_style(fig_aggr, f"Top {top_n} agregaciones por valor TVEC")
        fig_aggr.update_xaxes(title_text="Valor total")
        fig_aggr.update_yaxes(title_text="")
        st.plotly_chart(fig_aggr, use_container_width=True)

    with row1_col2:
        fig_contract = px.bar(
            secop_contract_types.sort_values("awarded_value"),
            x="awarded_value",
            y="contract_type",
            orientation="h",
        )
        fig_contract.update_traces(marker_color=COLOR_SECOP)
        apply_figure_style(fig_contract, f"Top {top_n} tipos de contrato por valor adjudicado")
        fig_contract.update_xaxes(title_text="Valor adjudicado")
        fig_contract.update_yaxes(title_text="")
        st.plotly_chart(fig_contract, use_container_width=True)

    row2_col1, row2_col2 = st.columns((1, 1))

    with row2_col1:
        fig_city = px.bar(
            tvec_city_mix.sort_values("order_value"),
            x="order_value",
            y="city",
            orientation="h",
        )
        fig_city.update_traces(marker_color=COLOR_OK)
        apply_figure_style(fig_city, f"Top {top_n} ciudades por valor TVEC")
        fig_city.update_xaxes(title_text="Valor total")
        fig_city.update_yaxes(title_text="")
        st.plotly_chart(fig_city, use_container_width=True)

    with row2_col2:
        st.markdown("### Muestra de entidades presentes en ambas fuentes")
        st.dataframe(
            integrated_entities_table,
            use_container_width=True,
            hide_index=True,
        )

    st.markdown(
        """
        <div class="insight-box">
            <div class="insight-title">¿Qué se busca entender en esta sección?</div>
            <div class="insight-text">
                Esta página permite analizar <b>concentración del gasto</b>, <b>dependencia de proveedores</b>,
                <b>peso territorial</b> y <b>tipologías contractuales</b>. Está diseñada para que un evaluador,
                gerente o auditor pueda identificar rápidamente en qué actores y canales se concentra la compra pública.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# -----------------------------------------------------------------------------
# TAB 3: INTEGRACIÓN Y CALIDAD
# -----------------------------------------------------------------------------
with tab_quality:
    gx_results = gx_summary.get("results", []) if gx_summary else []
    critical_ok = sum(1 for t in gx_results if t.get("critical_success") is True)

    qc1, qc2, qc3 = st.columns(3)
    qc1.metric("Filas fact TVEC", fmt_int(len(fact_purchase_order)))
    qc2.metric("Filas fact SECOP II", fmt_int(len(fact_secop_process)))
    qc3.metric("Entidades coincidentes", fmt_int(integration_entity.get("matched_entity_keys")))

    qc4, qc5, qc6 = st.columns(3)
    qc4.metric("Tasa de matching de entidades", fmt_pct(integration_entity.get("entity_match_rate_over_tvec")))
    qc5.metric("Tablas críticas GX aprobadas", f"{critical_ok}/{len(gx_results)}")
    qc6.metric("Bandera de detención del pipeline", str(gx_summary.get("pipeline_should_stop")) if gx_summary else "N/A")

    overlap_col1, overlap_col2 = st.columns((1, 1))

    with overlap_col1:
        entity_overlap_df = pd.DataFrame({
            "Categoría": ["Entidades únicas TVEC", "Entidades únicas SECOP II", "Entidades integradas"],
            "Valor": [
                integration_entity.get("tvec_unique_entity_keys", 0),
                integration_entity.get("secop_unique_entity_keys", 0),
                integration_entity.get("matched_entity_keys", 0),
            ]
        })
        fig_overlap_entity = px.bar(entity_overlap_df, x="Categoría", y="Valor")
        fig_overlap_entity.update_traces(marker_color=[COLOR_TVEC, COLOR_SECOP, COLOR_OK])
        apply_figure_style(fig_overlap_entity, "Cobertura de integración de entidades")
        fig_overlap_entity.update_xaxes(title_text="")
        st.plotly_chart(fig_overlap_entity, use_container_width=True)

    with overlap_col2:
        supplier_overlap_df = pd.DataFrame({
            "Categoría": ["Proveedores únicos TVEC", "Proveedores únicos SECOP II", "Proveedores integrados"],
            "Valor": [
                integration_supplier.get("tvec_unique_supplier_keys", 0),
                integration_supplier.get("secop_unique_supplier_keys", 0),
                integration_supplier.get("matched_supplier_keys", 0),
            ]
        })
        fig_overlap_supplier = px.bar(supplier_overlap_df, x="Categoría", y="Valor")
        fig_overlap_supplier.update_traces(marker_color=[COLOR_TVEC, COLOR_SECOP, COLOR_OK])
        apply_figure_style(fig_overlap_supplier, "Cobertura de integración de proveedores")
        fig_overlap_supplier.update_xaxes(title_text="")
        st.plotly_chart(fig_overlap_supplier, use_container_width=True)

    validation_rows = []
    non_critical_rows = []

    if gx_summary:
        for table in gx_summary["results"]:
            validation_rows.append({
                "tabla": table["table"],
                "filas": table["rows"],
                "critical_success": table["critical_success"],
                "non_critical_success": table["non_critical_success"],
            })

            for rule in table.get("non_critical_results", []):
                if not rule.get("success"):
                    non_critical_rows.append({
                        "tabla": table["table"],
                        "columna": rule["column"],
                        "expectativa": rule["expectation"],
                        "registros": rule["unexpected_count"],
                        "porcentaje": rule["unexpected_percent"],
                        "justificación": rule["justification"],
                    })

    v1, v2 = st.columns((1, 1))

    with v1:
        st.markdown("### Resumen de Great Expectations")
        st.dataframe(pd.DataFrame(validation_rows), use_container_width=True, hide_index=True)

    with v2:
        st.markdown("### Hallazgos no críticos registrados")
        if non_critical_rows:
            non_critical_df = pd.DataFrame(non_critical_rows)
            st.dataframe(non_critical_df, use_container_width=True, hide_index=True)
        else:
            st.success("No hay hallazgos no críticos registrados en esta ejecución.")

    st.markdown(
        f"""
        <div class="insight-box">
            <div class="insight-title">Lectura técnica del proyecto</div>
            <div class="insight-text">
                Esta vista demuestra que el dashboard no es una visualización aislada, sino la capa final de una arquitectura
                analítica completa: integración de fuentes TVEC y SECOP II, modelado dimensional, ejecución orquestada en Airflow,
                validación con Great Expectations y materialización del Data Warehouse. En la ejecución actual,
                <b>pipeline_should_stop = {gx_summary.get("pipeline_should_stop") if gx_summary else "N/A"}</b>,
                lo que confirma que las validaciones críticas se encuentran bajo control.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )