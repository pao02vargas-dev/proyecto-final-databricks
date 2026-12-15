"""
Databricks App: retail-gold-app
==============================
Visualización EN VIVO de la tabla gold del proyecto final
(Retail Medallion): retail_final.gold.ventas_por_estado_segmento

¿Cómo funciona? (guion para la defensa)
  1. La app corre como un servicio de Databricks Apps (Streamlit).
  2. Cada consulta usa el SDK de Databricks (WorkspaceClient): la app se
     autentica con su propia identidad (service principal de la app) y lee
     UNICAMENTE lo que se le concedió: SELECT sobre el esquema gold.
  3. La consulta viaja al SQL Warehouse como SQL normal (la misma tabla que
     el pipeline 03_gold.py construyó; si el pipeline se re-corre, la app
     muestra los datos nuevos sin re-desplegar nada).
"""

import time

import pandas as pd
import streamlit as st
from databricks.sdk import WorkspaceClient
import plotly.graph_objects as go

# ------------------------------------------------------------------
# Configuración
# ------------------------------------------------------------------
WAREHOUSE_ID = "8f14e2b421b4da95"  # Serverless Starter Warehouse (este workspace)
TABLA_GOLD = "retail_final.gold.ventas_por_estado_segmento"
AZUL = "#2750D8"
LINEA = "#E6EAF0"

# ------------------------------------------------------------------
# Consulta a la tabla gold (con caché: no golpear el warehouse en cada click)
# ------------------------------------------------------------------
@st.cache_data(ttl=300, show_spinner="Consultando la tabla gold...")
def cargar_gold() -> pd.DataFrame:
    """Ejecuta un SELECT sobre la tabla gold con la API de ejecución de SQL.

    La respuesta llega como texto (data_array); se convierte a tipos numéricos
    para que las métricas y gráficos funcionen correctamente.
    """
    w = WorkspaceClient()  # se autentica con la identidad de la app
    resp = w.statement_execution.execute_statement(
        statement=f"""
            SELECT estado, nivel_lealtad, total_ventas, num_ventas,
                   ticket_promedio, clientes_unicos
            FROM {TABLA_GOLD}
        """,
        warehouse_id=WAREHOUSE_ID,
        wait_timeout="50s",  # máximo permitido por el API (entre 5 y 50 segundos)
    )

    # El API devuelve el estado como ENUM (p.ej. StatementState.SUCCEEDED);
    # normalizarlo a texto para poder compararlo con strings.
    estado = getattr(resp.status.state, "value", str(resp.status.state))

    # Si el statement sigue en marcha (p.ej. warehouse en auto-start), sondear
    # con get_statement hasta un estado terminal (máximo ~3 minutos).
    sondeos = 0
    while estado in ("PENDING", "RUNNING") and sondeos < 90:
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
        estado = getattr(resp.status.state, "value", str(resp.status.state))
        sondeos += 1

    if estado != "SUCCEEDED":
        # resp.status.error puede ser None (p.ej. estados PENDING/RUNNING)
        detalle = resp.status.error.message if (resp.status.error and resp.status.error.message) else "sin detalle del API"
        if estado in ("PENDING", "RUNNING"):
            raise RuntimeError(
                f"La consulta sigue en estado {estado}: el SQL Warehouse puede estar "
                f"arrancando (auto-start). Recarga la app en un minuto. ({detalle})"
            )
        raise RuntimeError(f"La consulta falló: {estado} - {detalle}")

    columnas = [c.name for c in resp.manifest.schema.columns]
    filas = [list(f) for f in resp.result.data_array]
    df = pd.DataFrame(filas, columns=columnas)

    # Conversión de tipos (la API devuelve todo como texto)
    for col in ("nivel_lealtad", "num_ventas", "clientes_unicos"):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    for col in ("total_ventas", "ticket_promedio"):
        df[col] = pd.to_numeric(df[col], errors="coerce")

    return df.sort_values("total_ventas", ascending=False).reset_index(drop=True)


# ------------------------------------------------------------------
# Interfaz
# ------------------------------------------------------------------
st.set_page_config(page_title="Retail Gold — Executive Sales", page_icon="🛒", layout="wide")

st.markdown("""
<style>
  * { font-family: 'Inter', 'Segoe UI', -apple-system, BlinkMacSystemFont, Arial, sans-serif; }
  html, body { background: #F7F9FC; color: #172234; }
  .app-header { display:flex; align-items:center; justify-content:space-between;
    gap:20px; background:white; border:1px solid #E6EAF0; border-radius:14px;
    padding:20px 24px; box-shadow:0 6px 24px rgba(23,34,52,.05); margin-bottom:18px; }
  .brand { display:flex; align-items:center; gap:14px; }
  .brand-icon { width:46px; height:46px; border-radius:12px; display:grid; place-items:center;
    background:linear-gradient(135deg,#2750D8,#5E88F7); color:white; font-size:22px; }
  .brand-eyebrow { font-size:11px; font-weight:700; letter-spacing:.16em; color:#64748B;
    text-transform:uppercase; margin-bottom:4px; }
  .brand-title { font-size:23px; font-weight:750; line-height:1.2; color:#172234; }
  .live-pill { display:inline-flex; align-items:center; gap:8px; padding:8px 13px;
    border-radius:999px; background:#EAF7F0; color:#18755B; font-size:12px; font-weight:700; }
  .dot-live { width:8px; height:8px; border-radius:50%; background:#2BAF7B; box-shadow:0 0 0 4px #D9F3E8; }
  .section-title { display:flex; align-items:baseline; justify-content:space-between; gap:12px; margin:20px 0 8px; }
  .section-title h2 { font-size:17px; font-weight:700; margin:0; color:#172234; }
  .section-title span { color:#64748B; font-size:12px; }
  .kpi-card { background:white; border:1px solid #E6EAF0; border-radius:12px; padding:18px;
    box-shadow:0 3px 14px rgba(23,34,52,.035); height:100%; }
  .kpi-label { color:#64748B; font-size:12px; font-weight:700; letter-spacing:.08em; text-transform:uppercase; }
  .kpi-value { color:#172234; font-size:25px; font-weight:750; margin-top:6px; line-height:1.15; }
  .kpi-note { color:#64748B; font-size:12px; margin-top:6px; }
  section[data-testid="stSidebar"] { background:white !important; border-right:1px solid #E6EAF0; }
  section[data-testid="stSidebar"] * { color:#263347; }
  section[data-testid="stSidebar"] .stButton > button { background:#F2F5FA; color:#172234;
    border:1px solid #E0E5EC; border-radius:8px; font-weight:650; }
  .stDownloadButton > button { background:#172234 !important; color:white !important;
    border:0 !important; border-radius:9px !important; font-weight:650 !important; padding:8px 16px !important; }
  .plotly { background:white; }
  .footer { color:#64748B; font-size:12px; line-height:1.6; background:white;
    border:1px solid #E6EAF0; border-radius:12px; padding:14px 18px; margin-top:18px; }
  @media (max-width: 800px) { .app-header { flex-direction:column; align-items:flex-start; } }
</style>
""", unsafe_allow_html=True)

try:
    df = cargar_gold()
except Exception as error:
    st.error("No se pudo consultar la tabla gold.")
    st.caption("Verifica el SQL Warehouse y los permisos SELECT + USE CATALOG/SCHEMA de la app.")
    st.exception(error)
    st.stop()

actualizado = pd.Timestamp.now().strftime("%d %b %Y · %H:%M:%S")
st.markdown(f"""
<div class='app-header'>
  <div class='brand'>
    <div class='brand-icon'>R</div>
    <div><div class='brand-eyebrow'>Retail Medallion · Databricks</div>
       <div class='brand-title'>Panel de ventas en vivo</div></div>
  </div>
  <div class='live-pill'><span class='dot-live'></span> Actualizado · {actualizado}</div>
</div>
""", unsafe_allow_html=True)

# ------------------------------------------------------------------
# Filtros
# ------------------------------------------------------------------
estados = sorted(df["estado"].dropna().unique().tolist())
niveles = sorted(df["nivel_lealtad"].dropna().unique().tolist())
nivel_texto = {n: f"Nivel {int(n)}" for n in niveles}

with st.sidebar:
    st.markdown("<h3 style='margin-bottom:4px'>Filtros</h3>", unsafe_allow_html=True)
    st.caption("KPIs, gráficos y tabla responden a la selección.")
    sel_estados = st.multiselect("Estados", estados, default=estados, help="Puedes elegir uno o varios estados.")
    sel_niveles = st.multiselect("Niveles de lealtad", niveles, default=niveles,
                                format_func=lambda n: nivel_texto.get(n, str(n)), help="Nivel 3 equivale a máxima lealtad.")
    min_ventas = st.number_input("Ventas totales mínimas", min_value=0.0, value=0.0,
                                step=100.0, help="Oculta grupos con ventas totales menores.")
    busqueda = st.text_input("Buscar estado", "", placeholder="Ej. Oregon", help="Búsqueda parcial, sin distinguir mayúsculas.")
    st.selectbox("Ordenar la tabla", ["Ventas totales", "Número de ventas", "Ticket promedio", "Clientes únicos"],
                 key="ordenar", help="El orden no altera los KPIs.")
    st.radio("Dirección", ["Descendente", "Ascendente"], horizontal=True, key="direccion")
    col_a, col_b = st.columns(2)
    if col_a.button("Restablecer", use_container_width=True):
        st.session_state.clear()
        st.rerun()
    if col_b.button("Actualizar", use_container_width=True):
        cargar_gold.clear()
        st.rerun()

df_f = df.copy()
if sel_estados:
    df_f = df_f[df_f["estado"].isin(sel_estados)]
if sel_niveles:
    df_f = df_f[df_f["nivel_lealtad"].isin(sel_niveles)]
if min_ventas > 0:
    df_f = df_f[df_f["total_ventas"] >= min_ventas]
if busqueda.strip():
    df_f = df_f[df_f["estado"].fillna("").str.contains(busqueda.strip(), case=False, regex=False)]

if df_f.empty:
    st.warning("La selección actual no devuelve filas. Ajusta los filtros o restablece el panel.")
    st.stop()

# KPIs filtrados
total_ventas = df_f["total_ventas"].sum()
num_ventas = int(df_f["num_ventas"].sum())
ticket_prom = total_ventas / num_ventas if num_ventas else 0
participacion = total_ventas / df["total_ventas"].sum() if df["total_ventas"].sum() else 0

k1, k2, k3, k4 = st.columns(4)
for col, etiqueta, valor, nota in [
    (k1, "Ventas totales", f"${total_ventas:,.0f}", f"{participacion:.1%} del total general"),
    (k2, "Número de ventas", f"{num_ventas:,}", f"{len(df_f)} grupos activos"),
    (k3, "Ticket promedio", f"${ticket_prom:,.2f}", "Ventas / total de la selección"),
    (k4, "Clientes en la selección", f"{int(df_f['clientes_unicos'].sum()):,}", "Suma por grupo estado × lealtad"),
]:
    col.markdown(f"""
    <div class='kpi-card'>
      <div class='kpi-label'>{etiqueta}</div>
      <div class='kpi-value'>{valor}</div>
      <div class='kpi-note'>{nota}</div>
    </div>
""", unsafe_allow_html=True)

# ------------------------------------------------------------------
# Gráficos
# ------------------------------------------------------------------
por_estado = df_f.groupby("estado", as_index=False)["total_ventas"].sum().sort_values("total_ventas")
fig_estado = go.Figure(go.Bar(
    x=por_estado["total_ventas"], y=por_estado["estado"], orientation="h",
    marker=dict(color=[AZUL if i == len(por_estado) - 1 else "#6B87E8" for i in range(len(por_estado))]),
    hovertemplate="%{y}<br>Ventas: %{x:,.0f}<extra></extra>",
))
fig_estado.update_layout(
    title="Distribución por estado", template="plotly_white", height=420,
    margin=dict(l=10, r=32, t=48, b=30), showlegend=False,
    xaxis=dict(showgrid=True, gridcolor=LINEA, tickformat="$,.0f", zeroline=False, title=""),
    yaxis=dict(showgrid=False, title=""), font=dict(size=12, color="#4B586C"),
)

por_nivel = df_f.groupby("nivel_lealtad", as_index=False)["total_ventas"].sum().sort_values("nivel_lealtad")
fig_nivel = go.Figure(go.Bar(
    x=[nivel_texto.get(n, str(n)) for n in por_nivel["nivel_lealtad"]], y=por_nivel["total_ventas"],
    marker_color=AZUL, hovertemplate="%{x}<br>Ventas: %{y:,.0f}<extra></extra>",
))
fig_nivel.update_layout(
    title="Contribución por nivel de lealtad", template="plotly_white", height=420,
    margin=dict(l=10, r=20, t=48, b=40), showlegend=False,
    yaxis=dict(showgrid=True, gridcolor=LINEA, tickformat="$,.0f", zeroline=False, title=""),
    xaxis=dict(title=""), font=dict(size=12, color="#4B586C"),
)

g1, g2 = st.columns(2)
with g1:
    st.plotly_chart(fig_estado, use_container_width=True)
with g2:
    st.plotly_chart(fig_nivel, use_container_width=True)

# ------------------------------------------------------------------
# Tabla
# ------------------------------------------------------------------
clave_orden = {
    "Ventas totales": "total_ventas", "Número de ventas": "num_ventas",
    "Ticket promedio": "ticket_promedio", "Clientes únicos": "clientes_unicos",
}[st.session_state.get("ordenar", "Ventas totales")]
asc = st.session_state.get("direccion", "Descendente") == "Ascendente"
vista = df_f.sort_values([clave_orden, "estado", "nivel_lealtad"], ascending=[asc, True, True]).copy()
vista["nivel_lealtad"] = vista["nivel_lealtad"].map(lambda n: f"Nivel {int(n)}" if pd.notna(n) else "—")
vista.columns = ["Estado", "Nivel de lealtad", "Ventas totales", "Número de ventas", "Ticket promedio", "Clientes únicos"]

csv = vista.to_csv(index=False).encode("utf-8")
st.markdown("""
<div class='section-title'>
  <h2>Detalle del período</h2><span>Ordenable · Filtrable · Exportable</span>
</div>
""", unsafe_allow_html=True)
tabla, descarga = st.columns([0.88, 0.12])
tabla.dataframe(vista, use_container_width=True, hide_index=True, height=400)
with descarga:
    st.markdown("<br>", unsafe_allow_html=True)
    st.download_button("Exportar CSV", data=csv, file_name="retail_gold_ventas.csv", mime="text/csv", use_container_width=True)

st.markdown("""
<div class='footer'>
  <b>Fuente:</b> retail_final.gold.ventas_por_estado_segmento ·
  Pipeline: Bronze incremental → Silver limpia → Gold con constraints.
  La identidad de la app solo puede leer el esquema gold.
</div>
""", unsafe_allow_html=True)
