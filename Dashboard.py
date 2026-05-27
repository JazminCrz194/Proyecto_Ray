import streamlit as st
import json
import pandas as pd
import plotly.express as px

st.set_page_config(
    page_title="Inteligencia Vial INEGI | IPN",
    layout="wide",
    initial_sidebar_state="collapsed"
)

COLOR_FONDO = "#F4F6F9"
COLOR_PRIMARIO = "#1A365D"
COLOR_SECUNDARIO = "#2B6CB0"
COLOR_TEXTO = "#2D3748"

st.markdown(f"""
<style>
.stApp {{
    background-color: {COLOR_FONDO};
    color: {COLOR_TEXTO};
}}

[data-testid="stMetricValue"] {{
    font-size: 34px !important;
    color: {COLOR_PRIMARIO} !important;
    font-weight: 700 !important;
}}

[data-testid="stMetricLabel"] {{
    color: #4A5568 !important;
    font-size: 14px !important;
    text-transform: uppercase !important;
    letter-spacing: 0.5px !important;
}}

.tarjeta-blanca {{
    background-color: #FFFFFF;
    padding: 22px;
    border-radius: 8px;
    box-shadow: 0 4px 6px rgba(26, 54, 93, 0.04);
    margin-bottom: 20px;
    border-top: 4px solid {COLOR_PRIMARIO};
}}

h1, h2, h3 {{
    color: {COLOR_PRIMARIO} !important;
    font-family: 'Segoe UI', Arial, sans-serif !important;
    font-weight: 600 !important;
}}
</style>
""", unsafe_allow_html=True)

CATALOGO_ESTADOS = {
    1: "Aguascalientes", 2: "Baja California", 3: "Baja California Sur",
    4: "Campeche", 5: "Coahuila", 6: "Colima", 7: "Chiapas",
    8: "Chihuahua", 9: "CDMX", 10: "Durango", 11: "Guanajuato",
    12: "Guerrero", 13: "Hidalgo", 14: "Jalisco", 15: "México",
    16: "Michoacán", 17: "Morelos", 18: "Nayarit", 19: "Nuevo León",
    20: "Oaxaca", 21: "Puebla", 22: "Querétaro", 23: "Quintana Roo",
    24: "San Luis Potosí", 25: "Sinaloa", 26: "Sonora",
    27: "Tabasco", 28: "Tamaulipas", 29: "Tlaxcala",
    30: "Veracruz", 31: "Yucatán", 32: "Zacatecas"
}

@st.cache_data
def cargar_datos_resumen():
    with open("resumen_atus.json", "r", encoding="utf-8") as f:
        return json.load(f)

try:
    datos = cargar_datos_resumen()
except FileNotFoundError:
    st.error("No se encontró el archivo 'resumen_atus.json'.")
    st.stop()

st.title("Plataforma Analítica de Siniestralidad Vial")
st.markdown("Análisis histórico de accidentes usando procesamiento distribuido con Ray.")
st.markdown("---")

m = datos["metricas_generales"]

col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric(label="Registros Totales", value=f"{m['total_accidentes']:,}")

with col2:
    st.metric(label="Tiempo Ray", value=f"{m['tiempo_ray']:.2f} s")

with col3:
    st.metric(label="Tiempo Secuencial", value=f"{m['tiempo_secuencial']:.2f} s")

with col4:
    st.metric(label="Speedup", value=f"{m['speedup']:.2f}x")

st.markdown("---")

st.subheader("Concentración Regional de Accidentes")

lista_geo = []

for clave, valor in datos["municipios_combinados"].items():

    try:
        e_id, m_id = clave.split("-")

        lista_geo.append({
            "Estado": CATALOGO_ESTADOS.get(int(e_id), "Desconocido"),
            "Municipio": f"ID Mun: {m_id}",
            "Accidentes": valor["accidentes"],
            "Heridos": valor["heridos"],
            "Fallecidos": valor["fallecidos"]
        })

    except:
        continue

df_geo = pd.DataFrame(lista_geo)\
    .sort_values("Accidentes", ascending=False)\
    .reset_index(drop=True)

col_tabla, col_grafico = st.columns([1.1, 1.3])

with col_tabla:

    st.markdown("### Municipios con más accidentes")

    st.dataframe(
        df_geo.head(20),
        use_container_width=True,
        hide_index=True
    )

with col_grafico:

    df_edo_resumen = df_geo.groupby("Estado")["Accidentes"]\
        .sum()\
        .reset_index()\
        .sort_values("Accidentes", ascending=True)

    fig_edo = px.bar(
        df_edo_resumen.tail(12),
        x="Accidentes",
        y="Estado",
        orientation='h',
        title="Estados con más accidentes",
        color_discrete_sequence=[COLOR_SECUNDARIO]
    )

    fig_edo.update_layout(
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        title_font=dict(color=COLOR_TEXTO),

        xaxis=dict(
            title_font=dict(color=COLOR_TEXTO),
            tickfont=dict(color=COLOR_TEXTO)
        ),

        yaxis=dict(
            title_font=dict(color=COLOR_TEXTO),
            tickfont=dict(color=COLOR_TEXTO)
        )
    )

    st.plotly_chart(fig_edo, use_container_width=True)

st.markdown("---")

col_izq, col_der = st.columns(2)

with col_izq:

    st.subheader("Comportamiento Horario")

    df_h = pd.DataFrame(
        list(datos["horas"].items()),
        columns=["Hora", "Accidentes"]
    ).sort_values("Hora")

    fig_h = px.area(
        df_h,
        x="Hora",
        y="Accidentes",
        title="Accidentes por hora",
        color_discrete_sequence=[COLOR_PRIMARIO]
    )

    fig_h.update_layout(
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        title_font=dict(color=COLOR_TEXTO),

        xaxis=dict(
            title_font=dict(color=COLOR_TEXTO),
            tickfont=dict(color=COLOR_TEXTO)
        ),

        yaxis=dict(
            title_font=dict(color=COLOR_TEXTO),
            tickfont=dict(color=COLOR_TEXTO)
        )
    )

    st.plotly_chart(fig_h, use_container_width=True)

with col_der:

    st.subheader("Factores Principales")

    df_c = pd.DataFrame(
        list(datos["causas"].items()),
        columns=["Causa", "Cantidad"]
    ).sort_values("Cantidad", ascending=False)

    fig_c = px.pie(
        df_c,
        values='Cantidad',
        names='Causa',
        hole=0.4,
        title="Causas principales",
        color_discrete_sequence=px.colors.sequential.Blues_r
    )

    fig_c.update_layout(
        paper_bgcolor="rgba(0,0,0,0)",
        title_font=dict(color=COLOR_TEXTO),
        legend=dict(font=dict(color=COLOR_TEXTO))
    )

    fig_c.update_traces(
        textfont=dict(color=COLOR_TEXTO, size=14)
    )

    st.plotly_chart(fig_c, use_container_width=True)

st.markdown("---")

st.subheader("Accidentes por Tipo de Zona")

z = datos["zonas"]

df_zonas = pd.DataFrame([
    {
        "Tipo de Zona": "Urbana",
        "Accidentes": z["urbana"]["accidentes"],
        "Fallecidos": z["urbana"]["fallecidos"],
        "Heridos": z["urbana"]["heridos"]
    },
    {
        "Tipo de Zona": "Suburbana",
        "Accidentes": z["suburbana"]["accidentes"],
        "Fallecidos": z["suburbana"]["fallecidos"],
        "Heridos": z["suburbana"]["heridos"]
    }
])

st.dataframe(
    df_zonas,
    use_container_width=True,
    hide_index=True
)

st.markdown(f"""
<div class="tarjeta-blanca">
<h4>Conclusión</h4>

<p style="color: {COLOR_TEXTO};">
En zonas urbanas ocurren más accidentes,
mientras que las zonas suburbanas presentan
mayor nivel de letalidad.
</p>
</div>
""", unsafe_allow_html=True)

st.markdown("---")

st.caption("Proyecto de Cómputo Paralelo y Distribuido - IPN")