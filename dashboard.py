"""
Módulo dashboard.py
-------------------
Dashboard interactivo de Business Intelligence para la visualización del 
catálogo de libros (books.toscrape.com), construido con Streamlit y Plotly.
"""

import streamlit as st
import pandas as pd
import plotly.express as px

# 1. Configuración de página a nivel aplicación
st.set_page_config(
    page_title="Dashboard - Pricing Intelligence",
    page_icon="📚",
    layout="wide"
)

# 2. Carga eficiente de datos en caché para producción
@st.cache_data
def load_data() -> pd.DataFrame:
    """
    Carga el dataset desde el formato binario y columnar Parquet.
    Se utiliza @st.cache_data para evitar recargas excesivas en memoria 
    en cada interacción del usuario con la UI.
    """
    try:
        return pd.read_parquet("dataset_libros.parquet")
    except Exception as e:
        st.error(f"Error al cargar el archivo de datos: {e}")
        st.info("Asegúrate de haber ejecutado extractor_pro.py y que dataset_libros.parquet exista.")
        st.stop()

def main():
    st.title("📚 Dashboard de Inteligencia de Precios")
    st.markdown("Análisis exploratorio del catálogo extraído de books.toscrape.com")

    # Cargar los datos
    df = load_data()

    # 3. Componentes de la barra lateral (Sidebar)
    st.sidebar.header("🔍 Filtros de Análisis")
    
    # Obtener categorías únicas y añadir una opción para mostrar todo
    categorias = ["Todas"] + sorted(df["Category"].unique().tolist())
    categoria_seleccionada = st.sidebar.selectbox("Seleccione la Categoría", options=categorias)

    # Filtrar el DataFrame en base a la selección
    if categoria_seleccionada != "Todas":
        df_filtered = df[df["Category"] == categoria_seleccionada]
    else:
        df_filtered = df.copy()

    # Verificar si el dataset filtrado tiene datos
    if df_filtered.empty:
        st.warning("No hay datos disponibles para los filtros seleccionados.")
        return

    # 4. Indicadores Clave de Rendimiento (KPIs)
    st.markdown("### 📊 Métricas Principales")
    kpi1, kpi2, kpi3 = st.columns(3)

    total_libros = len(df_filtered)
    precio_medio = df_filtered["Price"].mean()
    stock_total = df_filtered["Stock"].sum()

    kpi1.metric(label="Total de Libros", value=f"{total_libros:,}")
    kpi2.metric(label="Precio Medio", value=f"£{precio_medio:.2f}")
    kpi3.metric(label="Stock Total en Tienda", value=f"{stock_total:,}")

    st.divider()

    # 5. Visualizaciones Interactivas
    col1, col2 = st.columns(2)

    with col1:
        st.markdown("#### Distribución de Precios")
        # Histograma usando Plotly Express
        fig_hist = px.histogram(
            df_filtered, 
            x="Price", 
            nbins=30,
            title="Frecuencia de Libros por Rango de Precio",
            labels={"Price": "Precio (£)", "count": "Cantidad de Libros"},
            color_discrete_sequence=["#3366CC"],
            template="plotly_white"
        )
        fig_hist.update_layout(bargap=0.1)
        st.plotly_chart(fig_hist, use_container_width=True)

    with col2:
        st.markdown("#### Relación Precio vs Rating")
        # Gráfico de dispersión (Scatter Plot)
        # Usamos color para distinguir el rating y mostramos el título en el tooltip (hover_data)
        fig_scatter = px.scatter(
            df_filtered, 
            x="Rating", 
            y="Price",
            color="Rating",
            title="Dispersión del Precio según Calificación",
            labels={"Rating": "Estrellas (1-5)", "Price": "Precio (£)"},
            hover_data=["Title"],  
            color_continuous_scale=px.colors.sequential.Viridis,
            template="plotly_white"
        )
        
        # Ajustar el eje X para mostrar solo números enteros del 1 al 5
        fig_scatter.update_xaxes(tickvals=[1, 2, 3, 4, 5])
        st.plotly_chart(fig_scatter, use_container_width=True)

if __name__ == "__main__":
    main()
