import streamlit as st
import plotly.graph_objects as go
import plotly.express as px
import pandas as pd
import clickhouse_connect
import time

# ============================================================
# KONFIGURASI HALAMAN
# ============================================================
st.set_page_config(
    page_title='Big Data Traffic Dashboard',
    layout='wide'
)

st.title('Dashboard Prediksi Kecelakaan Lalu Lintas — ClickHouse')

# ============================================================
# KONEKSI CLICKHOUSE
# ============================================================
@st.cache_resource
def get_client():
    return clickhouse_connect.get_client(
        host='localhost',
        port=8123,
        username='default',
        password='12345',
        database='traffic_db'
    )

client = get_client()

# ============================================================
# SIDEBAR FILTER
# ============================================================
st.sidebar.header('Filter')

hours_back = st.sidebar.slider('Jam ke belakang', 1, 168, 24)

day_options = {
    'Semua Hari': None,
    'Senin': 2, 'Selasa': 3, 'Rabu': 4,
    'Kamis': 5, 'Jumat': 6, 'Sabtu': 7, 'Minggu': 1
}
day_sel = st.sidebar.selectbox('Hari dalam Seminggu', list(day_options.keys()))

hour_range = st.sidebar.slider('Rentang Jam (0-23)', 0, 23, (0, 23))

# ============================================================
# LOAD DATA
# ============================================================
@st.cache_data(ttl=30)
def load_data(hours, day_filter, h_start, h_end):
    day_clause = f"AND DayOfWeek = {day_filter}" if day_filter else ""
    return client.query_df(f"""
        SELECT
            Time_Window,
            Total_Accidents,
            Prediction,
            Hour,
            DayOfWeek,
            Avg_Temperature,
            Avg_Visibility,
            Avg_Humidity,
            Rain_Event_Count,
            Snow_Event_Count,
            Junction_Count,
            Traffic_Signal_Count
        FROM traffic_db.traffic_predictions
        WHERE Time_Window >= now() - INTERVAL {hours} HOUR
          AND Hour >= {h_start}
          AND Hour <= {h_end}
          {day_clause}
        ORDER BY Time_Window ASC
    """)

@st.cache_data(ttl=30)
def load_all_data():
    return client.query_df("""
        SELECT
            Time_Window,
            Total_Accidents,
            Prediction,
            Hour,
            DayOfWeek,
            Avg_Temperature,
            Avg_Visibility,
            Avg_Humidity,
            Rain_Event_Count,
            Snow_Event_Count,
            Junction_Count,
            Traffic_Signal_Count
        FROM traffic_db.traffic_predictions
        ORDER BY Time_Window ASC
    """)

try:
    df = load_data(
        hours_back,
        day_options[day_sel],
        hour_range[0],
        hour_range[1]
    )
    df_all = load_all_data()

    if df_all.empty:
        st.warning("⚠️ Tidak ada data. Pastikan pipeline Kafka → Spark sudah berjalan.")
        st.stop()

    # Fallback ke semua data jika filter terlalu ketat
    if df.empty:
        st.warning("⚠️ Tidak ada data untuk filter ini. Menampilkan semua data yang tersedia.")
        df = df_all.copy()

except Exception as e:
    st.error(f"❌ Gagal koneksi ke ClickHouse: {e}")
    st.info("Pastikan container ClickHouse sudah berjalan dengan `docker-compose up -d`")
    st.stop()

# ============================================================
# METRIC CARDS
# ============================================================
c1, c2, c3, c4, c5 = st.columns(5)

mae = abs(df['Total_Accidents'] - df['Prediction']).mean()

c1.metric('Total Records', f"{len(df):,}")
c2.metric('Total Kecelakaan', f"{int(df['Total_Accidents'].sum()):,}")
c3.metric('Avg Kecelakaan/Jam', f"{df['Total_Accidents'].mean():.1f}")
c4.metric('Max Kecelakaan', f"{int(df['Total_Accidents'].max()):,}")
c5.metric('MAE Model', f"{mae:.2f}")

# ============================================================
# PANEL 1 — AKTUAL VS PREDIKSI (TIME SERIES)
# ============================================================
st.subheader('Trend Aktual vs Prediksi Kecelakaan')

fig1 = go.Figure()
fig1.add_trace(go.Scatter(
    x=df['Time_Window'],
    y=df['Total_Accidents'],
    name='Aktual',
    mode='lines',
    line=dict(color='blue', width=2)
))
fig1.add_trace(go.Scatter(
    x=df['Time_Window'],
    y=df['Prediction'],
    name='Prediksi (Random Forest)',
    mode='lines',
    line=dict(color='orange', width=2, dash='dash')
))
fig1.update_layout(
    xaxis_title='Waktu',
    yaxis_title='Jumlah Kecelakaan',
    hovermode='x unified',
    legend=dict(orientation='h', yanchor='bottom', y=1.02, xanchor='right', x=1)
)
st.plotly_chart(fig1, use_container_width=True)

# ============================================================
# PANEL 2 & 3 — BAR CHART (2 KOLOM)
# ============================================================
col_left, col_right = st.columns(2)

with col_left:
    st.subheader('Rata-rata Kecelakaan per Jam')

    hourly_avg = df_all.groupby('Hour')['Total_Accidents'].mean().reset_index()
    hourly_avg.columns = ['Jam', 'Rata-rata Kecelakaan']

    fig2 = px.bar(
        hourly_avg,
        x='Jam',
        y='Rata-rata Kecelakaan',
        color='Rata-rata Kecelakaan',
        color_continuous_scale='Blues',
        labels={'Jam': 'Jam (0-23)', 'Rata-rata Kecelakaan': 'Rata-rata'}
    )
    fig2.update_layout(
        coloraxis_showscale=False,
        xaxis=dict(dtick=1)
    )
    st.plotly_chart(fig2, use_container_width=True)

with col_right:
    st.subheader('Rata-rata Kecelakaan per Hari')

    day_map = {
        1: 'Minggu', 2: 'Senin', 3: 'Selasa', 4: 'Rabu',
        5: 'Kamis', 6: 'Jumat', 7: 'Sabtu'
    }
    daily_avg = df_all.groupby('DayOfWeek')['Total_Accidents'].mean().reset_index()
    daily_avg['Hari'] = daily_avg['DayOfWeek'].map(day_map)

    fig3 = px.bar(
        daily_avg,
        x='Hari',
        y='Total_Accidents',
        color='Total_Accidents',
        color_continuous_scale='Oranges',
        labels={'Total_Accidents': 'Rata-rata Kecelakaan'},
        category_orders={'Hari': ['Minggu', 'Senin', 'Selasa', 'Rabu', 'Kamis', 'Jumat', 'Sabtu']}
    )
    fig3.update_layout(coloraxis_showscale=False)
    st.plotly_chart(fig3, use_container_width=True)

# ============================================================
# PANEL 4 — PENGARUH CUACA (LINE CHART DUAL AXIS)
# ============================================================
st.subheader('Pengaruh Cuaca terhadap Kecelakaan')

cuaca_option = st.selectbox(
    'Pilih variabel cuaca:',
    options=['Avg_Temperature', 'Avg_Humidity', 'Avg_Visibility'],
    format_func=lambda x: {
        'Avg_Temperature': '🌡️ Suhu (°F)',
        'Avg_Humidity':    '💧 Kelembaban (%)',
        'Avg_Visibility':  '👁️ Visibilitas (mi)'
    }[x]
)

fig4 = go.Figure()
fig4.add_trace(go.Scatter(
    x=df['Time_Window'],
    y=df['Total_Accidents'],
    name='Kecelakaan',
    mode='lines',
    line=dict(color='blue', width=2),
    yaxis='y1'
))
fig4.add_trace(go.Scatter(
    x=df['Time_Window'],
    y=df[cuaca_option],
    name=cuaca_option.replace('Avg_', ''),
    mode='lines',
    line=dict(color='red', width=2),
    yaxis='y2'
))
fig4.update_layout(
    xaxis=dict(title='Waktu'),
    yaxis=dict(
        title=dict(text='Kecelakaan', font=dict(color='blue'))
    ),
    yaxis2=dict(
        title=dict(
            text=cuaca_option.replace('Avg_', ''),
            font=dict(color='red')
        ),
        overlaying='y',
        side='right'
    ),
    hovermode='x unified',
    legend=dict(orientation='h', yanchor='bottom', y=1.02, xanchor='right', x=1)
)
st.plotly_chart(fig4, use_container_width=True)

# ============================================================
# PANEL 5 — TABEL DATA MENTAH
# ============================================================
st.subheader('Data Mentah dari ClickHouse')

n_rows = st.selectbox('Tampilkan baris:', [50, 100, 200, 500], index=0)

display_df = df[[
    'Time_Window', 'Total_Accidents', 'Prediction',
    'Hour', 'DayOfWeek', 'Avg_Temperature',
    'Avg_Humidity', 'Avg_Visibility',
    'Rain_Event_Count', 'Snow_Event_Count'
]].tail(n_rows).copy()

display_df.columns = [
    'Waktu', 'Aktual', 'Prediksi', 'Jam', 'Hari',
    'Suhu (F)', 'Kelembaban (%)', 'Visibilitas (mi)',
    'Hujan', 'Salju'
]
display_df['Prediksi'] = display_df['Prediksi'].round(1)

st.dataframe(
    display_df.sort_values('Waktu', ascending=False),
    use_container_width=True,
    hide_index=True
)

# ============================================================
# AUTO REFRESH
# ============================================================
time.sleep(10)
st.rerun()