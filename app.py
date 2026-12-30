"""Dashboard gempa: membaca fact_earthquake dari Supabase."""
import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

st.set_page_config(page_title="Data Gempa USGS (UTC)", layout="wide")


@st.cache_data(ttl=600, show_spinner="Memuat data...")
def load_data():
    conn = psycopg2.connect(**st.secrets["postgres"], sslmode="require", connect_timeout=30)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM fact_earthquake ORDER BY event_time DESC")
            columns = [c[0] for c in cur.description]
            df = pd.DataFrame(cur.fetchall(), columns=columns)
    finally:
        conn.close()
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    return df


st.title("Data gempa USGS")
st.caption("Semua waktu dalam UTC.")
if st.sidebar.button("Muat ulang data"):
    load_data.clear()
try:
    data = load_data()
except Exception as exc:
    st.error(f"Gagal membaca database ({type(exc).__name__}). Periksa Secrets dan schema.sql.")
    st.stop()
if data.empty:
    st.info("Belum ada data. Jalankan notebook ETL, lalu klik Muat ulang data.")
    st.stop()

side = st.sidebar
first, last = data.event_time.min().date(), data.event_time.max().date()
dates = side.date_input("Tanggal", (first, last), min_value=first, max_value=last)
hours = side.slider("Jam (UTC)", 0, 23, (0, 23))
regions = side.multiselect("Wilayah", sorted(data.region.unique()), placeholder="Semua")


def range_slider(label, column):
    low, high = float(data[column].min()), float(data[column].max())
    if low == high:
        return low, high
    return side.slider(label, low, high, (low, high))


mag_range = range_slider("Magnitudo", "magnitude")
mag_cats = side.multiselect("Kategori magnitudo", sorted(data.magnitude_category.unique()), placeholder="Semua")
depth_range = range_slider("Kedalaman (km)", "depth_km")
depth_cats = side.multiselect("Kategori kedalaman", sorted(data.depth_category.unique()), placeholder="Semua")
tsunami = side.selectbox("Tsunami", ["Semua", "Ya", "Tidak"])
alerts = side.multiselect("Alert", sorted(data.alert.fillna("tanpa alert").unique()), placeholder="Semua")
types = side.multiselect("Tipe event", sorted(data.event_type.fillna("tidak diketahui").unique()), placeholder="Semua")

mask = (data.event_time.dt.hour.between(*hours)
        & data.magnitude.between(*mag_range) & data.depth_km.between(*depth_range))
if len(dates) == 2:
    mask &= data.event_time.dt.date.between(*dates)
for chosen, series in [(regions, data.region), (mag_cats, data.magnitude_category),
                       (depth_cats, data.depth_category), (alerts, data.alert.fillna("tanpa alert")),
                       (types, data.event_type.fillna("tidak diketahui"))]:
    if chosen:
        mask &= series.isin(chosen)
if tsunami != "Semua":
    mask &= data.tsunami.eq(1 if tsunami == "Ya" else 0)
view = data[mask]
if view.empty:
    st.warning("Tidak ada event yang cocok. Longgarkan filter.")
    st.stop()

a, b, c, d = st.columns(4)
a.metric("Jumlah event", f"{len(view):,}")
b.metric("Magnitudo maksimum", f"{view.magnitude.max():.1f}")
c.metric("Kedalaman median", f"{view.depth_km.median():.1f} km")
d.metric("Flag tsunami", int(view.tsunami.sum()))

t1, t2, t3, t4, t5 = st.tabs(["Tren", "Peta", "Distribusi", "Wilayah", "Data"])
with t1:
    daily = view.groupby(view.event_time.dt.date).size().rename("jumlah").reset_index()
    st.plotly_chart(px.bar(daily, x="event_time", y="jumlah", labels={"event_time": "Tanggal"}))
with t2:
    fig = px.scatter_geo(view, lat="latitude", lon="longitude", color="depth_category",
                         size=view.magnitude.clip(lower=0.1), hover_name="place",
                         hover_data=["magnitude", "depth_km"], projection="natural earth")
    st.plotly_chart(fig)
with t3:
    st.plotly_chart(px.histogram(view, x="magnitude", nbins=40))
    st.plotly_chart(px.scatter(view, x="depth_km", y="magnitude", hover_name="place"))
with t4:
    top = view.region.value_counts().head(15).rename_axis("wilayah").reset_index(name="jumlah")
    st.plotly_chart(px.bar(top, x="jumlah", y="wilayah", orientation="h").update_yaxes(autorange="reversed"))
with t5:
    query = st.text_input("Cari tempat atau event_id")
    table = view
    if query:
        table = view[view.place.fillna("").str.contains(query, case=False, regex=False)
                     | view.event_id.str.contains(query, case=False, regex=False)]
    st.dataframe(table, hide_index=True)
    st.download_button("Unduh CSV", table.to_csv(index=False), "gempa.csv", "text/csv")
