from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(
    page_title="Flight Analytics 2015",
    page_icon="✈️",
    layout="wide",
)

ROOT = Path(__file__).resolve().parents[1]
FILES = {
    "airline": "airline_performance.csv",
    "monthly": "monthly_delay.csv",
    "route": "route_delay.csv",
    "cause": "delay_causes.csv",
}
REQUIRED = {
    "airline": ["AIRLINE", "AIRLINE_NAME", "TOTAL_FLIGHTS", "VALID_ARRIVALS",
                "DELAYED_FLIGHTS", "AVG_DELAY_MINUTES", "ON_TIME_RATE"],
    "monthly": ["MONTH", "TOTAL_FLIGHTS", "VALID_ARRIVALS", "DELAYED_FLIGHTS",
                "AVG_DELAY_MINUTES", "DELAY_RATE"],
    "route": ["ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "TOTAL_FLIGHTS",
              "DELAYED_FLIGHTS", "AVG_DELAY_MINUTES", "DELAY_RATE",
              "ORIGIN_NAME", "DESTINATION_NAME"],
    "cause": ["DELAY_CAUSE", "TOTAL_DELAY_MINUTES", "PERCENTAGE"],
}
MONTHS = {
    1: "Jan", 2: "Feb", 3: "Mar", 4: "Apr", 5: "Mei", 6: "Jun",
    7: "Jul", 8: "Agu", 9: "Sep", 10: "Okt", 11: "Nov", 12: "Des",
}


def locate_data():
    for folder in (ROOT / "output" / "flight-dashboard", ROOT / "output"):
        if all((folder / name).is_file() for name in FILES.values()):
            return folder
    return None


@st.cache_data(show_spinner=False)
def load_csv(path, modified_ns):
    return pd.read_csv(path)


def integer(value):
    return f"{int(value):,}".replace(",", ".")


def percentage(value):
    return f"{value:.2f}".replace(".", ",") + "%"


def show_chart(fig, height=420):
    fig.update_layout(
        height=height,
        margin=dict(l=10, r=20, t=20, b=15),
        legend_title_text="",
    )
    st.plotly_chart(fig, use_container_width=True)


def download_table(df, name, key):
    st.dataframe(df, use_container_width=True, hide_index=True)
    st.download_button(
        "Unduh tabel CSV", df.to_csv(index=False).encode("utf-8-sig"),
        file_name=name, mime="text/csv", key=key,
    )


st.caption("ANALISIS BIG DATA • UAS • DATA HISTORIS 2015")
st.title("✈ Flight Analytics")
st.markdown("Pola dan faktor keterlambatan penerbangan di Amerika Serikat")
st.caption("Hadoop HDFS menyimpan data. Spark mengolah Parquet untuk dashboard. MapReduce menghitung jumlah penerbangan per maskapai di YARN.")

folder = locate_data()
if folder is None:
    st.error("Empat file hasil export belum ditemukan.")
    st.info("Jalankan jobs/08_export_dashboard.py dengan Spark, lalu salin folder "
            "flight-dashboard ke output/. Jangan membuat ulang data secara manual.")
    st.code(str(ROOT / "output" / "flight-dashboard"))
    st.stop()

data = {}
try:
    for key, name in FILES.items():
        path = folder / name
        frame = load_csv(str(path), path.stat().st_mtime_ns)
        missing = set(REQUIRED[key]) - set(frame.columns)
        if missing or frame.empty:
            raise ValueError(f"{name}: data kosong atau kolom kurang: {sorted(missing)}")
        data[key] = frame
except (OSError, ValueError, pd.errors.ParserError) as exc:
    st.error(f"Gagal membaca hasil export: {exc}")
    st.stop()

airline = data["airline"].copy()
monthly = data["monthly"].sort_values("MONTH").copy()
route = data["route"].copy()
cause = data["cause"].sort_values("TOTAL_DELAY_MINUTES", ascending=False).copy()

total = airline["TOTAL_FLIGHTS"].sum()
valid = airline["VALID_ARRIVALS"].sum()
delayed = airline["DELAYED_FLIGHTS"].sum()
if valid <= 0:
    st.error("Tidak ada kedatangan valid dalam data.")
    st.stop()
matched = route["ORIGIN_NAME"].notna() & route["DESTINATION_NAME"].notna()
route_total = route["TOTAL_FLIGHTS"].sum()
matched_count = route.loc[matched, "TOTAL_FLIGHTS"].sum()
coverage = 100 * matched_count / route_total if route_total else 0

a, b, c, d = st.columns(4)
a.metric("Total record penerbangan", integer(total))
b.metric("Kedatangan valid", integer(valid))
c.metric("Tingkat terlambat", percentage(100 * delayed / valid))
d.metric("Maskapai", integer(airline["AIRLINE"].nunique()))
st.caption("Terlambat = kedatangan ≥ 15 menit setelah jadwal. Persentase memakai "
           "kedatangan valid (tidak batal, tidak dialihkan, dan delay tersedia).")

tab1, tab2, tab3, tab4 = st.tabs(
    ["01 · Maskapai", "02 · Tren bulanan", "03 · Rute", "04 · Penyebab"]
)

with tab1:
    st.subheader("Performa ketepatan waktu maskapai")
    ranked = airline.sort_values("ON_TIME_RATE", ascending=False)
    best, worst = ranked.iloc[0], ranked.iloc[-1]
    x, y = st.columns(2)
    x.metric(f"Tertinggi · {best['AIRLINE']}", percentage(best["ON_TIME_RATE"]))
    y.metric(f"Terendah · {worst['AIRLINE']}", percentage(worst["ON_TIME_RATE"]))
    chosen = st.multiselect(
        "Filter kode maskapai", ranked["AIRLINE"].tolist(),
        default=ranked["AIRLINE"].tolist(),
    )
    selected = ranked[ranked["AIRLINE"].isin(chosen)]
    if selected.empty:
        st.info("Pilih minimal satu maskapai.")
    else:
        fig = px.bar(
            selected.sort_values("ON_TIME_RATE"),
            x="ON_TIME_RATE", y="AIRLINE", orientation="h",
            color="ON_TIME_RATE", color_continuous_scale="Blues",
            hover_name="AIRLINE_NAME",
            hover_data=["TOTAL_FLIGHTS", "VALID_ARRIVALS", "DELAYED_FLIGHTS",
                        "AVG_DELAY_MINUTES"],
            labels={"ON_TIME_RATE": "Ketepatan waktu (%)", "AIRLINE": "Maskapai"},
        )
        fig.update_xaxes(range=[0, 100], ticksuffix="%")
        fig.update_layout(coloraxis_showscale=False)
        show_chart(fig, 480)
        download_table(selected, "airline_performance.csv", "airline_csv")
    st.info(f"Insight: {best['AIRLINE_NAME']} unggul atas {worst['AIRLINE_NAME']} "
            f"sebesar {percentage(best['ON_TIME_RATE'] - worst['ON_TIME_RATE']).replace('%', '')} "
            "poin persentase. Maskapai dengan performa rendah dapat meninjau operasi dan jadwalnya.")

with tab2:
    st.subheader("Tren keterlambatan bulanan")
    monthly["BULAN"] = monthly["MONTH"].map(MONTHS)
    highest = monthly.loc[monthly["DELAY_RATE"].idxmax()]
    lowest = monthly.loc[monthly["DELAY_RATE"].idxmin()]
    x, y = st.columns(2)
    x.metric(f"Tertinggi · {highest['BULAN']}", percentage(highest["DELAY_RATE"]))
    y.metric(f"Terendah · {lowest['BULAN']}", percentage(lowest["DELAY_RATE"]))
    fig = px.line(
        monthly, x="BULAN", y="DELAY_RATE", markers=True,
        hover_data=["VALID_ARRIVALS", "DELAYED_FLIGHTS", "AVG_DELAY_MINUTES"],
        labels={"BULAN": "Bulan", "DELAY_RATE": "Tingkat terlambat (%)"},
    )
    fig.update_traces(line_color="#2563eb", line_width=3, marker_size=8)
    fig.update_yaxes(ticksuffix="%", rangemode="tozero")
    show_chart(fig)
    st.caption("TOTAL_FLIGHTS mencakup semua record penerbangan pada bulan tersebut. "
               "Tingkat keterlambatan dihitung dari kedatangan valid.")
    download_table(monthly, "monthly_delay.csv", "month_csv")
    st.info("Insight: kesiapan operasional dapat diprioritaskan pada periode "
            f"{highest['BULAN']}, bulan dengan tingkat terlambat historis tertinggi.")

with tab3:
    st.subheader("Rute dengan risiko keterlambatan tertinggi")
    st.metric("Cakupan pencocokan referensi bandara", percentage(coverage))
    st.caption(f"{integer(route_total - matched_count)} kedatangan valid "
               "tidak dapat dicocokkan dengan kedua nama bandara. Data ini "
               "tetap ada di HDFS, tetapi tidak masuk pemeringkatan.")
    min_flights = st.slider("Minimum kedatangan valid per rute", 100, 5000, 1000, step=100)
    top_n = st.selectbox("Jumlah rute yang ditampilkan", [5, 10, 15, 20], index=1)
    route["ROUTE"] = route["ORIGIN_AIRPORT"].astype(str) + " → " + route["DESTINATION_AIRPORT"].astype(str)
    top = route.loc[matched & (route["TOTAL_FLIGHTS"] >= min_flights)].sort_values(
        ["DELAY_RATE", "TOTAL_FLIGHTS", "ROUTE"], ascending=[False, False, True]
    ).head(top_n)
    if top.empty:
        st.info("Tidak ada rute yang memenuhi filter. Kurangi batas minimum.")
    else:
        fig = px.bar(
            top.sort_values("DELAY_RATE"), x="DELAY_RATE", y="ROUTE",
            orientation="h", color="DELAY_RATE", color_continuous_scale="Oranges",
            hover_data=["ORIGIN_NAME", "DESTINATION_NAME", "TOTAL_FLIGHTS",
                        "DELAYED_FLIGHTS", "AVG_DELAY_MINUTES"],
            labels={"DELAY_RATE": "Tingkat terlambat (%)", "ROUTE": "Rute"},
        )
        fig.update_xaxes(ticksuffix="%", rangemode="tozero")
        fig.update_layout(coloraxis_showscale=False)
        show_chart(fig, max(380, 26 * len(top) + 110))
        download_table(top, "top_routes.csv", "route_csv")
        st.info(f"Insight: rute {top.iloc[0]['ROUTE']} mempunyai tingkat terlambat "
                f"tertinggi dalam filter ini ({percentage(top.iloc[0]['DELAY_RATE'])}). "
                "Hasil ini berlaku pada rute yang berhasil dicocokkan.")

with tab4:
    st.subheader("Kontribusi faktor penyebab keterlambatan")
    first = cause.iloc[0]
    st.metric(f"Penyebab dominan · {first['DELAY_CAUSE']}", percentage(first["PERCENTAGE"]))
    fig = px.bar(
        cause.sort_values("PERCENTAGE"), x="PERCENTAGE", y="DELAY_CAUSE",
        orientation="h", color="PERCENTAGE", color_continuous_scale="Teal",
        hover_data=["TOTAL_DELAY_MINUTES"],
        labels={"PERCENTAGE": "Kontribusi menit (%)", "DELAY_CAUSE": "Faktor"},
    )
    fig.update_xaxes(ticksuffix="%", rangemode="tozero")
    fig.update_layout(coloraxis_showscale=False)
    show_chart(fig, 340)
    download_table(cause, "delay_causes.csv", "cause_csv")
    st.info(f"Insight: {first['DELAY_CAUSE']} memiliki kontribusi terbesar terhadap "
            "total menit keterlambatan yang tercatat. Prioritaskan evaluasi terhadap faktor tersebut.")
    st.caption("Persentase adalah proporsi total menit dari lima penyebab yang tercatat, bukan persentase jumlah penerbangan.")

st.divider()
st.caption("Sumber: 2015 Flight Delays and Cancellations — U.S. Department of Transportation, melalui Kaggle. "
           "Seluruh angka dibaca dari hasil agregasi Spark; tidak ada data simulasi pada dashboard.")
