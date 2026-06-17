import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import duckdb
import streamlit as st
import pandas as pd
from datetime import datetime


def db_connect(retries=5, delay=0.5):
    for attempt in range(retries):
        try:
            return duckdb.connect(DUCKDB_PATH, read_only=True)
        except duckdb.IOException:
            if attempt == retries - 1:
                raise
            time.sleep(delay)
    return duckdb.connect(DUCKDB_PATH, read_only=True)

from config import DUCKDB_PATH
from dashboard.plots import (
    plot_species_counts,
    plot_monthly,
    plot_heatmap,
    plot_individual_hist,
    plot_map,
    plot_migration_flows,
    get_top,
)


st.set_page_config(page_title="Suivi de la migration des oiseaux", page_icon="🕊️", layout="wide")

st.title("Suivi de la migration des oiseaux")
st.caption(f"Source: DuckDB · {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")


@st.cache_data(ttl=10)
def load_observations(sample=5000):
    con = db_connect()
    df = con.execute(
        f"""
        SELECT
            gbifid, scientificname AS species, eventdate,
            decimallatitude AS lat, decimallongitude AS lon,
            individualcount, year, month, countrycode
        FROM occurrences
        WHERE decimallatitude IS NOT NULL
          AND decimallongitude IS NOT NULL
          AND scientificname IS NOT NULL
        USING SAMPLE {sample}
        """
    ).fetchdf()
    con.close()
    if not df.empty and "eventdate" in df.columns:
        df["eventdate"] = pd.to_datetime(df["eventdate"], errors="coerce")
    return df


@st.cache_data(ttl=10)
def load_report():
    con = db_connect()
    df = con.execute(
        """
        SELECT species, year, month, region,
               observation_count, individual_count,
               avg_latitude, avg_longitude, unique_locations
        FROM rpt_migration_monthly
        ORDER BY observation_count DESC
    """
    ).fetchdf()
    con.close()
    return df


@st.cache_data(ttl=10)
def load_kpi():
    con = db_connect()
    total_obs = con.execute("SELECT COUNT(*) FROM occurrences").fetchone()[0]
    total_species = con.execute("SELECT COUNT(DISTINCT scientificname) FROM occurrences").fetchone()[0]
    total_staging = con.execute("SELECT COUNT(*) FROM staging_occurrences").fetchone()[0]
    report_rows = con.execute("SELECT COUNT(*) FROM rpt_migration_monthly").fetchone()[0]
    date_range = con.execute(
        """SELECT MIN(eventdate)::VARCHAR, MAX(eventdate)::VARCHAR FROM occurrences"""
    ).fetchone()
    con.close()
    return {
        "total_obs": total_obs,
        "total_species": total_species,
        "total_staging": total_staging,
        "report_rows": report_rows,
        "date_min": date_range[0] if date_range else "-",
        "date_max": date_range[1] if date_range else "-",
    }


@st.fragment(run_every=10)
def show_kpis():
    kpi = load_kpi()
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.metric("Observations", f"{kpi['total_obs']:,}")
    with col2:
        st.metric("Espèces", kpi["total_species"])
    with col3:
        st.metric("Lignes staging", f"{kpi['total_staging']:,}")
    with col4:
        st.metric("Rapport mensuel", f"{kpi['report_rows']} lignes")

show_kpis()

obs = load_observations()
rpt = load_report()

st.divider()

if obs.empty:
    st.info("Aucune donnée — lance d'abord le pipeline ETL ou le consumer Kafka.")
    st.stop()

col_a, col_b = st.columns(2)

with col_a:
    fig = plot_species_counts(obs)
    st.plotly_chart(fig, use_container_width=True)

with col_b:
    fig = plot_monthly(obs, rpt)
    st.plotly_chart(fig, use_container_width=True)

st.divider()

col_c, col_d = st.columns(2)

with col_c:
    fig = plot_heatmap(rpt)
    if fig is not None:
        st.plotly_chart(fig, use_container_width=True)

with col_d:
    fig = plot_individual_hist(obs)
    if fig is not None:
        st.plotly_chart(fig, use_container_width=True)

st.divider()

fig = plot_migration_flows(rpt, top_n=5)
if fig is not None:
    st.plotly_chart(fig, use_container_width=True)

st.divider()

col_e, col_f = st.columns([3, 2])

with col_e:
    sample = obs.dropna(subset=["lat", "lon"]).head(1000)
    fig = plot_map(sample)
    if fig is not None:
        st.plotly_chart(fig, use_container_width=True)

with col_f:
    st.subheader("Top observations")
    top = get_top(obs, n=10)
    if not top.empty:
        st.dataframe(
            top.assign(
                Espèce=top["species"].str[:50],
                Latitude=top["lat"].round(2),
                Longitude=top["lon"].round(2),
                Date=top["eventdate"].astype(str).str[:10],
                Individus=top["individualcount"],
            )[["Espèce", "Latitude", "Longitude", "Date", "Individus"]],
            hide_index=True,
            use_container_width=True,
        )

st.divider()

st.subheader("📋 Rapport mensuel de migration")
st.dataframe(
    rpt.sort_values("observation_count", ascending=False),
    use_container_width=True,
    hide_index=True,
    column_config={
        "observation_count": st.column_config.NumberColumn(format="%d"),
        "individual_count": st.column_config.NumberColumn(format="%d"),
        "avg_latitude": st.column_config.NumberColumn(format="%.2f"),
        "avg_longitude": st.column_config.NumberColumn(format="%.2f"),
    },
)
