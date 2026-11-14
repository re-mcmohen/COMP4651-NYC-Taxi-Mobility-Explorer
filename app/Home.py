import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from datetime import timedelta
import json
import math
from urllib.parse import quote
import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st
from taxi.settings import ROOT
from taxi.db import connect
from taxi.queries import Filters, datasets, snapshot, spatial_zones

st.set_page_config(page_title="NYC Mobility Explorer", page_icon="🚕", layout="wide")
st.markdown("""<style>
.block-container{padding-top:4rem;max-width:1600px} [data-testid="stMetric"]{background:#eef3f8;padding:16px;border-radius:12px}
div[data-testid="stMetricLabel"],div[data-testid="stMetricValue"]{color:#24344b} h1{letter-spacing:-1px} .stCaption{font-size:.9rem}
</style>""", unsafe_allow_html=True)
st.caption("COMP4651 · PUBLIC DATA EXPLORER")
st.title("New York, one ride at a time")
st.markdown("Explore completed yellow taxi trips across the city's taxi zones.")


@st.cache_data(ttl=300, max_entries=64, show_spinner="Querying published trip statistics…")
def load_snapshot(filters, revision):
    with connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        meta = conn.execute("SELECT * FROM datasets WHERE dataset_id=%s", (filters.dataset_id,)).fetchone()
        return snapshot(conn, filters) | {"metadata": meta}


def zone_map(geo, rows, highlight=None):
    lookup = {row["pickup_zone_id"]: row for row in rows}
    peak = max([row["trip_count"] for row in rows] or [1])
    features = []
    for feature in geo["features"]:
        props = dict(feature["properties"])
        n = lookup.get(props["location_id"], {}).get("trip_count", 0)
        ratio = math.log1p(n)/math.log1p(peak) if peak else 0
        props.update(trip_count=f"{n:,}", fill=[int(221-190*ratio),int(235-125*ratio),int(246-65*ratio),215],
                     line=[230,135,40,255] if highlight and props["location_id"] in highlight else [250,250,250,180],
                     width=3 if highlight and props["location_id"] in highlight else .4)
        features.append(dict(feature, properties=props))
    layer = pdk.Layer("GeoJsonLayer", {"type":"FeatureCollection","features":features},
                      filled=True, stroked=True, get_fill_color="properties.fill", get_line_color="properties.line",
                      get_line_width="properties.width", line_width_units="pixels", pickable=True)
    blank_style = {"version":8,"sources":{},"layers":[]}
    style_uri = "data:application/json," + quote(json.dumps(blank_style))
    st.pydeck_chart(pdk.Deck(layers=[layer], map_style=style_uri,
        initial_view_state=pdk.ViewState(latitude=40.73,longitude=-73.94,zoom=9.5,pitch=0),
        tooltip={"text":"{zone}\n{borough}\n{trip_count} pickups"}), height=520)
    st.caption("Light → dark blue: fewer → more pickups (log scale). Gray zones have no trips. Boundaries work without an online basemap.")


try:
    with connect() as conn:
        available = datasets(conn)
except Exception as exc:
    st.error("The database is unavailable. Start the project database and reload this page.")
    st.code(".\\scripts\\taxi.ps1 start", language="powershell")
    st.stop()
if not available:
    st.info("No published datasets yet. Download the official data, import zones, then run the Spark pipeline.")
    st.code(".\\scripts\\taxi.ps1 setup\n.\\scripts\\taxi.ps1 etl", language="powershell")
    st.stop()

with st.sidebar:
    st.header("Explore the data")
    selected = st.selectbox("Published dataset", range(len(available)), format_func=lambda i: available[i]["dataset_id"])
    meta = available[selected]
    st.caption(f"{meta['clean_count']:,} clean trips · published {meta['published_at']:%Y-%m-%d %H:%M %Z}")
    with st.form("filters"):
        dates = st.date_input("Pickup date range (inclusive)", (meta["date_start"],meta["date_end"]-timedelta(days=1)),
                              min_value=meta["date_start"], max_value=meta["date_end"]-timedelta(days=1))
        hours = st.slider("Pickup hours [start, end)",0,24,(0,24))
        st.form_submit_button("Apply filters", use_container_width=True, type="primary")
    if st.button("Refresh published data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption("Time: New York local calendar\n\nDistance: miles · Base fare: USD\n\nCompleted trips are a proxy for demand, not unmet demand or driver profit.")

if len(dates) != 2 or hours[0] == hours[1]:
    st.warning("Select a complete date range and at least one hour.")
    st.stop()
filters = Filters(meta["dataset_id"],dates[0],dates[1]+timedelta(days=1),*hours)
try:
    data = load_snapshot(filters,str(meta["run_id"]))
except Exception:
    st.error("Could not load this dataset. Refresh published data or check the database log.")
    st.stop()
meta = data["metadata"]
st.caption(f"{dates[0]:%b %d} – {dates[1]:%b %d, %Y} · {hours[0]:02d}:00–{hours[1]:02d}:00 · {meta['dataset_id']}")
c1,c2,c3,c4 = st.columns(4)
c1.metric("Completed trips",f"{data['total']:,}")
c2.metric("Mean distance",f"{data['avg_distance']:.2f} mi" if data["avg_distance"] is not None else "—")
c3.metric("Mean base fare",f"${data['avg_fare']:.2f}" if data["avg_fare"] is not None else "—")
c4.metric("Without mapped boundary",f"{data['unmapped']:,}")
if not data["total"]:
    st.info("No completed trips match these filters. Zone boundaries and calendar denominators remain visible.")

overview, comparison, nearby, performance = st.tabs(["Map & time", "Compare zones", "Nearby zones", "Measured performance"])
with overview:
    left,right = st.columns([1.35,1])
    with left:
        st.subheader("Where rides begin")
        zone_map(data["geojson"],data["groups"])
    with right:
        st.subheader("When rides begin")
        hours_df = pd.DataFrame({"Hour":range(hours[0],hours[1])})
        by_hour = {row["pickup_hour"]:row["trip_count"] for row in data["hourly"]}
        hours_df["Pickups"] = hours_df.Hour.map(by_hour).fillna(0).astype(int)
        st.plotly_chart(px.bar(hours_df,x="Hour",y="Pickups",color_discrete_sequence=["#246b9e"]),use_container_width=True)
        st.subheader("Weekday or weekend?")
        st.plotly_chart(px.bar(pd.DataFrame(data["weekday"]),x="kind",y="trips_per_day",
                              labels={"kind":"Day type","trips_per_day":"Pickups per calendar day"},
                              color_discrete_sequence=["#d47d34"]),use_container_width=True)
        st.caption("Daily means include zero-trip dates in the selected range. Holidays follow their calendar weekday.")
    st.download_button("Download filtered zone totals",pd.DataFrame(data["groups"]).to_csv(index=False),"zone_totals.csv","text/csv")
with comparison:
    st.subheader("Two zones, the same time window")
    names = {r["location_id"]:f"{r['zone']} · {r['borough']} ({r['location_id']})" for r in data["zones"]}
    ids = list(names)
    a,b = st.columns(2)
    zone_a = a.selectbox("First zone",ids,index=ids.index(161) if 161 in ids else 0,format_func=names.get)
    zone_b = b.selectbox("Second zone",ids,index=ids.index(237) if 237 in ids else min(1,len(ids)-1),format_func=names.get)
    lookup = {r["pickup_zone_id"]:r for r in data["groups"]}
    for col,zid in ((a,zone_a),(b,zone_b)):
        row = lookup.get(zid,{"trip_count":0})
        count = row["trip_count"]
        col.metric("Pickups",f"{count:,}")
        col.metric("Mean distance",f"{row['distance_sum']/count:.2f} mi" if count else "—")
        col.metric("Mean base fare",f"${row['fare_sum']/count:.2f}" if count else "—")
    zone_map(data["geojson"],data["groups"],{zone_a,zone_b})
with nearby:
    st.subheader("Find zones near a place")
    st.info("The radius selects zones whose polygons are within the distance. Trip totals cover each whole selected zone; exact pickup coordinates are unavailable.")
    presets = {"Times Square":(-73.9855,40.7580),"JFK Airport":(-73.7781,40.6413),"Custom coordinates":(-73.9855,40.7580)}
    preset = st.selectbox("Place",list(presets))
    x,y,r = st.columns(3)
    lon = x.number_input("Longitude",min_value=-180.,max_value=180.,value=presets[preset][0],format="%.5f",key="lon_"+preset)
    lat = y.number_input("Latitude",min_value=-90.,max_value=90.,value=presets[preset][1],format="%.5f",key="lat_"+preset)
    radius = r.slider("Radius (meters)",0,10000,2000,step=100)
    with connect() as conn:
        matches = spatial_zones(conn,lon,lat,radius)
    selected_ids = {row["location_id"] for row in matches}
    picked = sum(row["trip_count"] for row in data["groups"] if row["pickup_zone_id"] in selected_ids)
    st.write(f"**{len(matches)} zones · {picked:,} whole-zone pickups** in the current time window")
    if not matches:
        st.info("No taxi zones intersect this search radius.")
    zone_map(data["geojson"],data["groups"],selected_ids)
    st.dataframe(pd.DataFrame(matches),use_container_width=True,hide_index=True)
with performance:
    st.subheader("Measurements, with their context")
    summaries = sorted((ROOT / "results").glob("*/summary.json"),reverse=True)
    if not summaries:
        st.info("No benchmark report yet. Run the benchmark command to collect real measurements.")
    else:
        report_file = st.selectbox("Experiment",summaries,format_func=lambda p:p.parent.name)
        report = json.loads(report_file.read_text(encoding="utf-8"))
        st.markdown(report.get("description", ""))
        for figure in sorted((report_file.parent / "figures").glob("*.png")):
            st.image(str(figure),use_container_width=True)
        st.dataframe(pd.DataFrame(report.get("query_summary",[])),use_container_width=True,hide_index=True)
        with st.expander("Environment and experiment configuration"):
            st.json(report.get("environment",{}))
with st.expander("Data quality and provenance"):
    st.json(meta["quality"])
    st.caption("Filters apply in priority order: missing time → invalid duration → outside month → invalid distance → invalid fare. Counts are mutually exclusive. Unknown zone IDs and identical-valued records are retained.")
    st.write("Source: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Provider submissions may contain errors.")
    st.json(meta["config"])
