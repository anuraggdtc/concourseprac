import streamlit as st
import pandas as pd
import folium, h3, os
from streamlit_folium import st_folium
from functions import load_agg_data, h3_to_lat_lng, h3_to_polygon, show_latest_events
import branca.colormap as cm
import altair as alt
from streamlit_autorefresh import st_autorefresh
from vaulttest import db_connection_str


db_str = db_connection_str

# only look at delhi
def filter_h3_in_delhi(df):
    min_lat, max_lat = 28.4, 28.9
    min_lng, max_lng = 76.8, 77.4
    df["lat"], df["lng"] = zip(*df["h3_index"].map(h3_to_lat_lng))
    delhi_df = df[
        (df["lat"] >= min_lat) & (df["lat"] <= max_lat) &
        (df["lng"] >= min_lng) & (df["lng"] <= max_lng)
    ]
    return delhi_df

# Map
def create_h3_map(df, center, zoom):
    m = folium.Map(location=center, zoom_start=zoom, tiles="cartodbpositron")
    min_mag = df["avg_mag"].min()
    max_mag = df["avg_mag"].max()
    colormap = cm.linear.YlOrRd_09.scale(min_mag, max_mag)
    colormap.caption = "Average Magnitude"
    colormap.add_to(m)

    for _, row in df.iterrows():
        polygon = h3_to_polygon(row["h3_index"])
        popup_text = f"""
        <b>Count:</b> {row['count']}<br>
        <b>Avg Mag:</b> {row['avg_mag']:.2f}<br>
        <b>Year:</b> {row['year_time']}<br>
        <b>h3_index</b> {row['h3_index']}"""
        folium.Polygon(
            locations=polygon,
            color=colormap(row["avg_mag"]),
            fill=True,
            fill_color=colormap(row["avg_mag"]),
            fill_opacity=0.7,
            popup=popup_text
        ).add_to(m)
    return m

# Sidebar
def show_summary_panel(df, name):
    total_quakes = df["count"].sum()
    avg_mag = df["avg_mag"].mean()
    max_mag = df["avg_mag"].max()
    unique_cells = df["h3_index"].nunique()

    st.sidebar.markdown(f"### Aggregated Stats For {name}")
    st.sidebar.markdown(f"- **Total Earthquakes:** {total_quakes}")
    st.sidebar.markdown(f"- **Average Magnitude:** {avg_mag:.2f}")
    st.sidebar.markdown(f"- **Max Magnitude:** {max_mag:.2f}")
    st.sidebar.markdown(f"- **Total H3 Cells:** {unique_cells}")


st.set_page_config(layout="wide")
st.title("Earthquake Dashboard")
df = load_agg_data(db_str)

if df.empty:
    st.warning("No earthquake data found.")
    st.stop()

show_latest_events(df)

# year filter
years = sorted(df["year_time"].dropna().unique())
selected_year = st.sidebar.selectbox("Select Year", years)
df_filtered = df[df["year_time"] == selected_year]

tab1, tab2 = st.tabs(["Delhi Map", "World Map"])

# Delhi Map
with tab1:
    delhi_df = filter_h3_in_delhi(df_filtered)
    st.markdown(f"### Delhi Earthquakes in {selected_year}")
    if delhi_df.empty:
        st.warning("No earthquake data found for Delhi in the selected year.")
    else:
        show_summary_panel(delhi_df, 'Delhi')
        h3_map = create_h3_map(delhi_df, center=[28.6139, 77.2090], zoom=7)
        st_folium(h3_map, width=900, height=600)

# World Map
with tab2:
    df_filtered["lat"], df_filtered["lng"] = zip(*df_filtered["h3_index"].map(h3_to_lat_lng))
    st.markdown(f"### Global Earthquakes in {selected_year}")
    if df_filtered.empty:
        st.warning("No global earthquake data for selected year.")
    else:
        show_summary_panel(df_filtered, 'World')
        world_map = create_h3_map(df_filtered, center=[20.0, 0.0], zoom=2)
        st_folium(world_map, width=900, height=600)

# Disaster-prone areas
st.subheader("Areas with Most Earthquakes")
top_areas = df.groupby("country").agg({"count": "sum", "max_mag": "max"}).nlargest(10, "count").reset_index()
bar_chart = alt.Chart(top_areas).mark_bar().encode(
    x=alt.X("count:Q", title="Total Earthquake Count"),
    y=alt.Y("country:N", sort="-x", title="Country"),
    tooltip=["country", "count", "max_mag"]
)
st.altair_chart(bar_chart, use_container_width=True)

# Depth vs Magnitude
st.subheader("Relation Between Depth and Magnitude")
depth_mag = alt.Chart(df).mark_circle(size=60, opacity=0.5).encode(
    x=alt.X("avg_depth:Q", title="Average Depth (km)"),
    y=alt.Y("avg_mag:Q", title="Average Magnitude"),
    tooltip=["h3_index", "avg_depth", "avg_mag"]
)
st.altair_chart(depth_mag, use_container_width=True)

# Earthquake Count per Year
st.subheader("Yearly Earthquake Count")
yearly_count = df.groupby("year_time").agg({"count": "sum"}).reset_index()
count_chart = alt.Chart(yearly_count).mark_line(color="steelblue").encode(
    x=alt.X("year_time:O", title="Year"),
    y=alt.Y("count:Q", title="Total Earthquakes"),
    tooltip=["year_time", "count"]
)
st.altair_chart(count_chart, use_container_width=True)

# Average Magnitude per Year
st.subheader("Yearly Average Magnitude")
yearly_mag = df.groupby("year_time").agg({"avg_mag": "mean"}).reset_index()
mag_chart = alt.Chart(yearly_mag).mark_line(color="crimson").encode(
    x=alt.X("year_time:O", title="Year"),
    y=alt.Y("avg_mag:Q", title="Average Magnitude"),
    tooltip=["year_time", "avg_mag"]
)
st.altair_chart(mag_chart, use_container_width=True)

# Magnitude Distribution
st.subheader("Magnitude Distribution")
mag_hist = alt.Chart(df).mark_bar().encode(
    x=alt.X("avg_mag:Q", bin=alt.Bin(maxbins=20), title="Magnitude"),
    y=alt.Y("count()", title="Frequency"),
    tooltip=["count()"]
)
st.altair_chart(mag_hist, use_container_width=True)

# Top Regions by Max Magnitude
st.subheader("Top 10 Regions by Maximum Magnitude")
top_mag = df.groupby("country").agg({"max_mag": "max"}).nlargest(10, "max_mag").reset_index()
top_mag_chart = alt.Chart(top_mag).mark_bar(color="orange").encode(
    x=alt.X("max_mag:Q", title="Max Magnitude"),
    y=alt.Y("country:N", sort="-x", title="Country"),
    tooltip=["country", "max_mag"]
)
st.altair_chart(top_mag_chart, use_container_width=True)

# Depth Distribution
st.subheader("Depth Distribution")
depth_hist = alt.Chart(df).mark_bar().encode(
    x=alt.X("avg_depth:Q", bin=alt.Bin(maxbins=20), title="Average Depth (km)"),
    y=alt.Y("count()", title="Frequency"),
    tooltip=["count()"]
)
st.altair_chart(depth_hist, use_container_width=True)

st_autorefresh(interval=600000,key = "data_refresh")