import plotly.express as px


def plot_map(sample):
    if sample.empty:
        return None
    df = sample.copy()
    # Plotly ne sait pas mélanger datetime64 et float dans le même array numpy
    if "eventdate" in df.columns:
        df["eventdate"] = df["eventdate"].astype(str).str[:10]
    fig = px.scatter_mapbox(
        df,
        lat="lat",
        lon="lon",
        color="species",
        hover_name="species",
        hover_data={"eventdate": True, "individualcount": True, "lat": False, "lon": False},
        title="Carte des observations (échantillon 1 000)",
        zoom=3,
        height=500,
    )
    fig.update_layout(mapbox_style="carto-positron")
    fig.update_layout(margin={"r": 0, "t": 40, "l": 0, "b": 0})
    return fig
