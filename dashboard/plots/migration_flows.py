import plotly.graph_objects as go
import plotly.express as px


def plot_migration_flows(rpt, top_n=5):
    """Flux de migration mensuel basé sur les centroïdes du rapport agrégé."""
    if rpt.empty:
        return None

    top_species = (
        rpt.groupby("species")["observation_count"]
        .sum()
        .nlargest(top_n)
        .index
    )

    df = (
        rpt[rpt["species"].isin(top_species)]
        .dropna(subset=["avg_latitude", "avg_longitude"])
        .sort_values(["species", "year", "month"])
        .copy()
    )

    if df.empty:
        return None

    colors = px.colors.qualitative.Plotly[:top_n]
    species_colors = dict(zip(top_species, colors))

    fig = go.Figure()

    for species in top_species:
        sdf = df[df["species"] == species]
        if len(sdf) < 2:
            continue

        max_obs = sdf["observation_count"].max()
        marker_sizes = (sdf["observation_count"] / max_obs * 12 + 5).tolist()
        hover = sdf.apply(
            lambda r: f"{int(r['year'])}-{int(r['month']):02d} · {r['region']} · {int(r['observation_count']):,} obs",
            axis=1,
        )

        fig.add_trace(go.Scattermapbox(
            mode="lines+markers",
            lat=sdf["avg_latitude"].tolist(),
            lon=sdf["avg_longitude"].tolist(),
            name=species[:40],
            line=dict(width=2, color=species_colors[species]),
            marker=dict(size=marker_sizes, color=species_colors[species], opacity=0.85),
            hovertext=hover.tolist(),
            hoverinfo="text+name",
        ))

    fig.update_layout(
        mapbox=dict(
            style="carto-positron",
            center=dict(lat=df["avg_latitude"].mean(), lon=df["avg_longitude"].mean()),
            zoom=3,
        ),
        title=f"Flux de migration mensuel — top {top_n} espèces",
        height=550,
        margin={"r": 0, "t": 40, "l": 0, "b": 0},
        legend=dict(
            yanchor="top", y=0.99, xanchor="left", x=0.01,
            bgcolor="rgba(255,255,255,0.85)",
            font_color='black'
        ),
    )

    return fig
