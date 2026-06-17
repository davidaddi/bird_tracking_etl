import plotly.express as px

MONTH_NAMES = {
    1: "Jan", 2: "Fév", 3: "Mar", 4: "Avr", 5: "Mai", 6: "Jun",
    7: "Jul", 8: "Aoû", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Déc",
}


def plot_heatmap(rpt, top_n=15):
    if rpt.empty:
        return None

    top_species = (
        rpt.groupby("species")["observation_count"]
        .sum()
        .nlargest(top_n)
        .index
    )

    filtered = rpt[rpt["species"].isin(top_species)].copy()
    filtered["species_short"] = filtered["species"].str[:35]

    heatmap_data = filtered.pivot_table(
        index="species_short",
        columns="month",
        values="observation_count",
        aggfunc="sum",
        fill_value=0,
    )

    if heatmap_data.empty:
        return None

    heatmap_data.columns = [MONTH_NAMES.get(c, str(c)) for c in heatmap_data.columns]

    fig = px.imshow(
        heatmap_data,
        text_auto=True,
        aspect="auto",
        title=f"Observations par espèce et par mois (top {top_n})",
        labels={"x": "Mois", "y": "Espèce", "color": "Obs"},
        color_continuous_scale="Blues",
    )
    fig.update_layout(
        height=max(350, top_n * 28),
        yaxis=dict(tickfont=dict(size=10)),
        xaxis=dict(tickfont=dict(size=11)),
        coloraxis_showscale=False,
    )
    return fig
