import plotly.express as px


def plot_species_counts(obs):
    species_counts = obs.groupby("species").size().reset_index(name="count").sort_values("count", ascending=False)
    top3 = species_counts.head(3)
    fig = px.bar(
        top3,
        x="count",
        y="species",
        orientation="h",
        title="Observations par espèce (top 3)",
        labels={"count": "Nombre d'observations", "species": ""},
        color="count",
        color_continuous_scale="blues",
        category_orders={"species": top3["species"].tolist()[::-1]},
    )
    fig.update_layout(height=300)
    return fig
