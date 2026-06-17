import plotly.express as px


def plot_individual_hist(obs):
    if "individualcount" not in obs.columns:
        return None
    ind_hist = obs[obs["individualcount"].notna()]
    if ind_hist.empty:
        return None
    fig = px.histogram(
        ind_hist,
        x="individualcount",
        title="Taille du groupe de migration",
        labels={"individualcount": "Nombre d'individus", "count": "Observations"},
        color_discrete_sequence=["#2ecc71"],
        nbins=30,
    )
    fig.update_layout(height=400, bargap=0.1)
    return fig
