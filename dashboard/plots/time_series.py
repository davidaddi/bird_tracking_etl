import plotly.express as px


def plot_monthly(obs, rpt):
    # Priorité au rapport agrégé — évite les problèmes de types sur les dates brutes
    if not rpt.empty:
        monthly = (
            rpt.groupby(["year", "month"])["observation_count"]
            .sum()
            .reset_index()
            .sort_values(["year", "month"])
        )
        monthly["label"] = (
            monthly["year"].astype(str) + "-"
            + monthly["month"].astype(str).str.zfill(2)
        )
        fig = px.line(
            monthly,
            x="label",
            y="observation_count",
            title="Observations par mois",
            markers=True,
            labels={"label": "Mois", "observation_count": "Observations"},
        )
        fig.update_traces(line_color="#2c7bb6", marker_color="#2c7bb6")
        fig.update_layout(height=400)
        return fig

    # Fallback sur obs brutes si rpt vide
    if obs.empty:
        return None
    monthly = obs.dropna(subset=["eventdate"]).copy()
    if monthly.empty:
        return None
    monthly["label"] = monthly["eventdate"].dt.to_period("M").astype(str)
    counts = monthly.groupby("label").size().reset_index(name="count")
    fig = px.line(
        counts, x="label", y="count",
        title="Observations par mois",
        markers=True,
        labels={"label": "Mois", "count": "Observations"},
    )
    fig.update_layout(height=400)
    return fig
