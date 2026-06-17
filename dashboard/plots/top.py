def get_top(obs, n=10):
    top = obs.dropna(subset=["species"]).head(n)
    return top
