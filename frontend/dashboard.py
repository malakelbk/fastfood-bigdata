"""
Tableau de bord FastFood.ma - soutenance (jalons 1 et 2)

Lit les résultats déjà calculés par Spark dans MinIO (bucket "lake") :
  - silver/orders_history/   (Parquet, jalon 1)  -> onglets Batch et Graphe
  - gold/kpi_city_10min/     (Delta Lake, jalon 2) -> onglet Streaming
Aucun job Spark n'est relancé.

Lancement :  streamlit run dashboard.py
"""
import os
from datetime import datetime
from pathlib import Path

import networkx as nx
import pandas as pd
import plotly.express as px
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import streamlit as st

# --------------------------------------------------------------------------
# Configuration (identique au docker-compose, modifiable par variables d'env)
# --------------------------------------------------------------------------
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
# Le client HTTP de deltalake suit le proxy système de Windows : on l'exclut pour MinIO local.
for _var in ("NO_PROXY", "no_proxy"):
    os.environ[_var] = ",".join(filter(None, [os.environ.get(_var), "localhost", "127.0.0.1", "::1"]))
MINIO_USER = os.getenv("MINIO_USER", "minioadmin")
MINIO_PASSWORD = os.getenv("MINIO_PASSWORD", "minioadmin")
BUCKET = os.getenv("LAKE_BUCKET", "lake")
SILVER_HISTORY = f"{BUCKET}/silver/orders_history"
GOLD_PATH = f"s3://{BUCKET}/gold/kpi_city_10min"

DATA_DIR = Path(__file__).resolve().parent.parent / "data"   # secours : fichiers locaux

CITY_COLORS = {
    "Casablanca": "#2a6fdb",
    "Rabat": "#1a9e77",
    "Marrakech": "#e08a1e",
    "Tanger": "#7b4fc9",
}
SMALL_COMPONENT_COLOR = "#d62728"   # petits groupes (restaurants R-9xx hors référentiel)

st.set_page_config(page_title="FastFood.ma - Tableau de bord", page_icon="🍔", layout="wide")


# --------------------------------------------------------------------------
# Lecture des données
# --------------------------------------------------------------------------
def s3_filesystem():
    return pafs.S3FileSystem(
        endpoint_override=MINIO_ENDPOINT,
        scheme="http",
        access_key=MINIO_USER,
        secret_key=MINIO_PASSWORD,
        region="us-east-1",
    )


@st.cache_data(show_spinner="Lecture de silver/orders_history dans MinIO…")
def load_silver_minio() -> pd.DataFrame:
    dataset = ds.dataset(SILVER_HISTORY, filesystem=s3_filesystem(),
                         format="parquet", partitioning="hive")
    df = dataset.to_table().to_pandas()
    df["city"] = df["city"].astype(str)
    return df


@st.cache_data(show_spinner="Lecture des fichiers locaux data/…")
def load_silver_local() -> pd.DataFrame:
    """Même traitement que le notebook 03 (dédoublonnage + jointure référentiel)."""
    orders = pd.read_json(DATA_DIR / "orders_history.jsonl", lines=True)
    restos = pd.read_json(DATA_DIR / "restaurants.json", lines=True)
    orders = orders.drop_duplicates(["order_id", "status"])
    return orders.merge(restos[["restaurant_id", "name", "category"]],
                        on="restaurant_id", how="left")


def load_silver(source: str) -> pd.DataFrame:
    return load_silver_minio() if source == "MinIO" else load_silver_local()


def _gold_with_deltalake():
    """Lecture avec la bibliothèque deltalake (delta-rs)."""
    from deltalake import DeltaTable
    storage = {
        "AWS_ENDPOINT_URL": f"http://{MINIO_ENDPOINT}",
        "AWS_ACCESS_KEY_ID": MINIO_USER,
        "AWS_SECRET_ACCESS_KEY": MINIO_PASSWORD,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }
    dt = DeltaTable(GOLD_PATH, storage_options=storage)
    return dt.to_pandas(), pd.DataFrame(dt.history()), dt.version()


def _gold_with_pyarrow():
    """Secours : relit le journal Delta (_delta_log) avec pyarrow, comme le ferait Spark :
    dernier checkpoint Parquet + commits JSON suivants -> liste des fichiers actifs."""
    import json
    import pyarrow.parquet as pq

    fs = s3_filesystem()
    log_dir = f"{GOLD_PATH[len('s3://'):]}/_delta_log"
    files = fs.get_file_info(pafs.FileSelector(log_dir))
    names = sorted(f.base_name for f in files if f.is_file)
    commits = sorted(int(n[:20]) for n in names if n.endswith(".json") and n[:20].isdigit())
    if not commits:
        raise FileNotFoundError(f"Aucun commit dans {log_dir}")
    version = commits[-1]

    active, start = set(), 0
    checkpoints = sorted({int(n[:20]) for n in names if ".checkpoint" in n and n.endswith(".parquet")})
    if checkpoints:
        cp = checkpoints[-1]
        for n in names:
            if n.startswith(f"{cp:020d}.checkpoint") and n.endswith(".parquet"):
                t = pq.read_table(f"{log_dir}/{n}", filesystem=fs, columns=["add"]).to_pylist()
                active |= {row["add"]["path"] for row in t if row["add"]}
        start = cp + 1

    infos = []
    for v in commits:
        if v < start and v < version - 9:
            continue
        with fs.open_input_stream(f"{log_dir}/{v:020d}.json") as f:
            for line in f.read().decode("utf-8").splitlines():
                if not line.strip():
                    continue
                action = json.loads(line)
                if v >= start and "add" in action:
                    active.add(action["add"]["path"])
                elif v >= start and "remove" in action:
                    active.discard(action["remove"]["path"])
                elif "commitInfo" in action and v >= version - 9:
                    ci = action["commitInfo"]
                    infos.append({"version": v, "timestamp": ci.get("timestamp"),
                                  "operation": ci.get("operation"),
                                  "operationMetrics": ci.get("operationMetrics")})

    from urllib.parse import unquote
    table_dir = GOLD_PATH[len("s3://"):]
    paths = [f"{table_dir}/{unquote(p)}" for p in sorted(active)]
    gold = ds.dataset(paths, filesystem=fs, format="parquet").to_table().to_pandas() \
        if paths else pd.DataFrame()
    history = pd.DataFrame(infos).sort_values("version", ascending=False)
    return gold, history, version


@st.cache_data(ttl=60, show_spinner="Lecture de la table Gold (Delta Lake)…")
def load_gold():
    try:
        gold, history, version = _gold_with_deltalake()
        reader = "deltalake"
    except Exception:
        # Sous Windows, le client HTTP de deltalake échoue parfois avec MinIO
        # ("invalid HTTP version parsed") : on relit alors le journal Delta avec pyarrow.
        gold, history, version = _gold_with_pyarrow()
        reader = "pyarrow (journal Delta)"
    return gold, history, version, datetime.now(), reader


# --------------------------------------------------------------------------
# Graphe clients -> restaurants (même construction que le notebook 04)
# --------------------------------------------------------------------------
def pagerank_graphx(g: nx.DiGraph, reset: float = 0.15, max_iter: int = 10) -> dict:
    out_deg = dict(g.out_degree())
    ranks = {v: 1.0 for v in g}
    for _ in range(max_iter):
        contrib = {v: 0.0 for v in g}
        for u, v in g.edges():
            contrib[v] += ranks[u] / out_deg[u]
        ranks = {v: reset + (1 - reset) * contrib[v] for v in g}
    total = sum(ranks.values())
    n = g.number_of_nodes()
    return {v: r * n / total for v, r in ranks.items()}


BIG_THRESHOLD = 50   # composante de moins de 50 sommets = « petit groupe »


@st.cache_data(show_spinner="Calcul du PageRank et des composantes…")
def graph_data(source: str):
    """Calculé une seule fois par source (cache) : arêtes, PageRank, composantes, tables."""
    silver = load_silver(source)
    delivered = silver[silver["status"] == "DELIVERED"]
    edges = (delivered.groupby(["customer_id", "restaurant_id"])
             .agg(nb_commandes=("order_id", "count"), montant_total=("amount_mad", "sum"))
             .reset_index())
    g = nx.DiGraph()
    g.add_edges_from(zip(edges["customer_id"], edges["restaurant_id"]))

    # PageRank statique comme GraphFrames/GraphX : resetProbability 0.15, 10 itérations,
    # rang initial 1.0, puis normalisation (somme des rangs = nombre de sommets).
    pr = pagerank_graphx(g, reset=0.15, max_iter=10)

    # Composantes connexes (sens des arêtes ignoré, comme connectedComponents)
    comp_of, sizes, members = {}, {}, {}
    for i, nodes in enumerate(sorted(nx.weakly_connected_components(g), key=len, reverse=True)):
        for node in nodes:
            comp_of[node] = i
        sizes[i] = len(nodes)
        members[i] = nodes

    restos = (delivered.groupby("restaurant_id")
              .agg(name=("name", "first"), category=("category", "first"),
                   city=("city", "first"), livraisons=("order_id", "count"),
                   clients=("customer_id", "nunique"))
              .reset_index())
    restos["name"] = restos["name"].fillna("(hors référentiel)")
    restos["pagerank"] = restos["restaurant_id"].map(pr).round(3)
    restos["composante"] = restos["restaurant_id"].map(comp_of)
    restos["groupe"] = restos["composante"].map(
        lambda c: "petit groupe" if sizes[c] < BIG_THRESHOLD else "ville")

    city_of_resto = dict(zip(restos["restaurant_id"], restos["city"]))
    comp_rows = []
    for cid, size in sorted(sizes.items(), key=lambda kv: -kv[1]):
        r_ids = sorted(m for m in members[cid] if m in city_of_resto)
        comp_rows.append({"Composante": cid, "Taille": size,
                          "Villes": ", ".join(sorted({city_of_resto[r] for r in r_ids})),
                          "Restaurants": ", ".join(r_ids) if size < BIG_THRESHOLD
                          else f"{len(r_ids)} restaurants"})
    client_comp_small = {n for n, c in comp_of.items() if sizes[c] < BIG_THRESHOLD}
    stats = {"sommets": g.number_of_nodes(), "aretes": len(edges),
             "composantes": len(sizes),
             "petits": sum(1 for s in sizes.values() if s < BIG_THRESHOLD)}
    return edges, restos, pd.DataFrame(comp_rows), client_comp_small, stats


@st.cache_data(show_spinner="Dessin du graphe…")
def city_graph_figure(source: str, city: str, max_clients: int):
    """Figure Plotly du graphe d'une ville. Positions calculées en Python (une fois, en cache),
    le navigateur n'a plus de simulation physique à faire : l'affichage est immédiat."""
    import numpy as np
    import plotly.graph_objects as go

    edges, restos, _, small_nodes, _ = graph_data(source)
    restos_city = restos[restos["city"] == city].set_index("restaurant_id")
    city_edges = edges[edges["restaurant_id"].isin(restos_city.index)]

    per_client = city_edges.groupby("customer_id")["nb_commandes"].sum()
    keep = set(per_client.sort_values(ascending=False).head(max_clients).index)
    keep |= {c for c in per_client.index if c in small_nodes}   # clients des petits groupes
    city_edges = city_edges[city_edges["customer_id"].isin(keep)]

    # Disposition (calculée en Python, sans simulation dans le navigateur) :
    #  - restaurants de la grande composante de la ville sur un cercle, groupés par catégorie ;
    #  - restaurants des petits groupes (rouge) sur un cercle extérieur ;
    #  - client fidèle à un seul restaurant : juste à l'extérieur de ce restaurant ;
    #  - client de plusieurs restaurants : au barycentre de ses restaurants (à l'intérieur).
    main = restos_city[restos_city["groupe"] == "ville"].sort_values(["category", "pagerank"])
    small = restos_city[restos_city["groupe"] != "ville"].sort_values("composante")
    pos = {}
    for i, r in enumerate(main.index):
        a_ = 2 * np.pi * i / max(len(main), 1)
        pos[r] = np.array([np.cos(a_), np.sin(a_)])
    for i, r in enumerate(small.index):
        a_ = 2 * np.pi * (i + 0.5) / max(len(small), 1)
        pos[r] = 1.7 * np.array([np.cos(a_), np.sin(a_)])

    rng = np.random.default_rng(0)
    grouped = city_edges.groupby("customer_id")["restaurant_id"].apply(list)
    cpos = {}
    for cid, rlist in grouped.items():
        if len(rlist) == 1:
            p_ = pos[rlist[0]]
            ang = np.arctan2(p_[1], p_[0]) + rng.normal(0, 0.05)
            rad = np.linalg.norm(p_) + 0.12 + abs(rng.normal(0, 0.05))
            cpos[cid] = np.array([rad * np.cos(ang), rad * np.sin(ang)])
        else:
            cpos[cid] = np.mean([pos[r] for r in rlist], axis=0) * 0.9 + rng.normal(0, 0.02, 2)

    ex, ey = [], []
    for c, r in zip(city_edges["customer_id"], city_edges["restaurant_id"]):
        ex += [cpos[c][0], pos[r][0], None]
        ey += [cpos[c][1], pos[r][1], None]

    clients = list(cpos)
    c_color = [SMALL_COMPONENT_COLOR if c in small_nodes else "#b8b8b8" for c in clients]

    pr_vals = restos_city["pagerank"]
    pr_min, pr_max = pr_vals.min(), pr_vals.max()
    r_ids = list(restos_city.index)
    r_size = [14 + 30 * (restos_city.at[r, "pagerank"] - pr_min) / ((pr_max - pr_min) or 1)
              for r in r_ids]
    r_color = [SMALL_COMPONENT_COLOR if restos_city.at[r, "groupe"] == "petit groupe"
               else CITY_COLORS.get(city, "#555") for r in r_ids]
    r_hover = [f"<b>{r}</b> - {restos_city.at[r, 'name']}<br>"
               f"Catégorie : {restos_city.at[r, 'category']}<br>"
               f"PageRank : {restos_city.at[r, 'pagerank']:.3f}<br>"
               f"Livraisons : {restos_city.at[r, 'livraisons']} · "
               f"clients : {restos_city.at[r, 'clients']}<br>"
               f"Composante : {restos_city.at[r, 'composante']}" for r in r_ids]

    fig = go.Figure()
    fig.add_trace(go.Scattergl(x=ex, y=ey, mode="lines", hoverinfo="skip",
                               line=dict(color="rgba(150,150,150,0.25)", width=0.6),
                               name="commandes"))
    fig.add_trace(go.Scattergl(x=[cpos[c][0] for c in clients], y=[cpos[c][1] for c in clients],
                               mode="markers", marker=dict(size=4, color=c_color),
                               text=[f"Client {c}" for c in clients], hoverinfo="text",
                               name="clients"))
    fig.add_trace(go.Scatter(x=[pos[r][0] for r in r_ids], y=[pos[r][1] for r in r_ids],
                             mode="markers+text", text=r_ids, textposition="top center",
                             textfont=dict(size=9),
                             marker=dict(size=r_size, color=r_color,
                                         line=dict(color="white", width=1)),
                             hovertext=r_hover, hoverinfo="text", name="restaurants"))
    fig.update_layout(height=650, showlegend=False, plot_bgcolor="white",
                      margin=dict(l=10, r=10, t=10, b=10), dragmode="pan",
                      xaxis=dict(visible=False),
                      yaxis=dict(visible=False, scaleanchor="x", scaleratio=1))
    return fig, len(clients), len(city_edges)


# --------------------------------------------------------------------------
# Interface
# --------------------------------------------------------------------------
st.title("🍔 FastFood.ma - Tableau de bord Big Data")
st.caption("Résultats Spark lus dans le Data Lake MinIO (bronze → silver → gold). "
           "Aucun recalcul Spark : la page lit les tables produites par les notebooks.")

with st.sidebar:
    st.header("Source des données")
    source = st.radio("Historique (jalon 1)", ["MinIO", "Fichiers locaux data/"],
                      help="« Fichiers locaux » sert de secours si MinIO n'est pas démarré : "
                           "même traitement que le notebook 03, à partir de data/.")
    st.markdown(f"MinIO : `{MINIO_ENDPOINT}` · bucket `{BUCKET}`")
    st.markdown("Console MinIO : http://localhost:9001")

tab_batch, tab_graph, tab_stream = st.tabs(
    ["📊 Batch (jalon 1)", "🕸️ Graphe clients ↔ restaurants", "⚡ Streaming (jalon 2)"])

silver, silver_error = None, None
try:
    silver = load_silver(source)
except Exception as exc:   # MinIO arrêté, chemin absent…
    silver_error = exc

# ---------------------------- Onglet Batch --------------------------------
with tab_batch:
    if silver is None:
        st.error(f"Impossible de lire l'historique : {silver_error}")
        st.info("Vérifiez que `docker compose up -d` tourne et que le notebook 03 a écrit "
                "`silver/orders_history`, ou choisissez « Fichiers locaux » dans la barre latérale.")
    else:
        delivered = silver[silver["status"] == "DELIVERED"]
        nb_orders = silver["order_id"].nunique()
        ca_total = delivered["amount_mad"].sum()
        annul = silver[silver["status"] == "CANCELLED"]["order_id"].nunique()

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Commandes", f"{nb_orders:,}".replace(",", " "))
        c2.metric("Commandes livrées", f"{len(delivered):,}".replace(",", " "))
        c3.metric("Chiffre d'affaires", f"{ca_total:,.0f} MAD".replace(",", " "))
        c4.metric("Taux d'annulation", f"{100 * annul / max(nb_orders, 1):.1f} %")

        ca_city = (delivered.groupby("city")
                   .agg(ca_mad=("amount_mad", "sum"), nb=("order_id", "count"),
                        panier_moyen=("amount_mad", "mean"))
                   .round(2).sort_values("ca_mad", ascending=False).reset_index())

        left, right = st.columns(2)
        with left:
            st.subheader("Chiffre d'affaires par ville")
            fig = px.bar(ca_city, x="city", y="ca_mad", color="city",
                         color_discrete_map=CITY_COLORS, text_auto=".3s",
                         labels={"city": "Ville", "ca_mad": "CA (MAD)"})
            fig.update_layout(showlegend=False, height=380)
            st.plotly_chart(fig)
        with right:
            st.subheader("Panier moyen par ville")
            fig = px.bar(ca_city, x="city", y="panier_moyen", color="city",
                         color_discrete_map=CITY_COLORS, text_auto=".1f",
                         labels={"city": "Ville", "panier_moyen": "Panier moyen (MAD)"})
            fig.update_layout(showlegend=False, height=380)
            st.plotly_chart(fig)

        st.dataframe(ca_city.rename(columns={"city": "Ville", "ca_mad": "CA (MAD)",
                                             "nb": "Livraisons", "panier_moyen": "Panier moyen"}),
                     hide_index=True)

        left, right = st.columns(2)
        with left:
            st.subheader("Top 10 restaurants (CA)")
            top = (delivered.groupby(["restaurant_id", "name", "city"], dropna=False)
                   .agg(ca_mad=("amount_mad", "sum"), livraisons=("order_id", "count"))
                   .round(2).sort_values("ca_mad", ascending=False).head(10).reset_index())
            top["name"] = top["name"].fillna("(hors référentiel)")
            fig = px.bar(top.iloc[::-1], x="ca_mad", y="name", color="city", orientation="h",
                         color_discrete_map=CITY_COLORS,
                         labels={"ca_mad": "CA (MAD)", "name": "", "city": "Ville"})
            fig.update_layout(height=420)
            st.plotly_chart(fig)
        with right:
            st.subheader("CA par catégorie et par ville")
            cat = (delivered.assign(category=delivered["category"].fillna("hors référentiel"))
                   .groupby(["category", "city"])["amount_mad"].sum().round(2).reset_index())
            fig = px.bar(cat, x="category", y="amount_mad", color="city",
                         color_discrete_map=CITY_COLORS, barmode="stack",
                         labels={"category": "Catégorie", "amount_mad": "CA (MAD)",
                                 "city": "Ville"})
            fig.update_layout(height=420)
            st.plotly_chart(fig)

# ---------------------------- Onglet Graphe -------------------------------
with tab_graph:
    try:
        if silver is None:
            st.error("Historique indisponible (voir l'onglet Batch).")
        else:
            edges, restos, comp_table, _, stats = graph_data(source)
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Sommets", f"{stats['sommets']:,}".replace(",", " "))
            c2.metric("Arêtes (client → restaurant)", f"{stats['aretes']:,}".replace(",", " "))
            c3.metric("Composantes connexes", stats["composantes"])
            c4.metric("Petits groupes (en rouge)", stats["petits"])

            cities = sorted(restos["city"].unique())
            col_a, col_b = st.columns([1, 2])
            with col_a:
                city = st.selectbox("Ville", cities)
            with col_b:
                max_clients = st.select_slider(
                    "Nombre de clients affichés (les plus actifs)",
                    options=[100, 200, 300, 500, 1000, 2000], value=300,
                    help="PageRank et composantes sont calculés sur le graphe entier ; "
                         "on n'affiche que les clients les plus actifs pour rester lisible.")

            st.caption("Taille d'un restaurant = PageRank · bleu/vert/orange/violet = composante "
                       "de la ville · rouge = petits groupes R-9xx · petits points = clients. "
                       "Molette pour zoomer, glisser pour se déplacer, survol pour le détail.")
            fig, n_cli, n_edg = city_graph_figure(source, city, max_clients)
            st.plotly_chart(fig, config={"scrollZoom": True})
            st.caption(f"{n_cli} clients et {n_edg} arêtes affichés pour {city}.")

            left, right = st.columns(2)
            with left:
                st.subheader("PageRank face aux livraisons")
                fig = px.scatter(restos, x="livraisons", y="pagerank", color="city",
                                 symbol="groupe", hover_data=["restaurant_id", "name", "clients"],
                                 color_discrete_map=CITY_COLORS,
                                 labels={"livraisons": "Commandes livrées",
                                         "pagerank": "PageRank", "city": "Ville"})
                fig.update_layout(height=420)
                st.plotly_chart(fig)
            with right:
                st.subheader("Top 10 PageRank")
                top_pr = restos.sort_values("pagerank", ascending=False).head(10)
                st.dataframe(top_pr[["restaurant_id", "name", "city", "pagerank",
                                     "livraisons", "clients"]]
                             .rename(columns={"restaurant_id": "Id", "name": "Nom",
                                              "city": "Ville", "pagerank": "PageRank",
                                              "livraisons": "Livraisons",
                                              "clients": "Clients distincts"}),
                             hide_index=True)
                st.subheader("Composantes connexes")
                st.dataframe(comp_table, hide_index=True)
    except Exception as exc:
        st.error(f"Erreur dans l'onglet Graphe : {exc}")

# ---------------------------- Onglet Streaming ----------------------------
with tab_stream:
    st.subheader("Couche Gold : KPI par ville et par fenêtre de 10 minutes")
    st.caption(f"Table Delta `{GOLD_PATH}` mise à jour par MERGE (notebook 06). "
               "Laissez le producteur Kafka et le notebook 06 tourner, puis cliquez sur Rafraîchir.")
    if st.button("🔄 Rafraîchir"):
        load_gold.clear()
    try:
        gold, history, version, read_at, reader = load_gold()
    except Exception as exc:
        st.error(f"Impossible de lire la table Gold : {exc}")
        st.info("La table Gold n'existe qu'après l'exécution du notebook 06 (jalon 2) "
                "avec le producteur en mode Kafka.")
    else:
        gold = gold.sort_values(["window_start", "city"])
        st.caption(f"Version Delta {version} · lue à {read_at:%H:%M:%S} · lecteur : {reader}")
        if gold.empty:
            st.warning("La table Gold est vide pour l'instant.")
        else:
            last = gold["window_start"].max()
            last_rows = gold[gold["window_start"] == last]
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Fenêtres de 10 min", gold["window_start"].nunique())
            c2.metric("Commandes (toutes fenêtres)", int(gold["nb_commandes"].sum()))
            c3.metric("CA livré (toutes fenêtres)", f"{gold['ca_mad'].fillna(0).sum():,.0f} MAD"
                      .replace(",", " "))
            c4.metric(f"Commandes, fenêtre {pd.Timestamp(last):%H:%M}",
                      int(last_rows["nb_commandes"].sum()))

            left, right = st.columns(2)
            with left:
                fig = px.line(gold, x="window_start", y="nb_commandes", color="city",
                              markers=True, color_discrete_map=CITY_COLORS,
                              labels={"window_start": "Début de fenêtre",
                                      "nb_commandes": "Commandes créées", "city": "Ville"},
                              title="Commandes par fenêtre de 10 min")
                st.plotly_chart(fig)
            with right:
                fig = px.bar(gold.fillna({"ca_mad": 0}), x="window_start", y="ca_mad",
                             color="city", color_discrete_map=CITY_COLORS,
                             labels={"window_start": "Début de fenêtre",
                                     "ca_mad": "CA livré (MAD)", "city": "Ville"},
                             title="CA livré par fenêtre de 10 min")
                st.plotly_chart(fig)

            st.dataframe(gold.sort_values(["window_start", "city"], ascending=[False, True]),
                         hide_index=True)

        with st.expander("Historique Delta (DESCRIBE HISTORY)"):
            cols = [c for c in ["version", "timestamp", "operation", "operationMetrics"]
                    if c in history.columns]
            hist = history[cols].copy()
            if "timestamp" in hist:
                hist["timestamp"] = pd.to_datetime(hist["timestamp"], unit="ms")
            if "operationMetrics" in hist:
                hist["operationMetrics"] = hist["operationMetrics"].astype(str)
            st.dataframe(hist, hide_index=True)
