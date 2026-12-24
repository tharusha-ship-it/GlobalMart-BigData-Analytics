"""GlobalMart product dashboard.

Reads Cosmos DB when COSMOS_ENDPOINT and COSMOS_KEY are in .env. Otherwise it
reads the exported Gold file, so it still works after the cloud is deleted.
"""
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

GOLD_FILE = Path(__file__).resolve().parent / "data" / "gold_products.parquet"
COLUMNS = ["product_id", "category", "primary_metric",
           "secondary_metric", "target_label"]


@st.cache_data(ttl=300)
def load_products():
    """Return the products and where they came from. Cached for 5 minutes."""
    endpoint = os.environ.get("COSMOS_ENDPOINT")
    key = os.environ.get("COSMOS_KEY")
    if endpoint and key:
        from azure.cosmos import CosmosClient
        container = (
            CosmosClient(endpoint, credential=key)
            .get_database_client(os.environ.get("COSMOS_DATABASE",
                                                "GlobalMart"))
            .get_container_client(os.environ.get("COSMOS_CONTAINER",
                                                 "Products"))
        )
        query = "SELECT " + ", ".join(f"c.{name}" for name in COLUMNS)
        rows = container.query_items(
            query + " FROM c", enable_cross_partition_query=True)
        return pd.DataFrame(list(rows), columns=COLUMNS), "Azure Cosmos DB"
    return pd.read_parquet(GOLD_FILE, columns=COLUMNS), "Gold export (Parquet)"


def main():
    st.set_page_config(page_title="GlobalMart products", layout="wide")
    st.title("GlobalMart product dashboard")

    try:
        products, source = load_products()
    except Exception as error:
        st.error(f"Could not load the products: {error}")
        st.stop()

    # 1. Filters
    st.sidebar.header("Filters")
    categories = ["All categories"] + sorted(products["category"].unique())
    category = st.sidebar.selectbox("Electronics category", categories)
    low, high = st.sidebar.slider(
        "Price range (source price unit)", 0, 3000, (0, 3000), step=50)

    view = products[products["primary_metric"].between(low, high)]
    if category != "All categories":
        view = view[view["category"] == category]
    st.caption(f"Data source: {source}. Prices use the source's unit; "
               "its currency is not stated.")
    if view.empty:
        st.warning("No products match these filters.")
        st.stop()

    # 2. Headline numbers
    first, second, third, fourth = st.columns(4)
    first.metric("Products", f"{len(view):,}")
    second.metric("Average price", f"{view['primary_metric'].mean():,.2f}")
    third.metric("Average satisfaction",
                 f"{view['secondary_metric'].mean():.2f} / 5")
    fourth.metric("Intend to buy", f"{view['target_label'].mean():.1%}")

    # 3. Distribution of satisfaction
    st.subheader("How satisfied are customers?")
    counts = (
        view["secondary_metric"].astype(int).value_counts()
        .reindex(range(1, 6), fill_value=0)
        .rename_axis("Satisfaction (1 to 5)")
        .reset_index(name="Number of products")
    )
    chart = px.bar(counts, x="Satisfaction (1 to 5)", y="Number of products",
                   text="Number of products")
    chart.update_traces(marker_color="#2B5C8A")
    chart.update_layout(bargap=0.15)
    st.plotly_chart(chart)

    # 4. Ten lowest-rated products
    st.subheader("10 lowest-rated products")
    lowest_score = view["secondary_metric"].min()
    tied = int((view["secondary_metric"] == lowest_score).sum())
    st.caption(f"{tied:,} products share the lowest rating of "
               f"{lowest_score:.0f}. Ties are ordered by highest price, "
               "then product ID.")
    lowest = (
        view.assign(id_number=view["product_id"].astype(int))
        .sort_values(["secondary_metric", "primary_metric", "id_number"],
                     ascending=[True, False, True])
        .head(10)
        .assign(target_label=lambda d: d["target_label"].map(
            {1: "Yes", 0: "No"}))
        .rename(columns={
            "product_id": "Product ID",
            "category": "Category",
            "secondary_metric": "Satisfaction (1 to 5)",
            "primary_metric": "Price (source unit)",
            "target_label": "Intends to buy"})
    )
    st.dataframe(
        lowest[["Product ID", "Category", "Satisfaction (1 to 5)",
                "Price (source unit)", "Intends to buy"]]
        .round({"Price (source unit)": 2}),
        hide_index=True)


main()
