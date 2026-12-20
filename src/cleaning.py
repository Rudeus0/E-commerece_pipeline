import pandas as pd
from src.config import RAW_DATA, PROCESSED_DATA
from src.utils import get_logger
from src.validation import validate_inputs

logger = get_logger("cleaning")

ORDER_DATE_COLS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
]


def load_datasets() -> dict:

    csv_file = [
    file
    for file in RAW_DATA.glob("*.csv")
    if file.stem != "olist_geolocation_dataset"
]
    logger.info(f"loading: {len(csv_file)} dataset")
    ecom = {}
    for file in csv_file:
        ecom[file.stem] = pd.read_csv(file)
        logger.info(f"Loaded: {file.name}")
    return ecom


def safe_merge(left, right, on, validate, name):
    n = len(left)
    out = left.merge(right, on=on, how="left", validate=validate)
    if len(out) != n:
        raise ValueError(f"{name}: rows changed {n} -> {len(out)}")
    logger.info(f"{name}: {n} rows -> {len(out)} rows OK")
    return out


# one row per order, from the many-side tables
def aggregate_payments(payments: pd.DataFrame) -> pd.DataFrame:
    return (
        payments.groupby("order_id")
        .agg(
            n_payments=("payment_sequential", "count"),
            payment_total=("payment_value", "sum"),
            max_installments=("payment_installments", "max"),
        )
        .reset_index()
    )


def aggregate_items(items: pd.DataFrame) -> pd.DataFrame:
    return (
        items.groupby("order_id")
        .agg(
            n_items=("order_item_id", "count"),
            items_price=("price", "sum"),
            items_freight=("freight_value", "sum"),
        )
        .reset_index()
    )


def latest_reviews(reviews: pd.DataFrame) -> pd.DataFrame:
    reviews = reviews.copy()
    for col in ["review_creation_date", "review_answer_timestamp"]:
        reviews[col] = pd.to_datetime(reviews[col])
    return reviews.sort_values(
        ["order_id", "review_creation_date", "review_answer_timestamp"]
    ).drop_duplicates("order_id", keep="last")[
        ["order_id", "review_score", "review_creation_date"]
    ]


def build_order_table(ecom: dict) -> pd.DataFrame:
    out = safe_merge(
        ecom["olist_orders_dataset"],
        ecom["olist_customers_dataset"],
        "customer_id",
        "1:1",
        "order + customer",
    )

    out = safe_merge(
        out,
        aggregate_payments(ecom["olist_order_payments_dataset"]),
        "order_id",
        "1:1",
        " + payments (summed)",
    )

    out = safe_merge(
        out,
        aggregate_items(ecom["olist_order_items_dataset"]),
        "order_id",
        "1:1",
        " + items (summed)",
    )

    out = safe_merge(
        out,
        latest_reviews(ecom["olist_order_reviews_dataset"]),
        "order_id",
        "1:1",
        " + latest review",
    )
    # orders with no items or no payments get 0, not NaN; review_score stays NaN
    zero_cols = [
        "n_payments",
        "payment_total",
        "n_items",
        "items_price",
        "items_freight",
    ]
    out[zero_cols] = out[zero_cols].fillna(0)
    return out.astype({"n_payments": int, "n_items": int})


def build_item_table(ecom: dict) -> pd.DataFrame:
    out = safe_merge(
        ecom["olist_order_items_dataset"],
        ecom["olist_orders_dataset"],
        "order_id",
        "m:1",
        "items + orders",
    )
    out = safe_merge(
        out,
        ecom["olist_customers_dataset"],
        "customer_id",
        "m:1",
        "+ customers",
    )
    out = safe_merge(
        out,
        ecom["olist_products_dataset"],
        "product_id",
        "m:1",
        "+ products",
    )
    out = safe_merge(
        out,
        ecom["product_category_name_translation"],
        "product_category_name",
        "m:1",
        "+ category translation",
    )
    return safe_merge(
        out, ecom["olist_sellers_dataset"], "seller_id", "m:1", "+ sellers"
    )


def clean_data(df: pd.DataFrame, date_cols: list) -> pd.DataFrame:
    logger.info(f"Shape before cleaning: {df.shape}")
    out = df.drop_duplicates().copy()
    logger.info(f"Duplicate rows removed: {len(df) - len(out)}")
    for col in date_cols:
        if col in out.columns:
            out[col] = pd.to_datetime(out[col])
    logger.info(f"Shape after cleaning: {out.shape}")
    return out


def check_totals(order_tbl, item_tbl, ecom: dict) -> None:
    items = ecom["olist_order_items_dataset"]
    payments = ecom["olist_order_payments_dataset"]

    if len(order_tbl) != len(ecom["olist_orders_dataset"]):
        raise ValueError("order table row count differs from orders")
    if len(item_tbl) != len(items):
        raise ValueError("item table row count differs from items")

    money = {
        "item price (item table)": (item_tbl["price"].sum(), items["price"].sum()),
        "item price (order table)": (
            order_tbl["items_price"].sum(),
            items["price"].sum(),
        ),
        "payment total (order table)": (
            order_tbl["payment_total"].sum(),
            payments["payment_value"].sum(),
        ),
    }
    for name, (got, want) in money.items():
        if abs(got - want) > 0.01:
            raise ValueError(f"{name}: got {got:.2f}, expected {want:.2f}")
    logger.info("Totals check passed")


def quality_report(order_tbl, item_tbl):
    t = order_tbl
    diff = (t["payment_total"] - (t["items_price"] + t["items_freight"])).round(2)
    return {
        "delivered_before_purchase": int(
            (t["order_delivered_customer_date"] < t["order_purchase_timestamp"]).sum()
        ),
        "delivered_status_no_date": int(
            (
                (t["order_status"] == "delivered")
                & t["order_delivered_customer_date"].isna()
            ).sum()
        ),
        "orders_without_items": int((t["n_items"] == 0).sum()),
        "orders_without_review": int(t["review_score"].isna().sum()),
        "non_positive_item_price": int((item_tbl["price"] <= 0).sum()),
        "payment_differs_from_items_plus_freight": int(
            (
                (t["n_items"] > 0) & (diff.abs() > 0.01)
            ).sum()
        ),
    }


def run_pipeline():
    ecom = load_datasets()
    validate_inputs(ecom)

    order_tbl = clean_data(build_order_table(ecom), ORDER_DATE_COLS)
    item_tbl = clean_data(
        build_item_table(ecom), ORDER_DATE_COLS + ["shipping_limit_date"]
    )
    check_totals(order_tbl, item_tbl, ecom)

    report = quality_report(order_tbl, item_tbl)

    for check, count in report.items():
        logger.info("%s: %s", check, count)

    PROCESSED_DATA.mkdir(parents=True, exist_ok=True)
    order_tbl.to_csv(PROCESSED_DATA / "orders_table.csv", index=False)
    item_tbl.to_csv(PROCESSED_DATA / "items_table.csv", index=False)
    logger.info("Pipeline complete: orders_table.csv and items_table.csv saved")
    return order_tbl, item_tbl
