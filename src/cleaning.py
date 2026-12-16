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

    csv_file = list(RAW_DATA.glob("*.csv"))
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
