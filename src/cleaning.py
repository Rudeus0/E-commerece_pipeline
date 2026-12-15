import pandas as pd
from src.config import RAW_DATA, PROCESSED_DATA
from src.utils import get_logger

logger = get_logger("cleaning")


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
            total_payment=("payment_value", "sum"),
            max_installments=("payment_installments", "max"),
        )
        .reset_index()
    )


def aggregate_items(items: pd.DataFrame) -> pd.DataFrame:
    return (
        items.groupby("order_id")
        .agg(
            n_items=("order_item_id", "count"),
            item_price=("price", "sum"),
            item_freight=("freight_value", "sum"),
        )
        .reset_index()
    )


def aggregate_reviews(reviews: pd.DataFrame) -> pd.DataFrame:
    for col in ["review_creation_date", "review_answe_timestamp"]:
        reviews[col] = pd.to_datetime(reviews[col])
    return reviews.sort_values(
        ["order_id", "review_creation_date", "review_answe_timestamp"]
    ).drop_duplicates("order_id", keep="last")[
        "order_id", "review_creation_date", "review_answe_timestamp"
    ]


def clean_data(ecom: pd.DataFrame) -> pd.DataFrame:

    logger.info(f"Shape before cleaning: {ecom.shape}")

    ecom_cl = ecom.copy()

    ecom_cl = ecom_cl.drop_duplicates()  # drop duplicates

    ecom_cl = ecom_cl.dropna(subset=["order_id"])  # drop rows where order_id is null

    date_cols = [
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    for col in date_cols:
        ecom_cl[col] = pd.to_datetime(ecom_cl[col])

    logger.info(f"Shape after cleaning: {ecom.shape}")

    return ecom_cl


def run_pipeline() -> pd.DataFrame:
    ecom = load_datasets()
    ecom_mer = merge_datasets(ecom)
    ecom_r = clean_data(ecom_mer)

    # export to processed folder
    out_path = PROCESSED_DATA / "olist_master.csv"
    ecom_r.to_csv(out_path, index=False)

    logger.info(f"Pipeline complete. saved to {out_path}")

    return ecom_r
