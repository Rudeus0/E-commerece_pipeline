from src.utils import get_logger

logger = get_logger("validation")

REQUIRED_COLUMNS = {
    "olist_orders_dataset": [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
    ],
    "olist_customers_dataset": [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ],
    "olist_order_items_dataset": [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ],
    "olist_order_payments_dataset": [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ],
    "olist_order_reviews_dataset": [
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "review_answer_timestamp",
    ],
    "olist_products_dataset": ["product_id", "product_category_name"],
    "olist_sellers_dataset": ["seller_id"],
    "product_category_name_translation": [
        "product_category_name",
        "product_category_name_english",
    ],
}

UNIQUE_KEYS = {
    "olist_orders_dataset": ["order_id"],
    "olist_customers_dataset": ["customer_id"],
    "olist_order_items_dataset": ["order_id", "order_item_id"],
    "olist_order_payments_dataset": ["order_id", "payment_sequential"],
    "olist_products_dataset": ["product_id"],
    "olist_sellers_dataset": ["seller_id"],
    "product_category_name_translation": ["product_category_name"],
}


def validate_inputs(ecom: dict) -> None:
    problems = []
    for name, cols in REQUIRED_COLUMNS.items():
        if name not in ecom:
            problems.append(f"missing table: {name}")
            continue
        missing = [c for c in cols if c not in ecom[name].columns]
        if missing:
            problems.append(f"{name}: missing columns {missing}")
    for name, key in UNIQUE_KEYS.items():
        if name in ecom and all(c in ecom[name].columns for c in key):
            dups = ecom[name].duplicated(subset=key).sum()
            if dups:
                problems.append(f"{name}: {dups} duplicate keys on {key}")
    if problems:
        raise ValueError("Input validation failed:\n- " + "\n- ".join(problems))
    logger.info("Input validation passed")
