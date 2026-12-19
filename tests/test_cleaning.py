import pandas as pd, pytest


@pytest.fixture
def tiny():
    return {
        "olist_orders_dataset": pd.DataFrame(
            {"order_id": ["o1", "o2"], "customer_id": ["c1", "c2"]}
        ),
        "olist_customers_dataset": pd.DataFrame(
            {"customer_id": ["c1", "c2"], "customer_unique_id": ["u1", "u2"]}
        ),
        "olist_order_items_dataset": pd.DataFrame(
            {
                "order_id": ["o1", "o1"],
                "order_item_id": [1, 2],
                "price": [50.0, 30.0],
                "freight_value": [5.0, 5.0],
            }
        ),
        "olist_order_payments_dataset": pd.DataFrame(
            {
                "order_id": ["o1", "o1"],
                "payment_sequential": [1, 2],
                "payment_value": [50.0, 40.0],
                "payment_installments": [1, 1],
            }
        ),
        "olist_order_reviews_dataset": pd.DataFrame(
            {
                "review_id": ["r1", "r2"],
                "order_id": ["o1", "o1"],
                "review_score": [1, 5],
                "review_creation_date": ["2018-01-01", "2018-01-05"],
                "review_answer_timestamp": [
                    "2018-01-02 10:00:00",
                    "2018-01-06 10:00:00",
                ],
            }
        ),
    }
