import pandas as pd, pytest
from src.cleaning import build_order_table, safe_merge, clean_data, check_totals
from src.validation import validate_inputs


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


def test_one_row_per_order(tiny):
    out = build_order_table(tiny)
    assert len(out) == 2 and out["order_id"].is_unique


def test_no_double_counting(tiny):
    out = build_order_table(tiny).set_index("order_id")
    assert out.loc["o1", "items_price"] == 80.0
    assert out.loc["o1", "payment_total"] == 90.0
    assert out.loc["o2", "n_items"] == 0


def test_latest_review_wins(tiny):
    assert build_order_table(tiny).set_index("order_id").loc["o1", "review_score"] == 5


def test_merge_rejects_duplicate_right_keys():
    with pytest.raises(pd.errors.MergeError):
        safe_merge(
            pd.DataFrame({"k": [1, 2]}),
            pd.DataFrame({"k": [1, 1], "v": [10, 20]}),
            "k",
            "m:1",
            "bad",
        )


def test_check_totals_passes_on_consistent_data(tiny):
    items = tiny["olist_order_items_dataset"]
    check_totals(build_order_table(tiny), items, tiny)  # should not raise


def test_check_totals_raises_when_a_total_is_off(tiny):
    items = tiny["olist_order_items_dataset"]
    order_tbl = build_order_table(tiny)
    order_tbl.loc[order_tbl["order_id"] == "o1", "items_price"] += 1.0
    with pytest.raises(ValueError):
        check_totals(order_tbl, items, tiny)


def test_clean_data_drops_planted_duplicate():
    df = pd.DataFrame(
        {
            "order_id": ["o1", "o1"],
            "order_purchase_timestamp": ["2018-01-01", "2018-01-01"],
        }
    )
    out = clean_data(df, ["order_purchase_timestamp"])
    assert len(out) == 1


def test_validate_inputs_raises_when_tables_missing():
    with pytest.raises(ValueError):
        validate_inputs({})
