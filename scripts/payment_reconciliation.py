"""Orders whose payment total differs from items + freight.

Run from the project root: python -m scripts.payment_reconciliation
"""

import pandas as pd

from src.cleaning import run_pipeline
from src.config import RAW_DATA

TOLERANCE = 0.01


def reconciliation_table(order_tbl: pd.DataFrame) -> pd.DataFrame:
    t = order_tbl[order_tbl["n_items"] > 0].copy()
    t["diff"] = (t["payment_total"] - (t["items_price"] + t["items_freight"])).round(2)
    t["mismatch"] = t["diff"].abs() > TOLERANCE
    return t


def rate_by_installments(t: pd.DataFrame) -> pd.DataFrame:
    groups = pd.cut(
        t["max_installments"],
        [-1, 1, 3, 6, 12, 30],
        labels=["1", "2-3", "4-6", "7-12", "13+"],
    ).rename("installments")
    return t.groupby(groups, observed=True)["mismatch"].agg(["sum", "count", "mean"])


def rate_by_voucher(t: pd.DataFrame) -> pd.DataFrame:
    pay = pd.read_csv(
        RAW_DATA / "olist_order_payments_dataset.csv",
        usecols=["order_id", "payment_type"],
    )
    voucher_orders = pay.loc[pay["payment_type"] == "voucher", "order_id"].unique()
    has_voucher = t["order_id"].isin(voucher_orders).rename("has_voucher")
    return t.groupby(has_voucher)["mismatch"].agg(["sum", "count", "mean"])


def main() -> None:
    order_tbl, _ = run_pipeline()
    t = reconciliation_table(order_tbl)
    print(f"mismatches: {t['mismatch'].sum()} of {len(t)}")
    print(
        "share with payment above items + freight:",
        round((t.loc[t["mismatch"], "diff"] > 0).mean(), 3),
    )
    print("\nitems but no payment record:")
    print(t.loc[t["n_payments"] == 0, ["order_id", "items_price", "items_freight"]])
    print("\nmismatch rate by installments:")
    print(rate_by_installments(t))
    print("\nmismatch rate by voucher use:")
    print(rate_by_voucher(t))


if __name__ == "__main__":
    main()
