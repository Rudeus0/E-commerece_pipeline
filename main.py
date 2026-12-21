from src.cleaning import run_pipeline
from src.utils import get_logger
import pandas as pd
from src.config import RAW_DATA


logger = get_logger("main")


def main() -> None:
    order_tbl, item_tbl = run_pipeline()

    print(order_tbl.loc[order_tbl["n_items"] == 0, "order_status"].value_counts())

    missing_delivery = order_tbl[
        (order_tbl["order_status"] == "delivered")
        & (order_tbl["order_delivered_customer_date"].isna())
    ]

    print(
        missing_delivery[
            [
                "order_id",
                "order_status",
                "order_purchase_timestamp",
                "order_delivered_customer_date",
            ]
        ]
    )

    t = order_tbl[order_tbl["n_items"] > 0].copy()
    t["diff"] = (t["payment_total"] - (t["items_price"] + t["items_freight"])).round(2)
    t["mismatch"] = t["diff"].abs() > 0.01
    print((t.loc[t["mismatch"], "diff"] > 0).mean())
    print(t["mismatch"].sum(), len(t))
    print(
        t[t["max_installments"].isna()][
            ["order_id", "items_price", "items_freight", "payment_total"]
        ]
    )

    t["inst"] = pd.cut(
        t["max_installments"],
        [-1, 1, 3, 6, 12, 30],
        labels=["1", "2-3", "4-6", "7-12", "13+"],
    )
    print(t.groupby("inst", observed=True)["mismatch"].agg(["sum", "count", "mean"]))

    pay = pd.read_csv(RAW_DATA / "olist_order_payments_dataset.csv")
    voucher_orders = pay.loc[pay["payment_type"] == "voucher", "order_id"].unique()
    t["has_voucher"] = t["order_id"].isin(voucher_orders)
    print(t.groupby("has_voucher")["mismatch"].agg(["sum", "count", "mean"]))


if __name__ == "__main__":
    main()
