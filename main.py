from src.cleaning import run_pipeline
from src.utils import get_logger

logger = get_logger("main")


def main() -> None:
    order_tbl, item_tbl = run_pipeline()
    logger.info("Order table: %s", order_tbl.shape)
    logger.info("Item table: %s", item_tbl.shape)


if __name__ == "__main__":
    main()
