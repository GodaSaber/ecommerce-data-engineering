import os
import logging

from config import spark



BASE_PATH = "/app/dataset"
BRONZE_PATH = "Ingestion/bronze"

TABLES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}



logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filename="pipeline.log",
    filemode="a",
)

logger = logging.getLogger(__name__)




def extract_data(file_name):

    file_path = os.path.join(BASE_PATH, file_name)

    df = spark.read.option("header", True).option("inferSchema", True).csv(file_path)

    return df



def load_to_bronze(df, table_name):

    output_path = os.path.join(BRONZE_PATH, table_name)

    (df.write.mode("overwrite").parquet(output_path))

    logger.info(f"{table_name} loaded successfully")




def main():

    try:

        logger.info("Starting Bronze Ingestion")

        for table_name, file_name in TABLES.items():

            logger.info(f"Processing {table_name}")

            # Extract
            df = extract_data(file_name)

            # Load
            load_to_bronze(df, table_name)

        logger.info("Bronze Ingestion completed successfully")

    except Exception:

        logger.exception("Bronze Ingestion failed")

        raise

    finally:

        spark.stop()

        logger.info("Spark session stopped")



if __name__ == "__main__":
    main()
