import logging
from config import spark
from pyspark.sql.functions import col, to_timestamp


BRONZE_PATH = "Ingestion/bronze"
SILVER_PATH = "Ingestion/silver"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filename="silver_pipeline.log",
    filemode="a",
)

logger = logging.getLogger(__name__)


def read_bronze(table_name):

    path = f"{BRONZE_PATH}/{table_name}"

    logger.info(f"Reading {table_name} from Bronze")

    return spark.read.parquet(path)



def transform_customers(df):

    return df.dropDuplicates(["customer_id"]).filter(
        col("customer_unique_id").isNotNull()
    )



def transform_geolocation(df):

    return df.dropDuplicates().filter(col("geolocation_zip_code_prefix").isNotNull())



def transform_order_items(df):

    return (
        df.dropDuplicates(["order_id", "order_item_id"])
        .filter(
            col("order_id").isNotNull()
            & col("order_item_id").isNotNull()
            & col("product_id").isNotNull()
            & col("seller_id").isNotNull()
        )
        .withColumn("shipping_limit_date", to_timestamp(col("shipping_limit_date")))
    )



def transform_order_payments(df):

    return df.dropDuplicates(["order_id", "payment_sequential"]).filter(
        col("order_id").isNotNull() & col("payment_sequential").isNotNull()
    )

def transform_order_reviews(df):

    df = df.dropDuplicates(["review_id", "order_id"]).filter(
        col("review_id").isNotNull() & col("order_id").isNotNull()
    )

    date_columns = ["review_creation_date", "review_answer_timestamp"]

    for date_column in date_columns:
        df = df.withColumn(date_column, to_timestamp(col(date_column)))

    return df




def transform_orders(df):

    df = df.dropDuplicates(["order_id"]).filter(
        col("order_id").isNotNull() & col("customer_id").isNotNull()
    )

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    for date_column in date_columns:
        df = df.withColumn(date_column, to_timestamp(col(date_column)))

    return df



def transform_products(df):

    return df.dropDuplicates(["product_id"]).filter(col("product_id").isNotNull())




def transform_sellers(df):

    return df.dropDuplicates(["seller_id"]).filter(col("seller_id").isNotNull())



def transform_category_translation(df):

    return df.dropDuplicates(["product_category_name"]).filter(
        col("product_category_name").isNotNull()
    )



def load_to_silver(df, table_name):

    output_path = f"{SILVER_PATH}/{table_name}"

    df.write.mode("overwrite").parquet(output_path)

    logger.info(f"{table_name} loaded successfully into Silver")



def main():

    try:

        logger.info("Starting Silver Pipeline")

        transformations = {
            "customers": transform_customers,
            "geolocation": transform_geolocation,
            "order_items": transform_order_items,
            "order_payments": transform_order_payments,
            "order_reviews": transform_order_reviews,
            "orders": transform_orders,
            "products": transform_products,
            "sellers": transform_sellers,
            "product_category_name_translation": transform_category_translation,
        }

        for table_name, transform_function in transformations.items():

            logger.info(f"Processing {table_name}")

            # Read Bronze
            df = read_bronze(table_name)

            # Transform
            silver_df = transform_function(df)

            # Load Silver
            load_to_silver(silver_df, table_name)

            logger.info(f"{table_name} completed successfully")

        logger.info("Silver Pipeline Completed Successfully")

    except Exception:

        logger.exception("Silver Pipeline Failed")

        raise

    finally:

        spark.stop()

        logger.info("Spark Session Stopped")



if __name__ == "__main__":
    main()
