
import logging

from config import spark

from pyspark.sql.functions import (
    col,
    sum,
    count,
    avg,
    max,
    min
)

SILVER_PATH = "Ingestion/silver"

JDBC_URL = "jdbc:postgresql://postgres:5432/warehouse"

JDBC_PROPERTIES = {
    "user": "spark",
    "password": "spark",
    "driver": "org.postgresql.Driver"
}


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    filename="gold_pipeline.log",
    filemode="a"
)

logger = logging.getLogger(__name__)


def read_silver(table_name):

    path = f"{SILVER_PATH}/{table_name}"

    logger.info(f"Reading {table_name} from Silver")

    return spark.read.parquet(path)



def load_to_warehouse(df, table_name):

    logger.info(f"Loading {table_name} into PostgreSQL")

    (
        df.write
        .mode("overwrite")
        .jdbc(
            JDBC_URL,
            table=table_name,
            properties=JDBC_PROPERTIES
        )
    )

    logger.info(f"{table_name} loaded successfully")

    print(f"Loaded {table_name} into Data Warehouse")

def build_dim_customers():

    customers = read_silver("customers")

    dim_customers = customers.select(
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state"
    )

    load_to_warehouse(dim_customers, "dim_customers")


def build_dim_products():

    products = read_silver("products")

    dim_products = products.select(
        "product_id",
        "product_category_name",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    )

    load_to_warehouse(dim_products, "dim_products")


def build_dim_sellers():

    sellers = read_silver("sellers")

    dim_sellers = sellers.select(
        "seller_id",
        "seller_city",
        "seller_state"
    )

    load_to_warehouse(dim_sellers, "dim_sellers")


def build_dim_geolocation():

    geolocation = read_silver("geolocation")

    dim_geolocation = geolocation.select(
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state"
    )

    load_to_warehouse(dim_geolocation, "dim_geolocation")


def build_dim_product_categories():

    categories = read_silver("product_category_name_translation")

    dim_categories = categories.select(
        "product_category_name",
        "product_category_name_english"
    )

    load_to_warehouse(dim_categories, "dim_product_categories")



def build_fact_orders():

    orders = read_silver("orders")

    fact_orders = orders.select(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    )

    load_to_warehouse(fact_orders, "fact_orders")


def build_fact_order_items():

    orders = read_silver("orders")

    order_items = read_silver("order_items")

    fact_order_items = (
        order_items
        .join(
            orders.select(
                "order_id",
                "customer_id",
                "order_purchase_timestamp"
            ),
            on="order_id",
            how="inner"
        )
        .groupBy(
            "order_id",
            "order_item_id",
            "customer_id",
            "product_id",
            "seller_id",
            "order_purchase_timestamp"
        )
        .agg(
            sum("price").alias("item_price"),
            sum("freight_value").alias("freight_value")
        )
    )

    load_to_warehouse(
        fact_order_items,
        "fact_order_items"
    )


def build_fact_order_payments():

    payments = read_silver("order_payments")

    fact_payments = (
        payments
        .groupBy(
            "order_id",
            "payment_type"
        )
        .agg(
            sum("payment_value").alias("total_payment"),
            count("payment_sequential").alias("payment_count"),
            max("payment_installments").alias("max_installments")
        )
    )

    load_to_warehouse(
        fact_payments,
        "fact_order_payments"
    )


def build_fact_order_reviews():

    reviews = read_silver("order_reviews")

    fact_reviews = reviews.select(
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp"
    )

    load_to_warehouse(
        fact_reviews,
        "fact_order_reviews"
    )
def main():

    try:

        logger.info("Starting Gold Pipeline")

        # Dimensions

        build_dim_customers()

        build_dim_products()

        build_dim_sellers()

        build_dim_geolocation()

        build_dim_product_categories()

        # Facts

        build_fact_orders()

        build_fact_order_items()

        build_fact_order_payments()

        build_fact_order_reviews()

        logger.info("Gold Pipeline Completed Successfully")

        print("Gold Pipeline Completed Successfully")

    except Exception:

        logger.exception("Gold Pipeline Failed")

        raise

    finally:

        spark.stop()

        logger.info("Spark Session Stopped")

if __name__ == "__main__":

    main()
