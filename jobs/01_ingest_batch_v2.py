"""
Job 01 v2 - Ingestion Batch : CSV Olist → Apache Iceberg via REST Catalog + MinIO
Catalogue : Iceberg REST (tabulario/iceberg-rest)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, year, month, current_timestamp
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("IngestBatch")

# ─────────────────────────────────────────────
# 1. SPARK SESSION avec Iceberg REST Catalog
# ─────────────────────────────────────────────

spark = (
    SparkSession.builder
    .appName("Olist_Ingest_Batch_v2")

    # Extensions Iceberg
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")

    # Catalogue REST Iceberg
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lakehouse.type", "rest")
    .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
    .config("spark.sql.catalog.lakehouse.warehouse", "s3://lakehouse/")
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000")
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", "minioadmin")
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", "minioadmin123")

    # Config S3A pour lecture des CSV locaux (pas nécessaire mais utile)
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    # AWS SDK pour Iceberg S3FileIO
    .config("spark.sql.catalog.lakehouse.s3.region", "us-east-1")
    .config("aws.region", "us-east-1")

    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
logger.info("✅ SparkSession démarrée avec REST Catalog")

# ─────────────────────────────────────────────
# 2. CHEMINS DES CSV
# ─────────────────────────────────────────────

DATA_PATH = "/opt/spark/data/olist"

def read_csv(filename: str):
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"{DATA_PATH}/{filename}")
    )

# ─────────────────────────────────────────────
# 3. NAMESPACE
# ─────────────────────────────────────────────

spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.ecommerce")
logger.info("✅ Namespace lakehouse.ecommerce prêt")

# ─────────────────────────────────────────────
# 4. ORDERS
# ─────────────────────────────────────────────

logger.info("📦 Ingestion : orders")
orders_df = read_csv("olist_orders_dataset.csv")
orders_clean = (
    orders_df
    .withColumn("order_purchase_timestamp",      to_timestamp("order_purchase_timestamp"))
    .withColumn("order_approved_at",             to_timestamp("order_approved_at"))
    .withColumn("order_delivered_customer_date", to_timestamp("order_delivered_customer_date"))
    .withColumn("order_estimated_delivery_date", to_timestamp("order_estimated_delivery_date"))
    .withColumn("year",  year("order_purchase_timestamp"))
    .withColumn("month", month("order_purchase_timestamp"))
    .withColumn("ingested_at", current_timestamp())
)

spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.orders (
        order_id                      STRING,
        customer_id                   STRING,
        order_status                  STRING,
        order_purchase_timestamp      TIMESTAMP,
        order_approved_at             TIMESTAMP,
        order_delivered_customer_date TIMESTAMP,
        order_estimated_delivery_date TIMESTAMP,
        year                          INT,
        month                         INT,
        ingested_at                   TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (year, month)
    TBLPROPERTIES ('write.format.default' = 'parquet')
""")

orders_clean.writeTo("lakehouse.ecommerce.orders").createOrReplace()
logger.info(f"  → {orders_clean.count():,} lignes ingérées dans orders")

# ─────────────────────────────────────────────
# 5. CUSTOMERS
# ─────────────────────────────────────────────

logger.info("📦 Ingestion : customers")
customers_df = read_csv("olist_customers_dataset.csv").withColumn("ingested_at", current_timestamp())

spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.customers (
        customer_id              STRING,
        customer_unique_id       STRING,
        customer_zip_code_prefix STRING,
        customer_city            STRING,
        customer_state           STRING,
        ingested_at              TIMESTAMP
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
""")

customers_df.writeTo("lakehouse.ecommerce.customers").createOrReplace()
logger.info(f"  → {customers_df.count():,} lignes ingérées dans customers")

# ─────────────────────────────────────────────
# 6. ORDER ITEMS
# ─────────────────────────────────────────────

logger.info("📦 Ingestion : order_items")
items_df = (
    read_csv("olist_order_items_dataset.csv")
    .withColumn("shipping_limit_date", to_timestamp("shipping_limit_date"))
    .withColumn("ingested_at", current_timestamp())
)

spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.order_items (
        order_id            STRING,
        order_item_id       INT,
        product_id          STRING,
        seller_id           STRING,
        shipping_limit_date TIMESTAMP,
        price               DOUBLE,
        freight_value       DOUBLE,
        ingested_at         TIMESTAMP
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
""")

items_df.writeTo("lakehouse.ecommerce.order_items").createOrReplace()
logger.info(f"  → {items_df.count():,} lignes ingérées dans order_items")

# ─────────────────────────────────────────────
# 7. PAYMENTS
# ─────────────────────────────────────────────

logger.info("📦 Ingestion : payments")
payments_df = read_csv("olist_order_payments_dataset.csv").withColumn("ingested_at", current_timestamp())

spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.payments (
        order_id             STRING,
        payment_sequential   INT,
        payment_type         STRING,
        payment_installments INT,
        payment_value        DOUBLE,
        ingested_at          TIMESTAMP
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
""")

payments_df.writeTo("lakehouse.ecommerce.payments").createOrReplace()
logger.info(f"  → {payments_df.count():,} lignes ingérées dans payments")

# ─────────────────────────────────────────────
# 8. REVIEWS
# ─────────────────────────────────────────────

logger.info("📦 Ingestion : reviews")
reviews_df = (
    read_csv("olist_order_reviews_dataset.csv")
    .withColumn("review_creation_date",    to_timestamp("review_creation_date"))
    .withColumn("review_answer_timestamp", to_timestamp("review_answer_timestamp"))
    .withColumn("ingested_at", current_timestamp())
)

spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.reviews (
        review_id               STRING,
        order_id                STRING,
        review_score            INT,
        review_comment_title    STRING,
        review_comment_message  STRING,
        review_creation_date    TIMESTAMP,
        review_answer_timestamp TIMESTAMP,
        ingested_at             TIMESTAMP
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
""")

reviews_df.writeTo("lakehouse.ecommerce.reviews").createOrReplace()
logger.info(f"  → {reviews_df.count():,} lignes ingérées dans reviews")

# ─────────────────────────────────────────────
# 9. PRODUCTS
# ─────────────────────────────────────────────

logger.info("📦 Ingestion : products")
products_df = read_csv("olist_products_dataset.csv").withColumn("ingested_at", current_timestamp())

spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.products (
        product_id                 STRING,
        product_category_name      STRING,
        product_name_lenght        INT,
        product_description_lenght INT,
        product_photos_qty         INT,
        product_weight_g           DOUBLE,
        product_length_cm          DOUBLE,
        product_height_cm          DOUBLE,
        product_width_cm           DOUBLE,
        ingested_at                TIMESTAMP
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
""")

products_df.writeTo("lakehouse.ecommerce.products").createOrReplace()
logger.info(f"  → {products_df.count():,} lignes ingérées dans products")

# ─────────────────────────────────────────────
# 10. SELLERS
# ─────────────────────────────────────────────

logger.info("📦 Ingestion : sellers")
sellers_df = read_csv("olist_sellers_dataset.csv").withColumn("ingested_at", current_timestamp())

spark.sql("""
    CREATE TABLE IF NOT EXISTS lakehouse.ecommerce.sellers (
        seller_id              STRING,
        seller_zip_code_prefix STRING,
        seller_city            STRING,
        seller_state           STRING,
        ingested_at            TIMESTAMP
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
""")

sellers_df.writeTo("lakehouse.ecommerce.sellers").createOrReplace()
logger.info(f"  → {sellers_df.count():,} lignes ingérées dans sellers")

# ─────────────────────────────────────────────
# 11. RÉSUMÉ FINAL
# ─────────────────────────────────────────────

logger.info("\n📊 Résumé des tables créées :")
spark.sql("SHOW TABLES IN lakehouse.ecommerce").show()

for table in ["orders", "customers", "order_items", "payments", "reviews", "products", "sellers"]:
    count = spark.sql(f"SELECT COUNT(*) as n FROM lakehouse.ecommerce.{table}").collect()[0]["n"]
    logger.info(f"  lakehouse.ecommerce.{table} → {count:,} lignes")

logger.info("✅ Ingestion batch terminée avec succès !")
spark.stop()