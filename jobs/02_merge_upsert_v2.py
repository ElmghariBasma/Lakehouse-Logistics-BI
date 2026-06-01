from pyspark.sql import SparkSession
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("UpsertJob")

spark = SparkSession.builder \
    .appName("Olist_Upsert_REST") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.lakehouse.type", "rest") \
    .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181") \
    .config("spark.sql.catalog.lakehouse.warehouse", "s3://lakehouse/") \
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true") \
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", "minioadmin") \
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", "minioadmin123") \
    .getOrCreate()

logger.info(" UPSERT Job avec REST Catalog")

logger.info(" État AVANT UPSERT :")
spark.sql("SELECT order_status, COUNT(*) FROM lakehouse.ecommerce.orders GROUP BY order_status").show()

# Récupérer un vrai ID de commande
order_id = spark.sql("SELECT order_id FROM lakehouse.ecommerce.orders LIMIT 1").collect()[0][0]

updates = [(order_id, "delivered")]
df_updates = spark.createDataFrame(updates, ["order_id", "new_status"])
df_updates.createOrReplaceTempView("status_updates")

logger.info("🔄 Exécution du MERGE...")
spark.sql("""
    MERGE INTO lakehouse.ecommerce.orders AS target
    USING status_updates AS source
    ON target.order_id = source.order_id
    WHEN MATCHED THEN UPDATE SET order_status = source.new_status
""")

logger.info(" État APRÈS UPSERT :")
spark.sql("SELECT order_status, COUNT(*) FROM lakehouse.ecommerce.orders GROUP BY order_status").show()

logger.info("✅ UPSERT terminé !")
spark.stop()