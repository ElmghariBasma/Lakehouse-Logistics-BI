from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Olist_Optimization_REST") \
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

print("="*60)
print("⚡ OPTIMISATION - Z-order & Compaction (REST Catalog)")
print("="*60)

print("\n📸 Snapshots avant optimisation :")
spark.sql("SELECT snapshot_id, operation, committed_at FROM lakehouse.ecommerce.orders.snapshots").show()

print("\n🔄 Exécution de la compaction Z-order...")
try:
    spark.sql("""
        CALL lakehouse.system.rewrite_data_files(
            table => 'ecommerce.orders',
            strategy => 'z-order',
            columns => ARRAY['order_status', 'customer_id']
        )
    """)
    print("   ✅ Compaction Z-order terminée")
except Exception as e:
    print(f"   ⚠️ Note: {e}")

print("\n📸 Snapshots après optimisation :")
spark.sql("SELECT snapshot_id, operation, committed_at FROM lakehouse.ecommerce.orders.snapshots").show()

print("\n✅ Optimisation terminée !")
spark.stop()