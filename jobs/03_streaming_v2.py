from pyspark.sql import SparkSession
import time

spark = SparkSession.builder \
    .appName("Olist_Streaming_REST") \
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
print("🌊 STREAMING - Tracking colis (REST Catalog)")
print("="*60)

# Récupérer des IDs de commandes
order_ids = [row.order_id for row in spark.sql("SELECT order_id FROM lakehouse.ecommerce.orders LIMIT 5").collect()]
statuses = ["processing", "shipped", "in_transit", "out_for_delivery", "delivered"]

print(f"📦 Suivi de {len(order_ids)} commandes")
print("IDs:", order_ids)

for i in range(3):
    print(f"\n--- Batch {i+1} ---")
    
    # Créer les événements
    events = []
    for idx, oid in enumerate(order_ids):
        events.append((oid, statuses[(i + idx) % len(statuses)]))
    
    df_events = spark.createDataFrame(events, ["order_id", "new_status"])
    df_events.createOrReplaceTempView("tracking_updates")
    
    # MERGE
    spark.sql("""
        MERGE INTO lakehouse.ecommerce.orders AS target
        USING tracking_updates AS source
        ON target.order_id = source.order_id
        WHEN MATCHED THEN UPDATE SET order_status = source.new_status
    """)
    
    # Afficher les nouveaux statuts
    print(f"   {len(events)} commandes mises à jour")
    for oid in order_ids:
        result = spark.sql(f"SELECT order_status FROM lakehouse.ecommerce.orders WHERE order_id = '{oid}'").collect()
        if result:
            print(f"   {oid} -> {result[0][0]}")
    
    time.sleep(2)

print("\n✅ Streaming terminé !")
spark.stop()