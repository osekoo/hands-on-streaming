// Step 1: Read Kafka records without decoding their payload.
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
val raw = spark.readStream.format("kafka").option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS")).option("subscribe", "orders").option("startingOffsets", "earliest").load()
val records = raw.selectExpr("CAST(key AS STRING) AS store_key", "CAST(value AS STRING) AS json", "partition", "offset")
val query = records.writeStream.format("console").outputMode("append").option("truncate", "false").option("checkpointLocation", "/opt/lab/checkpoints/raw-orders").trigger(Trigger.ProcessingTime("5 seconds")).start()
query.awaitTermination()
