import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
val runId = sys.env("LAB_RUN_ID")
val schema = new StructType().add("order_id", StringType).add("store_id", StringType).add("event_time", TimestampType).add("amount_cents", LongType).add("status", StringType)
def source(topic: String, schema: StructType) = spark.readStream.format("kafka").option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS")).option("subscribe", topic).option("startingOffsets", "earliest").load().select(from_json(col("value").cast("string"), schema).as("record")).select("record.*").filter(col("order_id").startsWith(runId + ":"))
val paid = source("orders-lab", schema).filter(col("store_id").isin("A", "B", "C") && col("event_time").isNotNull && (col("amount_cents") > 0) && (col("status") === "PAID"))
val result = paid.withColumn("processing_time", current_timestamp()).withColumn("delay_seconds", unix_timestamp(col("processing_time")) - unix_timestamp(col("event_time")))
val query = result.writeStream.format("console").outputMode("append").option("truncate", "false").option("numRows", 100).option("checkpointLocation", s"/opt/lab/checkpoints/$runId/event-time").trigger(Trigger.ProcessingTime("5 seconds")).start()
query.awaitTermination()
