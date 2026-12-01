import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
val runId = sys.env("LAB_RUN_ID")
val schema = new StructType().add("order_id", StringType).add("store_id", StringType).add("event_time", TimestampType).add("amount_cents", LongType).add("status", StringType)
def source(topic: String, schema: StructType) = spark.readStream.format("kafka").option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS")).option("subscribe", topic).option("startingOffsets", "earliest").load().select(from_json(col("value").cast("string"), schema).as("record")).select("record.*").filter(col("order_id").startsWith(runId + ":"))
val paid = source("orders-lab", schema).filter(col("store_id").isin("A", "B", "C") && col("event_time").isNotNull && (col("amount_cents") > 0) && (col("status") === "PAID"))
val result = paid.withWatermark("event_time", "5 minutes").groupBy(window(col("event_time"), "5 minutes"), col("store_id")).agg(sum("amount_cents").as("revenue_cents"), count(lit(1)).as("order_count"))
val flattened = result.select(lit(runId).as("run_id"), col("store_id"), col("window.start").as("window_start"), col("window.end").as("window_end"), col("revenue_cents"), col("order_count"))
val messages = flattened.select(concat_ws("|", col("run_id"), col("store_id"), col("window_start").cast("string")).as("key"), to_json(struct(flattened.columns.map(col): _*)).as("value"))
val query = messages.writeStream.format("kafka").outputMode("update").option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS")).option("topic", "revenue-updates").option("checkpointLocation", s"/opt/lab/checkpoints/$runId/kafka-sink").trigger(Trigger.ProcessingTime("5 seconds")).start()
query.awaitTermination()
