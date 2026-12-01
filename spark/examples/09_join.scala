import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
val runId = sys.env("LAB_RUN_ID")
val schema = new StructType().add("order_id", StringType).add("store_id", StringType).add("event_time", TimestampType).add("amount_cents", LongType).add("status", StringType)
def source(topic: String, schema: StructType) = spark.readStream.format("kafka").option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS")).option("subscribe", topic).option("startingOffsets", "earliest").load().select(from_json(col("value").cast("string"), schema).as("record")).select("record.*").filter(col("order_id").startsWith(runId + ":"))
val paid = source("orders-lab", schema).filter(col("store_id").isin("A", "B", "C") && col("event_time").isNotNull && (col("amount_cents") > 0) && (col("status") === "PAID"))
val paymentSchema = new StructType().add("order_id", StringType).add("payment_id", StringType).add("payment_time", TimestampType).add("amount_cents", LongType)
val orders = paid.withWatermark("event_time", "5 minutes").as("o")
val payments = source("payments-lab", paymentSchema).filter(col("payment_time").isNotNull && col("payment_id").isNotNull && (col("amount_cents") > 0)).withWatermark("payment_time", "5 minutes").as("p")
val result = orders.join(payments, expr("o.order_id = p.order_id AND o.amount_cents = p.amount_cents AND p.payment_time >= o.event_time AND p.payment_time <= o.event_time + INTERVAL 5 MINUTES"), "inner").selectExpr("o.order_id", "o.store_id", "o.amount_cents", "o.event_time", "p.payment_id", "p.payment_time")
val query = result.writeStream.format("console").outputMode("append").option("truncate", "false").option("numRows", 100).option("checkpointLocation", s"/opt/lab/checkpoints/$runId/join").trigger(Trigger.ProcessingTime("5 seconds")).start()
query.awaitTermination()
