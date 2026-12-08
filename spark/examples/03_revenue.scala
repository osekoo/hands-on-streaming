// Step 3: Stateful cumulative revenue aggregation.
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

// 1- spark is instantiated in the spark-shell in run.sh:

// 2- Define the schema for the JSON payload of the Kafka records. Contract between the producer and consumer is explicit and enforced by the schema.
val schema = new StructType()
    .add("order_id", StringType)
    .add("store_id", StringType)
    .add("event_time", TimestampType)
    .add("amount_cents", LongType)
    .add("status", StringType)

// 3- Read the raw Kafka records from the "orders" topic
val raw = spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS"))
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()

// 4- Decode the JSON payload of the Kafka records using the schema and filter for valid paid orders.
val orders = raw.select(from_json(col("value").cast("string"), schema).as("order"))
    .select("order.*")

val valid = orders.filter(col("order_id").isNotNull &&
        length(trim(col("order_id"))) > 0 &&
        col("store_id").isin("A", "B", "C") &&
        col("event_time").isNotNull &&
        col("amount_cents") > 0 &&
        col("status").isin("PAID", "CANCELLED"))

val paid = valid.filter(col("status") === "PAID")

val revenue = paid.groupBy("store_id")
    .agg(sum("amount_cents").as("revenue_cents"),
        count(lit(1)).as("order_count"))

val query = revenue.writeStream.format("console")
    .outputMode("complete")
    .option("truncate", "false")
    .option("checkpointLocation", "/opt/lab/checkpoints/revenue")
    .trigger(Trigger.ProcessingTime("5 seconds"))
    .start()

query.awaitTermination()
