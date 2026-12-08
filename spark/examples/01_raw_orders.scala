// Step 1: Read Kafka records without decoding their payload.
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

// 1- spark is instantiated in the spark-shell in run.sh:

// 2- initialize the streaming DataFrame by reading from Kafka
val raw = spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS"))
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")  // This option is needed to avoid errors when the Kafka topic is empty or recreated.
    .load()

// 3- Read the raw Kafka records from the "orders" topic, without decoding their payload.
val records = raw.selectExpr("CAST(key AS STRING) AS store_key", "CAST(value AS STRING) AS json", "partition", "offset")

// 4- Write the raw Kafka records to the console, without decoding their payload.
val writer = records.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option("checkpointLocation", "/opt/lab/checkpoints/raw-orders")

// 5- Trigger the query to run every 5 seconds.
val trigger = writer.trigger(Trigger.ProcessingTime("5 seconds"))

// 6- Start the pipeline.
val query = trigger.start()


// 7- Wait for the query to terminate.
query.awaitTermination()
