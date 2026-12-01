import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
val runId = sys.env("LAB_RUN_ID")
val schema = new StructType().add("order_id", StringType).add("store_id", StringType).add("event_time", TimestampType).add("amount_cents", LongType).add("status", StringType)
def source(topic: String, schema: StructType) = spark.readStream.format("kafka").option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS")).option("subscribe", topic).option("startingOffsets", "earliest").load().select(from_json(col("value").cast("string"), schema).as("record")).select("record.*").filter(col("order_id").startsWith(runId + ":"))
val paid = source("orders-lab", schema).filter(col("store_id").isin("A", "B", "C") && col("event_time").isNotNull && (col("amount_cents") > 0) && (col("status") === "PAID"))
val result = paid.withWatermark("event_time", "5 minutes").groupBy(window(col("event_time"), "5 minutes"), col("store_id")).agg(sum("amount_cents").as("revenue_cents"), count(lit(1)).as("order_count"))
val flattened = result.select(lit(runId).as("run_id"), col("store_id"), col("window.start").as("window_start"), col("window.end").as("window_end"), col("revenue_cents"), col("order_count"))
import java.sql.DriverManager
import org.apache.spark.sql.DataFrame
// A single driver-side transaction is intentionally used for this small lab.
// Do not use collect() for large production batches.
def persist(batch: DataFrame, batchId: Long): Unit = {
  val rows = batch.collect() // Fully consume the stateful batch, including on replay.
  Class.forName("org.postgresql.Driver")
  val conn = DriverManager.getConnection(sys.env("JDBC_URL"), sys.env("JDBC_USER"), sys.env("JDBC_PASSWORD"))
  try {
    conn.setAutoCommit(false)
    val marker = conn.prepareStatement("INSERT INTO processed_batches(run_id,batch_id) VALUES (?,?) ON CONFLICT DO NOTHING")
    val inserted = try {
      marker.setString(1, runId)
      marker.setLong(2, batchId)
      marker.executeUpdate()
    } finally marker.close()
    if (inserted == 1) {
      val sql = "INSERT INTO revenue_windows(run_id,store_id,window_start,window_end,revenue_cents,order_count) VALUES (?,?,?,?,?,?) ON CONFLICT (run_id,store_id,window_start) DO UPDATE SET window_end=EXCLUDED.window_end,revenue_cents=EXCLUDED.revenue_cents,order_count=EXCLUDED.order_count"
      val stmt = conn.prepareStatement(sql)
      try {
        rows.foreach { r =>
          stmt.setString(1, r.getString(0)); stmt.setString(2, r.getString(1))
          stmt.setTimestamp(3, r.getTimestamp(2)); stmt.setTimestamp(4, r.getTimestamp(3))
          stmt.setLong(5, r.getLong(4)); stmt.setLong(6, r.getLong(5))
          stmt.addBatch()
        }
        stmt.executeBatch()
      } finally stmt.close()
    }
    conn.commit()
    println(s"Database batch $batchId committed; new=$inserted; rows=${rows.length}")
  } catch {
    case e: Exception => conn.rollback(); throw e
  } finally conn.close()
  // Fail after the database commit but before Spark records batch completion.
  // On restart without the flag, the ledger makes the replay harmless.
  if (sys.env.get("LAB_FAIL_AFTER_COMMIT").contains("1") && rows.nonEmpty)
    throw new IllegalStateException("Injected post-commit failure; restart without LAB_FAIL_AFTER_COMMIT")
}
val query = flattened.writeStream.outputMode("update").foreachBatch((batch: DataFrame, id: Long) => persist(batch, id)).option("checkpointLocation", s"/opt/lab/checkpoints/$runId/postgres").trigger(Trigger.ProcessingTime("5 seconds")).start()
query.awaitTermination()
