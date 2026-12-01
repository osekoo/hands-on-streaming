import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
import java.sql.DriverManager

object FinalRetailLab {
  def run(spark: org.apache.spark.sql.SparkSession): Unit = {
    val runId = sys.env("LAB_RUN_ID")
    val schema = new StructType().add("order_id", StringType).add("store_id", StringType)
      .add("event_time", TimestampType).add("amount_cents", LongType).add("status", StringType)
    val source = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", sys.env("KAFKA_BOOTSTRAP_SERVERS"))
      .option("subscribe", "orders-lab").option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", "10000").load()
    val valid = source.select(from_json(col("value").cast("string"), schema).as("o"))
      .select("o.*").filter(col("order_id").startsWith(runId + ":") &&
        col("store_id").isin("A", "B", "C") && col("event_time").isNotNull &&
        col("amount_cents") > 0 && col("status") === "PAID")
      .select(col("order_id"), col("store_id"), col("event_time"), col("amount_cents"),
        window(col("event_time"), "5 minutes").getField("start").as("window_start"))
    val sql = """WITH accepted AS (
      INSERT INTO final_orders(run_id,order_id,store_id,event_time,amount_cents)
      VALUES (?,?,?,?,?) ON CONFLICT (run_id,order_id) DO NOTHING
      RETURNING run_id,store_id,amount_cents
    ) INSERT INTO final_revenue(run_id,store_id,window_start,revenue_cents,order_count)
      SELECT run_id,store_id,CAST(? AS timestamptz),amount_cents,1 FROM accepted WHERE true
      ON CONFLICT (run_id,store_id,window_start) DO UPDATE SET
      revenue_cents=final_revenue.revenue_cents+EXCLUDED.revenue_cents,
      order_count=final_revenue.order_count+EXCLUDED.order_count"""
    def persist(batch: DataFrame, batchId: Long): Unit = {
      // A bounded, driver-side teaching example, not a high-throughput production sink.
      val rows = batch.collect()
      if (rows.nonEmpty) {
        Class.forName("org.postgresql.Driver")
        val conn = DriverManager.getConnection(sys.env("JDBC_URL"), sys.env("JDBC_USER"), sys.env("JDBC_PASSWORD"))
        try {
          conn.setAutoCommit(false)
          val stmt = conn.prepareStatement(sql)
          var inserted = 0
          try {
            rows.foreach { r =>
              stmt.setString(1, runId)
              stmt.setString(2, r.getString(0))
              stmt.setString(3, r.getString(1))
              stmt.setTimestamp(4, r.getTimestamp(2))
              stmt.setLong(5, r.getLong(3))
              stmt.setTimestamp(6, r.getTimestamp(4))
              inserted += stmt.executeUpdate()
            }
          } finally stmt.close()
          conn.commit()
          println(s"FINAL_COMMIT batch=$batchId received=${rows.length} accepted=$inserted")
        } catch { case e: Exception => conn.rollback(); throw e }
        finally conn.close()
        if (sys.env.get("LAB_FAIL_AFTER_COMMIT").contains("1"))
          throw new IllegalStateException("FINAL_INJECTED_POST_COMMIT_FAILURE")
      }
    }
    val finite = sys.env.get("LAB_AVAILABLE_NOW").contains("1")
    val query = valid.writeStream.outputMode("append")
      .foreachBatch((batch: DataFrame, id: Long) => persist(batch,id))
      .option("checkpointLocation", s"/opt/lab/checkpoints/$runId/final")
      .trigger(if (finite) Trigger.AvailableNow() else Trigger.ProcessingTime("5 seconds"))
      .start()
    query.awaitTermination()
    println("FINAL_SUCCESS")
  }
}
try { FinalRetailLab.run(spark); spark.stop(); System.exit(0) } catch {
  case e: Throwable => e.printStackTrace(); spark.stop(); System.exit(1)
}
