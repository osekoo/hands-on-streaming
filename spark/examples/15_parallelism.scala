// Inspect distributed execution before starting a streaming query.
import org.apache.spark.sql.functions._
println(s"Master: ${spark.sparkContext.master}")
println(s"Default parallelism: ${spark.sparkContext.defaultParallelism}")
val input = spark.range(0, 1000000, 1, 12)
val counts = input.withColumn("partition", spark_partition_id()).groupBy("partition").count().orderBy("partition")
counts.show(20, false)
require(counts.agg(sum("count")).first().getLong(0) == 1000000L)
println("Inspect the Executors and Stages tabs at http://localhost:4040.")
println("Press Ctrl+C or type :quit to leave the shell.")
