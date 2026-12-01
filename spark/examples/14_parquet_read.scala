val runId = sys.env("LAB_RUN_ID")
spark.read.parquet(s"/opt/lab/output/$runId/parquet").orderBy("window_start", "store_id").show(100, false)
System.exit(0)
