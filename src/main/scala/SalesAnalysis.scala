import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object SalesAnalysis {

  def section(title: String): Unit = {
    val bar = "=" * 80
    println(s"\n$bar\n$title\n$bar")
  }

  // runs a block and returns (result, elapsed milliseconds)
  def timed[T](block: => T): (T, Double) = {
    val t0 = System.nanoTime()
    val result = block
    (result, (System.nanoTime() - t0) / 1e6)
  }

  def main(args: Array[String]): Unit = {
    val path = if (args.nonEmpty) args(0) else "data/sales_data.csv"

    val spark = SparkSession.builder()
      .appName("Sales Data Processing and Business Intelligence")
      .master("local[*]")
      .config("spark.sql.ansi.enabled", "false")                 // bad casts -> null instead of an error
      .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")  // invalid dates -> null
      .config("spark.sql.shuffle.partitions", "8")               // small data: 8 shuffle partitions, not 200
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // ------------------------------------------------------------------
    // TASK 1 & 2: Load the CSV into a DataFrame (everything as strings first,
    // so invalid values such as "two" or "N/A" are not silently lost)
    // ------------------------------------------------------------------
    section("TASK 1 & 2: Load the CSV dataset into a Spark DataFrame")
    val raw: DataFrame = spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .csv(path)
    println(s"Raw rows: ${raw.count()}")
    raw.show(5, truncate = false)

    // ------------------------------------------------------------------
    // TASK 3a: Schema and structure
    // ------------------------------------------------------------------
    section("TASK 3a: Schema and structure")
    println("--- Raw schema (all strings) ---")
    raw.printSchema()

    val df = raw
      .withColumn("quantity", col("QuantitySold").cast("int"))
      .withColumn("unit_price", col("UnitPrice").cast("double"))
      .withColumn("txn_date", to_date(col("TransactionDate"), "yyyy-MM-dd"))

    println("--- Schema after casting ---")
    df.select("TransactionID", "ProductName", "Category", "StoreLocation", "quantity", "unit_price", "txn_date")
      .printSchema()
    println(s"Columns: ${raw.columns.mkString(", ")}")
    println(s"Row count: ${raw.count()} | Column count: ${raw.columns.length}")
    df.select("quantity", "unit_price").describe().show()

    // ------------------------------------------------------------------
    // TASK 3b: Missing and invalid values
    // ------------------------------------------------------------------
    section("TASK 3b: Missing and invalid values")
    val missingExprs = raw.columns.map(c =>
      sum(when(col(c).isNull || trim(col(c)) === "", 1).otherwise(0)).as(c))
    println("--- Missing values per column ---")
    raw.agg(missingExprs.head, missingExprs.tail: _*).show()

    val isMissing = raw.columns.map(c => col(c).isNull || trim(col(c)) === "").reduce(_ || _)
    val badQty    = col("QuantitySold").isNotNull && (col("quantity").isNull || col("quantity") <= 0)
    val badPrice  = col("UnitPrice").isNotNull && (col("unit_price").isNull || col("unit_price") <= 0)
    val badDate   = col("TransactionDate").isNotNull && col("txn_date").isNull

    val flagged = df
      .withColumn("is_missing", isMissing)
      .withColumn("bad_qty", badQty)
      .withColumn("bad_price", badPrice)
      .withColumn("bad_date", badDate)
      .withColumn("is_invalid", badQty || badPrice || badDate)

    println("--- Invalid values (quantity <= 0 or non-numeric, price <= 0 or non-numeric, unparseable date) ---")
    flagged.agg(
      sum(col("bad_qty").cast("int")).as("invalid_quantity"),
      sum(col("bad_price").cast("int")).as("invalid_price"),
      sum(col("bad_date").cast("int")).as("invalid_date")
    ).show()

    println("--- Sample of problem rows ---")
    flagged.filter(col("is_missing") || col("is_invalid"))
      .select(raw.columns.map(col): _*)
      .show(15, truncate = false)

    val dupIds = raw.groupBy("TransactionID").count().filter(col("count") > 1)
    println(s"Duplicated TransactionIDs: ${dupIds.count()}")
    println(s"Total rows: ${flagged.count()} | rows with missing values: ${flagged.filter(col("is_missing")).count()} " +
      s"| rows with invalid values: ${flagged.filter(col("is_invalid")).count()} " +
      s"| rows with either: ${flagged.filter(col("is_missing") || col("is_invalid")).count()}")

    // ------------------------------------------------------------------
    // TASK 3c: Clean the data, total sales amount per transaction
    // ------------------------------------------------------------------
    section("TASK 3c: Clean data + total sales amount for each transaction")
    val clean = flagged
      .filter(!col("is_missing") && !col("is_invalid"))
      .dropDuplicates("TransactionID")
      .select(
        col("TransactionID").as("transaction_id"),
        col("ProductName").as("product_name"),
        col("Category").as("category"),
        col("StoreLocation").as("store_location"),
        col("quantity"), col("unit_price"), col("txn_date"))
      .withColumn("total_amount", round(col("quantity") * col("unit_price"), 2))
      .cache()

    println(s"Clean rows: ${clean.count()} (after removing missing, invalid and duplicate rows)")
    clean.show(10, truncate = false)

    // ------------------------------------------------------------------
    // TASK 3d-3g
    // ------------------------------------------------------------------
    section("TASK 3d: Total revenue by product category")
    val categoryRevenue = clean.groupBy("category")
      .agg(sum(col("total_amount").cast("decimal(18,2)")).as("total_revenue"))
      .orderBy(desc("total_revenue"))
    categoryRevenue.show(truncate = false)

    section("TASK 3e: Top five best-selling products (by units sold)")
    clean.groupBy("product_name")
      .agg(sum("quantity").as("units_sold"),
           sum(col("total_amount").cast("decimal(18,2)")).as("revenue"))
      .orderBy(desc("units_sold"), asc("product_name"))
      .limit(5)
      .show(truncate = false)

    println("Bonus - top five products by REVENUE (different answer, because price matters):")
    clean.groupBy("product_name")
      .agg(sum("quantity").as("units_sold"),
           sum(col("total_amount").cast("decimal(18,2)")).as("revenue"))
      .orderBy(desc("revenue"))
      .limit(5)
      .show(truncate = false)

    section("TASK 3f: Location-wise revenue")
    clean.groupBy("store_location")
      .agg(sum(col("total_amount").cast("decimal(18,2)")).as("total_revenue"),
           count("*").as("transactions"))
      .orderBy(desc("total_revenue"))
      .show(truncate = false)

    section("TASK 3g: Transactions where total sales amount exceeds Rs. 10,000")
    val big = clean.filter(col("total_amount") > 10000)
    println(s"Transactions above Rs.10,000: ${big.count()}")
    big.orderBy(desc("total_amount")).show(10, truncate = false)

    // ------------------------------------------------------------------
    // TASK 4: Grouping, aggregation, sorting, filtering
    // ------------------------------------------------------------------
    section("TASK 4: Grouping, aggregation, sorting and filtering")
    println("--- 4a. Category x location revenue (pivot) ---")
    clean.groupBy("category")
      .pivot("store_location")
      .agg(round(sum("total_amount"), 0))
      .orderBy("category")
      .show(truncate = false)

    println("--- 4b. Multiple aggregations per category ---")
    clean.groupBy("category")
      .agg(count("*").as("transactions"),
           sum("quantity").as("units"),
           round(avg("total_amount"), 2).as("avg_order_value"),
           round(max("total_amount"), 2).as("largest_order"))
      .orderBy(desc("avg_order_value"))
      .show(truncate = false)

    println("--- 4c. Monthly revenue, sorted by month ---")
    clean.withColumn("month", date_format(col("txn_date"), "yyyy-MM"))
      .groupBy("month")
      .agg(sum(col("total_amount").cast("decimal(18,2)")).as("revenue"))
      .orderBy("month")
      .show(30, truncate = false)

    println("--- 4d. Filtering after grouping: category-location pairs with revenue above Rs.5,00,000 ---")
    clean.groupBy("category", "store_location")
      .agg(sum(col("total_amount").cast("decimal(18,2)")).as("revenue"))
      .filter(col("revenue") > 500000)
      .orderBy(desc("revenue"))
      .show(truncate = false)

    println("--- 4e. Filter + multi-column sort: Electronics orders from Mumbai or Delhi, newest first ---")
    clean.filter(col("category") === "Electronics" && col("store_location").isin("Mumbai", "Delhi"))
      .orderBy(desc("txn_date"), desc("total_amount"))
      .select("transaction_id", "product_name", "store_location", "total_amount", "txn_date")
      .show(8, truncate = false)

    // ------------------------------------------------------------------
    // TASK 5: RDD vs DataFrame
    // ------------------------------------------------------------------
    section("TASK 5: RDD vs DataFrame (revenue per category computed both ways)")
    clean.count(); clean.rdd.count()   // warm-up so the timings are fair

    val (rddResult, rddMs) = timed {
      clean.rdd
        .map(r => (r.getAs[String]("category"), r.getAs[Double]("total_amount")))
        .reduceByKey(_ + _)
        .collect()
    }
    val (dfResult, dfMs) = timed {
      clean.groupBy("category").agg(sum("total_amount")).collect()
    }
    println("RDD result:")
    rddResult.sortBy(_._1).foreach { case (k, v) => println(f"  $k%-18s $v%,.2f") }
    println("DataFrame result:")
    dfResult.sortBy(_.getString(0)).foreach(r => println(f"  ${r.getString(0)}%-18s ${r.getDouble(1)}%,.2f"))
    println(f"RDD took $rddMs%.1f ms | DataFrame took $dfMs%.1f ms (tiny data - timings only illustrate, they do not prove)")

    println("\n--- Data representation ---")
    println(s"RDD element      : ${clean.rdd.first()}")
    println("DataFrame schema :")
    clean.printSchema()

    println("--- An RDD of raw text lines: Spark knows nothing about columns ---")
    val lines = spark.sparkContext.textFile(path)
    lines.take(2).foreach(println)

    println("--- RDD lineage for 'rows per category' (a chain of functions, no query plan) ---")
    println(lines.map(_.split(",")).map(c => (c(2), 1)).reduceByKey(_ + _).toDebugString)

    // ------------------------------------------------------------------
    // TASK 6: Execution plan and DAG
    // ------------------------------------------------------------------
    section("TASK 6: Execution plan (explain) - then check the Spark UI for the DAG")
    val salesSchema = StructType(Seq(
      StructField("TransactionID", StringType), StructField("ProductName", StringType),
      StructField("Category", StringType), StructField("StoreLocation", StringType),
      StructField("QuantitySold", IntegerType), StructField("UnitPrice", DoubleType),
      StructField("TransactionDate", DateType)))

    // NOTE: reads the RAW file with an explicit schema (bad values become null) instead of the cleaned
    // DataFrame, only to keep the plan short and readable. Totals here therefore include dirty rows.
    val typed = spark.read
      .option("header", "true")
      .option("dateFormat", "yyyy-MM-dd")
      .schema(salesSchema)
      .csv(path)

    val query = typed
      .withColumn("total_amount", col("QuantitySold") * col("UnitPrice"))
      .filter(col("total_amount") > 10000)
      .groupBy("Category")
      .agg(sum(col("total_amount").cast("decimal(18,2)")).as("revenue"))
      .orderBy(desc("revenue"))

    query.explain(true)            // parsed -> analysed -> optimised logical plan -> physical plan
    println("=" * 80)
    query.explain("formatted")
    query.show()

    // ------------------------------------------------------------------
    // TASK 7: Lazy evaluation and Catalyst optimisation
    // ------------------------------------------------------------------
    section("TASK 7: Lazy evaluation and how Spark optimises DataFrame queries")
    val (lazyQ, buildMs) = timed {
      clean.filter(col("quantity") > 2)
        .withColumn("gst_amount", col("total_amount") * 0.18)
        .groupBy("store_location")
        .agg(sum(col("gst_amount").cast("decimal(18,2)")).as("gst"))
        .orderBy(desc("gst"))
    }
    println(f"Building the query (3 transformations) took $buildMs%.3f ms - nothing has run")
    val (rows, runMs) = timed { lazyQ.collect() }
    println(f"collect() executed the whole plan in $runMs%.1f ms")
    rows.foreach(println)

    println("\n--- Catalyst at work: look at ReadSchema, PushedFilters, the combined Filter and '10 AS rate_x' ---")
    val opt = typed
      .select("ProductName", "QuantitySold", "UnitPrice", "TransactionDate")   // column pruning
      .withColumn("rate_x", lit(2) * lit(5))                                    // constant folding
      .filter(col("QuantitySold") > 5)                                          // two filters ...
      .filter(col("UnitPrice") > 1000)                                          // ... get combined
    opt.explain(true)

    // ------------------------------------------------------------------
    println("\n>>> Spark UI: http://localhost:4040  (SQL tab = query plan graph, Jobs/Stages tab = DAG)")
    println(">>> Take your screenshots now, then press ENTER in this terminal to exit.")
    scala.io.StdIn.readLine()
    spark.stop()
  }
}
