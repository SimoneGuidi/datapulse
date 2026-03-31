import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import scala.util.{Try, Success, Failure}

object DataPulseProcessor {

  val INPUT_PATH  = "/app/data/input/sales.csv"
  val OUTPUT_PATH = "/app/data/output"

  def main(args: Array[String]): Unit = {

    println("=" * 60)
    println("  DataPulse — Spark Processor avviato")
    println("=" * 60)

    val spark = SparkSession
      .builder()
      .appName("DataPulseProcessor")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    println("[Step 1/7] SparkSession inizializzata correttamente")

    val result = Try {

      val rawDF = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(INPUT_PATH)

      println(s"[Step 2/7] CSV caricato — ${rawDF.count()} righe, ${rawDF.columns.length} colonne")
      println("           Schema rilevato automaticamente:")
      rawDF.printSchema()

      val salesDF = rawDF
        .withColumn("revenue", col("quantity") * col("unit_price"))
        .withColumn("month", date_format(to_date(col("date"), "yyyy-MM-dd"), "yyyy-MM"))

      println("[Step 3/7] Colonne derivate aggiunte: revenue, month")

      val revByCategoryDF = salesDF
        .groupBy("category")
        .agg(
          round(sum("revenue"), 2).alias("total_revenue"),
          count("order_id").alias("num_orders")
        )
        .orderBy(desc("total_revenue"))

      writeJson(revByCategoryDF, s"$OUTPUT_PATH/revenue_by_category.json")
      println("[Step 4/7] revenue_by_category.json scritto")

      val revByMonthDF = salesDF
        .groupBy("month")
        .agg(
          round(sum("revenue"), 2).alias("total_revenue"),
          count("order_id").alias("num_orders")
        )
        .orderBy(asc("month"))

      writeJson(revByMonthDF, s"$OUTPUT_PATH/revenue_by_month.json")
      println("[Step 5/7] revenue_by_month.json scritto")

      val revByRegionDF = salesDF
        .groupBy("region")
        .agg(
          round(sum("revenue"), 2).alias("total_revenue"),
          count("order_id").alias("num_orders")
        )
        .orderBy(desc("total_revenue"))

      writeJson(revByRegionDF, s"$OUTPUT_PATH/revenue_by_region.json")
      println("[Step 6/7] revenue_by_region.json scritto")

      val topProductsDF = salesDF
        .groupBy("product", "category")
        .agg(
          round(sum("revenue"), 2).alias("total_revenue"),
          sum("quantity").alias("total_quantity"),
          count("order_id").alias("num_orders")
        )
        .orderBy(desc("total_revenue"))
        .limit(10)

      writeJson(topProductsDF, s"$OUTPUT_PATH/top_products.json")

      val totalOrders  = salesDF.count()
      val totalRevenue = salesDF.agg(round(sum("revenue"), 2)).collect()(0).getDouble(0)
      val avgOrder     = Math.round((totalRevenue / totalOrders) * 100.0) / 100.0

      val topProduct = salesDF
        .groupBy("product")
        .agg(sum("revenue").alias("rev"))
        .orderBy(desc("rev"))
        .first()
        .getString(0)

      val topRegion = salesDF
        .groupBy("region")
        .agg(sum("revenue").alias("rev"))
        .orderBy(desc("rev"))
        .first()
        .getString(0)

      val bestMonth = salesDF
        .groupBy("month")
        .agg(sum("revenue").alias("rev"))
        .orderBy(desc("rev"))
        .first()
        .getString(0)

      import spark.implicits._
      val summaryDF = Seq((totalOrders, totalRevenue, avgOrder, topProduct, topRegion, bestMonth))
        .toDF("total_orders", "total_revenue", "avg_order_value", "top_product", "top_region", "best_month")

      writeJson(summaryDF, s"$OUTPUT_PATH/summary.json")
      println("[Step 7/7] summary.json scritto")

      println("=" * 60)
      println("  Elaborazione completata con successo!")
      println(s"  Ordini processati : $totalOrders")
      println(s"  Fatturato totale  : €${totalRevenue}")
      println(s"  Media per ordine  : €${avgOrder}")
      println(s"  Prodotto top      : $topProduct")
      println(s"  Regione top       : $topRegion")
      println(s"  Mese migliore     : $bestMonth")
      println("=" * 60)
    }

    result match {
      case Success(_) =>
        println("DataPulse Processor terminato senza errori.")
      case Failure(e) =>
        println(s"ERRORE durante l'elaborazione: ${e.getMessage}")
        e.printStackTrace()
        System.exit(1)
    }

    spark.stop()
  }

  // Spark scrive in modalità partitioned (cartella con part-*.json).
  // coalesce(1) forza una sola partizione, poi spostiamo il file al path finale.
  private def writeJson(df: DataFrame, fullPath: String): Unit = {
    import java.io.File
    import java.nio.file.{Files, Paths, StandardCopyOption}

    val tmpDir = fullPath + "_tmp"

    df.coalesce(1)
      .write
      .mode("overwrite")
      .json(tmpDir)

    val partFile = new File(tmpDir)
      .listFiles()
      .find(f => f.getName.startsWith("part-") && f.getName.endsWith(".json"))
      .getOrElse(throw new RuntimeException(s"Nessun file part- trovato in $tmpDir"))

    Files.move(
      Paths.get(partFile.getAbsolutePath),
      Paths.get(fullPath),
      StandardCopyOption.REPLACE_EXISTING
    )

    new File(tmpDir).listFiles().foreach(_.delete())
    new File(tmpDir).delete()
  }
}
