package com.penumaai

import org.apache.spark.sql.{SparkSession, Row}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types._
import org.json4s._
import org.json4s.jackson.JsonMethods._

import java.sql.{Timestamp, Date, Time}
import java.text.SimpleDateFormat
import java.math.BigDecimal
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.collection.mutable

/**
 * 股票五分钟 K 线数据分析 Spark 任务
 *
 * 输入数据格式：test.data
 * 输出结果：stock_analysis_result 表结构的所有指标
 *
 * 支持多周期计算：5 分钟、10 分钟、30 分钟、60 分钟、120 分钟、日周期
 */
object StockAnalysisSpark {

  // 配置参数 - 使用 ThreadLocal 保证线程安全
  val inputDateFormat: java.lang.ThreadLocal[SimpleDateFormat] = new java.lang.ThreadLocal[SimpleDateFormat] {
    override def initialValue(): SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
  }

  val dateFormat: java.lang.ThreadLocal[SimpleDateFormat] = new java.lang.ThreadLocal[SimpleDateFormat] {
    override def initialValue(): SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd")
  }

  val timeFormat: java.lang.ThreadLocal[SimpleDateFormat] = new java.lang.ThreadLocal[SimpleDateFormat] {
    override def initialValue(): SimpleDateFormat = new SimpleDateFormat("HH:mm:ss")
  }

  // 数据结构定义
  case class RawStockData(
                           stockCode: String,
                           stockName: String,
                           data: List[KLineData]
                         )

  case class KLineData(
                        tradeTime: Timestamp,
                        open: BigDecimal,
                        high: BigDecimal,
                        low: BigDecimal,
                        close: BigDecimal,
                        volume: Long
                      )

  // 所有指标列名
  val ALL_INDICATOR_COLUMNS = Seq(
    "p5_open", "p5_close", "p5_high", "p5_low", "p5_change_rate", "p5_volume", "p5_volume_ratio",
    "p5_amplitude", "p5_upper_shadow", "p5_lower_shadow", "p5_body", "p5_consecutive_yang",
    "p5_consecutive_yin", "p5_ma5", "p5_break5", "p5_ma10", "p5_break10", "p5_ma20", "p5_break20",
    "p5_ma30", "p5_break30", "p5_ma60", "p5_break60", "p5_ma120", "p5_break120", "p5_has_low_point",
    "p5_consecutive_low_point", "p5_has_high_point", "p5_consecutive_high_point", "p5_magic_nine",
    "p5_limit_up", "p5_limit_down",
    "p10_open", "p10_close", "p10_high", "p10_low", "p10_change_rate", "p10_volume", "p10_volume_ratio",
    "p10_amplitude", "p10_upper_shadow", "p10_lower_shadow", "p10_body", "p10_consecutive_yang",
    "p10_consecutive_yin", "p10_ma5", "p10_break5", "p10_ma10", "p10_break10", "p10_ma20", "p10_break20",
    "p10_ma30", "p10_break30", "p10_ma60", "p10_break60", "p10_ma120", "p10_break120", "p10_has_low_point",
    "p10_consecutive_low_point", "p10_has_high_point", "p10_consecutive_high_point", "p10_magic_nine",
    "p10_limit_up", "p10_limit_down",
    "p30_open", "p30_close", "p30_high", "p30_low", "p30_change_rate", "p30_volume", "p30_volume_ratio",
    "p30_amplitude", "p30_upper_shadow", "p30_lower_shadow", "p30_body", "p30_consecutive_yang",
    "p30_consecutive_yin", "p30_ma5", "p30_break5", "p30_ma10", "p30_break10", "p30_ma20", "p30_break20",
    "p30_ma30", "p30_break30", "p30_ma60", "p30_break60", "p30_ma120", "p30_break120", "p30_has_low_point",
    "p30_consecutive_low_point", "p30_has_high_point", "p30_consecutive_high_point", "p30_magic_nine",
    "p30_limit_up", "p30_limit_down",
    "p60_open", "p60_close", "p60_high", "p60_low", "p60_change_rate", "p60_volume", "p60_volume_ratio",
    "p60_amplitude", "p60_upper_shadow", "p60_lower_shadow", "p60_body", "p60_consecutive_yang",
    "p60_consecutive_yin", "p60_ma5", "p60_break5", "p60_ma10", "p60_break10", "p60_ma20", "p60_break20",
    "p60_ma30", "p60_break30", "p60_ma60", "p60_break60", "p60_ma120", "p60_break120", "p60_has_low_point",
    "p60_consecutive_low_point", "p60_has_high_point", "p60_consecutive_high_point", "p60_magic_nine",
    "p60_limit_up", "p60_limit_down",
    "p120_open", "p120_close", "p120_high", "p120_low", "p120_change_rate", "p120_volume", "p120_volume_ratio",
    "p120_amplitude", "p120_upper_shadow", "p120_lower_shadow", "p120_body", "p120_consecutive_yang",
    "p120_consecutive_yin", "p120_ma5", "p120_break5", "p120_ma10", "p120_break10", "p120_ma20", "p120_break20",
    "p120_ma30", "p120_break30", "p120_ma60", "p120_break60", "p120_ma120", "p120_break120", "p120_has_low_point",
    "p120_consecutive_low_point", "p120_has_high_point", "p120_consecutive_high_point", "p120_magic_nine",
    "p120_limit_up", "p120_limit_down",
    "pday_open", "pday_close", "pday_high", "pday_low", "pday_change_rate", "pday_volume", "pday_volume_ratio",
    "pday_amplitude", "pday_upper_shadow", "pday_lower_shadow", "pday_body", "pday_consecutive_yang",
    "pday_consecutive_yin", "pday_ma5", "pday_break5", "pday_ma10", "pday_break10", "pday_ma20", "pday_break20",
    "pday_ma30", "pday_break30", "pday_ma60", "pday_break60", "pday_ma120", "pday_break120", "pday_has_low_point",
    "pday_consecutive_low_point", "pday_has_high_point", "pday_consecutive_high_point", "pday_magic_nine",
    "pday_limit_up", "pday_limit_down",
    "buy_target_05", "buy_target_1", "buy_target_15",
    "sell_target_05", "sell_target_1", "sell_target_15"
  )

  /**
   * 从配置文件读取输出字段
   * 配置文件格式：每行一个字段名
   */
  def loadOutputFields(configPath: String): Seq[String] = {
    try {
      val source = scala.io.Source.fromFile(configPath)
      val fields = source.getLines()
        .map(_.trim)
        .filter(line => line.nonEmpty && !line.startsWith("#"))
        .toSeq
      source.close()
      if (fields.isEmpty) {
        println(s"配置文件为空，使用默认字段列表")
        ALL_INDICATOR_COLUMNS
      } else {
        fields
      }
    } catch {
      case _: Exception =>
        println(s"无法读取配置文件 $configPath，使用默认字段列表")
        ALL_INDICATOR_COLUMNS
    }
  }

  /**
   * 根据周期前缀获取该周期的所有字段
   */
  def getFieldsByPeriod(period: String): Seq[String] = {
    ALL_INDICATOR_COLUMNS.filter(_.startsWith(s"${period}_"))
  }

  /**
   * 获取基础字段（非周期指标）
   */
  def getBaseFields: Seq[String] = {
    Seq("buy_target_05", "buy_target_1", "buy_target_15",
        "sell_target_05", "sell_target_1", "sell_target_15")
  }

  // 简化的指标结果 - 使用 Map 存储动态字段
  case class StockAnalysisResult(
                                  id: String,
                                  stockCode: String,
                                  stockName: String,
                                  tradeDate: Date,
                                  tradeTime: Time,
                                  indicators: Map[String, Any]
                                )

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("StockAnalysisSpark")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      println("开始股票 K 线数据分析...")
      println("=" * 50)

      // 读取输入文件
      val inputPath = args.lift(0).getOrElse("test.csv")
      val outputPath = args.lift(1).getOrElse("output/stock_analysis_result")
      val configPath = args.lift(2).getOrElse("")  // 可选的配置文件路径

      println(s"输入文件：$inputPath")
      println(s"输出路径：$outputPath")

      // 加载输出字段配置
      val outputFields = if (configPath.nonEmpty) {
        println(s"读取配置文件：$configPath")
        loadOutputFields(configPath)
      } else {
        println("未指定配置文件，使用默认字段列表")
        ALL_INDICATOR_COLUMNS
      }
      println(s"输出字段数量：${outputFields.length}")

      // 读取并解析数据
      val rawDataRDD = spark.sparkContext.textFile(inputPath)
      val parsedDataRDD = parseStockData(rawDataRDD)

      println(s"成功解析 ${parsedDataRDD.count()} 只股票数据")

      // 对每只股票进行分析
      val analysisResultsRDD = parsedDataRDD.flatMap { rawStockData =>
        analyzeStock(rawStockData)
      }

      println(s"生成 ${analysisResultsRDD.count()} 条分析结果")

      // 转换为扁平化的 Row 并输出到 CSV
      val flatResultsRDD = analysisResultsRDD.map { result =>
        flattenResult(result)
      }

      val flatResults = flatResultsRDD.collect().toSeq
      val outputFile = writeFlatCsv(flatResults, outputFields, outputPath)
      println(s"鍒嗘瀽缁撴灉宸蹭繚瀛樺埌锛?$outputFile")

      println("\n鍒嗘瀽缁撴灉鏍锋湰:")
      flatResults.take(5).foreach(println)
      return

      // 创建 Schema（使用配置的字段）
      val schema = createFlatSchema(outputFields)

      // 转换为 DataFrame
      import spark.implicits._
      val rowRDD = flatResultsRDD.map { flatMap =>
        val values = outputFields.map { col =>
          flatMap.getOrElse(col, null) match {
            // Int 类型字段：买卖目标位、突破判断、高低点、神奇九转、涨跌停
            case "buy_target_05" | "buy_target_1" | "buy_target_15" |
                 "sell_target_05" | "sell_target_1" | "sell_target_15" |
                 "p5_break5" | "p5_break10" | "p5_break20" | "p5_break30" | "p5_break60" | "p5_break120" |
                 "p5_has_low_point" | "p5_consecutive_low_point" | "p5_has_high_point" | "p5_consecutive_high_point" |
                 "p5_magic_nine" | "p5_limit_up" | "p5_limit_down" |
                 "p5_consecutive_yang" | "p5_consecutive_yin" |
                 "p10_break5" | "p10_break10" | "p10_break20" | "p10_break30" | "p10_break60" | "p10_break120" |
                 "p10_has_low_point" | "p10_consecutive_low_point" | "p10_has_high_point" | "p10_consecutive_high_point" |
                 "p10_magic_nine" | "p10_limit_up" | "p10_limit_down" |
                 "p10_consecutive_yang" | "p10_consecutive_yin" |
                 "p30_break5" | "p30_break10" | "p30_break20" | "p30_break30" | "p30_break60" | "p30_break120" |
                 "p30_has_low_point" | "p30_consecutive_low_point" | "p30_has_high_point" | "p30_consecutive_high_point" |
                 "p30_magic_nine" | "p30_limit_up" | "p30_limit_down" |
                 "p30_consecutive_yang" | "p30_consecutive_yin" |
                 "p60_break5" | "p60_break10" | "p60_break20" | "p60_break30" | "p60_break60" | "p60_break120" |
                 "p60_has_low_point" | "p60_consecutive_low_point" | "p60_has_high_point" | "p60_consecutive_high_point" |
                 "p60_magic_nine" | "p60_limit_up" | "p60_limit_down" |
                 "p60_consecutive_yang" | "p60_consecutive_yin" |
                 "p120_break5" | "p120_break10" | "p120_break20" | "p120_break30" | "p120_break60" | "p120_break120" |
                 "p120_has_low_point" | "p120_consecutive_low_point" | "p120_has_high_point" | "p120_consecutive_high_point" |
                 "p120_magic_nine" | "p120_limit_up" | "p120_limit_down" |
                 "p120_consecutive_yang" | "p120_consecutive_yin" |
                 "pday_break5" | "pday_break10" | "pday_break20" | "pday_break30" | "pday_break60" | "pday_break120" |
                 "pday_has_low_point" | "pday_consecutive_low_point" | "pday_has_high_point" | "pday_consecutive_high_point" |
                 "pday_magic_nine" | "pday_limit_up" | "pday_limit_down" |
                 "pday_consecutive_yang" | "pday_consecutive_yin" =>
              flatMap.getOrElse(col, 0) match {
                case i: Int => i
                case n: Number => n.intValue()
                case _ => 0
              }
            case bd: scala.math.BigDecimal => bd.doubleValue
            case bd: java.math.BigDecimal => bd.doubleValue()
            case d: Double => d
            case f: Float => f.toDouble
            case i: Int => i
            case l: Long => l
            case b: Byte => b.toInt
            case d: Date => new java.sql.Date(d.getTime)
            case t: Time => new java.sql.Timestamp(t.getTime)
            case s: String => s
            case null => null
            case other => other
          }
        }
        val tradeTimeSql = flatMap("tradeTime") match {
          case t: Time => new java.sql.Timestamp(t.getTime)
          case other => other
        }

        val row = Row.fromSeq(Seq(flatMap("id"), flatMap("stockCode"), flatMap("stockName"),
                        flatMap("tradeDate"), tradeTimeSql) ++ values)

        // 打印第一条数据用于调试
        if (flatMap("id").toString.contains("000547")) {
          println("\n========== 样本数据（所有字段） ==========")
          println(s"id: ${flatMap("id")}")
          println(s"stockCode: ${flatMap("stockCode")}")
          println(s"stockName: ${flatMap("stockName")}")
          println(s"tradeDate: ${flatMap("tradeDate")}")
          println(s"tradeTime: ${flatMap("tradeTime")}")
          println("\n--- 5 分钟周期指标 ---")
          outputFields.filter(_.startsWith("p5_")).foreach { field =>
            println(s"$field: ${flatMap.getOrElse(field, "NULL")}")
          }
          println("\n--- 10 分钟周期指标 ---")
          outputFields.filter(_.startsWith("p10_")).foreach { field =>
            println(s"$field: ${flatMap.getOrElse(field, "NULL")}")
          }
          println("\n--- 分析指标 ---")
          outputFields.filter(field => field.startsWith("buy_target") || field.startsWith("sell_target")).foreach { field =>
            println(s"$field: ${flatMap.getOrElse(field, "NULL")}")
          }
          println("==========================================\n")
        }

        row
      }

      val resultsDf = spark.createDataFrame(rowRDD, schema)

      // 输出到 CSV
      resultsDf.write
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .mode("overwrite")
        .csv(outputPath)

      println(s"分析结果已保存到：$outputPath")

      // 显示样本数据
      println("\n分析结果样本:")
      resultsDf.show(5, truncate = false)

      // 输出 Schema 信息
      println("\n数据 Schema:")
      resultsDf.printSchema()

    } catch {
      case e: Exception =>
        println(s"发生错误：${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
      println("Spark 会话已关闭")
    }
  }

  /**
   * 将结果扁平化为 Map
   */
  def flattenResult(result: StockAnalysisResult): Map[String, Any] = {
    result.indicators ++ Map(
      "id" -> result.id,
      "stockCode" -> result.stockCode,
      "stockName" -> result.stockName,
      "tradeDate" -> result.tradeDate,
      "tradeTime" -> result.tradeTime
    )
  }

  def writeFlatCsv(rows: Seq[Map[String, Any]], outputFields: Seq[String], outputPath: String): String = {
    val outputDir = Paths.get(outputPath)
    Files.createDirectories(outputDir)
    val outputFile = outputDir.resolve("stock_analysis_result.csv")
    val header = Seq("id", "stockCode", "stockName", "tradeDate", "tradeTime") ++ outputFields
    val writer = Files.newBufferedWriter(outputFile, StandardCharsets.UTF_8)

    try {
      writer.write(header.mkString(","))
      writer.newLine()
      rows.foreach { row =>
        val values = header.map(col => csvEscape(formatCsvValue(row.getOrElse(col, null))))
        writer.write(values.mkString(","))
        writer.newLine()
      }
    } finally {
      writer.close()
    }

    outputFile.toString
  }

  private def formatCsvValue(value: Any): String = value match {
    case null => ""
    case d: Date => d.toString
    case t: Time => new Timestamp(t.getTime).toString
    case ts: Timestamp => ts.toString
    case bd: scala.math.BigDecimal => bd.bigDecimal.stripTrailingZeros().toPlainString
    case bd: java.math.BigDecimal => bd.stripTrailingZeros().toPlainString
    case other => other.toString
  }

  private def csvEscape(value: String): String = {
    val normalized = Option(value).getOrElse("")
    if (normalized.exists(ch => ch == ',' || ch == '"' || ch == '\n' || ch == '\r')) {
      "\"" + normalized.replace("\"", "\"\"") + "\""
    } else {
      normalized
    }
  }

  /**
   * 创建扁平化 Schema
   * @param outputFields 输出字段列表
   */
  def createFlatSchema(outputFields: Seq[String]): StructType = {
    StructType(
      StructField("id", StringType, false) ::
      StructField("stockCode", StringType, false) ::
      StructField("stockName", StringType, true) ::
      StructField("tradeDate", DateType, true) ::
      StructField("tradeTime", TimestampType, true) ::
      outputFields.map { colName =>
        colName match {
          // 买卖目标位字段 - Int 类型
          case "buy_target_05" | "buy_target_1" | "buy_target_15" |
               "sell_target_05" | "sell_target_1" | "sell_target_15" =>
            StructField(colName, IntegerType, true)
          case name if name.contains("volume") && !name.contains("ratio") =>
            StructField(name, LongType, true)
          case name if name.startsWith("p") =>
            // 价格类指标用 DoubleType，其他用 IntegerType
            if (!name.contains("break") && !name.contains("point") &&
                !name.contains("yang") && !name.contains("yin") &&
                !name.contains("nine") && !name.contains("limit") &&
                !name.contains("target") && !name.contains("volume") &&
                !name.contains("ratio")) {
              StructField(name, DoubleType, true)
            } else {
              StructField(name, IntegerType, true)
            }
          case _ =>
            StructField(colName, IntegerType, true)
        }
      }.toList
    )
  }

  /**
   * 解析股票数据
   */
  def parseStockData(rawRDD: RDD[String]): RDD[RawStockData] = {
    rawRDD.flatMap { line =>
      try {
        val parts = line.split("`", 3)
        if (parts.length < 3) {
          println(s"数据格式错误：$line")
          None
        } else {
          val stockCode = parts(0).trim
          val stockName = parts(1).trim
          val jsonData = parts(2).trim

          implicit val formats = DefaultFormats
          val klineList = parse(jsonData).extract[List[Map[String, String]]]

          val klineData = klineList.flatMap { item =>
            try {
              val tradeTimeStr = item.getOrElse("day", "")
              if (tradeTimeStr.isEmpty) None
              else {
                val tradeTime = new Timestamp(inputDateFormat.get().parse(tradeTimeStr).getTime)
                val open = new BigDecimal(item.getOrElse("open", "0"))
                val high = new BigDecimal(item.getOrElse("high", "0"))
                val low = new BigDecimal(item.getOrElse("low", "0"))
                val close = new BigDecimal(item.getOrElse("close", "0"))
                val volume = item.getOrElse("volume", "0").toLong
                Some(KLineData(tradeTime, open, high, low, close, volume))
              }
            } catch {
              case _: Exception => None
            }
          }.sortBy(_.tradeTime.getTime)

          if (klineData.nonEmpty) {
            Some(RawStockData(stockCode, stockName, klineData))
          } else {
            None
          }
        }
      } catch {
        case e: Exception =>
          println(s"解析行数据失败：$line, 错误：${e.getMessage}")
          None
      }
    }
  }

  /**
   * 对单只股票进行分析
   */
  def analyzeStock(rawStockData: RawStockData): List[StockAnalysisResult] = {
    val klineData = rawStockData.data
    if (klineData.isEmpty) return List.empty

    val results = mutable.ListBuffer[StockAnalysisResult]()
    val dailyGroups: Map[String, List[KLineData]] = klineData.groupBy { k =>
      dateFormat.get().format(k.tradeTime)
    }.toSeq.sortBy(_._1).toMap

    val tradingDays = dailyGroups.keys.toSeq.sorted

    dailyGroups.foreach { case (tradeDateStr, dailyKlines) =>
      val sortedKlines = dailyKlines.sortBy(_.tradeTime.getTime)
      val dayKline = calculateDayKline(sortedKlines)

      sortedKlines.zipWithIndex.foreach { case (currentKline, currentIndex) =>
        val indicators = calculateAllIndicatorsAsMap(
          currentKline,
          currentIndex,
          sortedKlines,
          dailyGroups,
          tradingDays,
          dayKline
        )

        val tradeDate = new Date(inputDateFormat.get().parse(tradeDateStr + " 00:00:00").getTime)
        val tradeTime = new Time(currentKline.tradeTime.getTime)
        val id = s"${rawStockData.stockCode}_${tradeDateStr}_${timeFormat.get().format(currentKline.tradeTime)}"
        
        results += StockAnalysisResult(
          id = id,
          stockCode = rawStockData.stockCode,
          stockName = rawStockData.stockName,
          tradeDate = tradeDate,
          tradeTime = tradeTime,
          indicators = indicators
        )
      }
    }

    results.toList
  }

  /**
   * 计算日 K 线
   */
  def calculateDayKline(klines: List[KLineData]): KLineData = {
    if (klines.isEmpty) return null
    val open = klines.head.open
    val close = klines.last.close
    val high = klines.map(_.high).max
    val low = klines.map(_.low).min
    val volume = klines.map(_.volume).sum
    KLineData(klines.head.tradeTime, open, high, low, close, volume)
  }

  /**
   * 计算所有指标并返回 Map
   */
  def calculateAllIndicatorsAsMap(
                                   currentKline: KLineData,
                                   currentIndex: Int,
                                   dailyKlines: List[KLineData],
                                   dailyGroups: Map[String, List[KLineData]],
                                   tradingDays: Seq[String],
                                   dayKline: KLineData
                                 ): Map[String, Any] = {

    val indicators = mutable.Map[String, Any]()

    // 5 分钟周期指标 - 使用跨日均线计算
    val p5Metrics = calculatePeriodMetricsWithCrossDayMA(
      currentKline, currentIndex, dailyKlines, dailyGroups, tradingDays
    )
    addPeriodMetrics(indicators, "p5", p5Metrics)

    // 10 分钟周期指标 - 使用跨日计算
    val p10AggregatedKlines = aggregateKlinesToList(dailyKlines, 2)
    val p10Kline = aggregateKlines(dailyKlines, currentIndex, 2)
    val p10Metrics = calculatePeriodMetricsWithCrossDayMA(
      p10Kline, currentIndex / 2, p10AggregatedKlines, dailyGroups, tradingDays
    )
    addPeriodMetrics(indicators, "p10", p10Metrics)

    // 30 分钟周期指标 - 使用跨日计算
    val p30AggregatedKlines = aggregateKlinesToList(dailyKlines, 6)
    val p30Kline = aggregateKlines(dailyKlines, currentIndex, 6)
    val p30Metrics = calculatePeriodMetricsWithCrossDayMA(
      p30Kline, currentIndex / 6, p30AggregatedKlines, dailyGroups, tradingDays
    )
    addPeriodMetrics(indicators, "p30", p30Metrics)

    // 60 分钟周期指标 - 使用跨日计算
    val p60AggregatedKlines = aggregateKlinesToList(dailyKlines, 12)
    val p60Kline = aggregateKlines(dailyKlines, currentIndex, 12)
    val p60Metrics = calculatePeriodMetricsWithCrossDayMA(
      p60Kline, currentIndex / 12, p60AggregatedKlines, dailyGroups, tradingDays
    )
    addPeriodMetrics(indicators, "p60", p60Metrics)

    // 120 分钟周期指标 - 使用跨日计算
    val p120AggregatedKlines = aggregateKlinesToList(dailyKlines, 24)
    val p120Kline = aggregateKlines(dailyKlines, currentIndex, 24)
    val p120Metrics = calculatePeriodMetricsWithCrossDayMA(
      p120Kline, currentIndex / 24, p120AggregatedKlines, dailyGroups, tradingDays
    )
    addPeriodMetrics(indicators, "p120", p120Metrics)

    // 日周期指标
    val pdayMetrics = calculateDayMetrics(dayKline, tradingDays, dailyGroups)
    addPeriodMetrics(indicators, "pday", pdayMetrics)
    
    // 分析指标
    val (buyTargets, sellTargets, subsequentHigh, subsequentLow) = calculateTargetsAndSubsequent(
      currentKline, dailyKlines, currentIndex
    )

    indicators("buy_target_05") = buyTargets._1
    indicators("buy_target_1") = buyTargets._2
    indicators("buy_target_15") = buyTargets._3
    indicators("sell_target_05") = sellTargets._1
    indicators("sell_target_1") = sellTargets._2
    indicators("sell_target_15") = sellTargets._3
    // 后续最高价/最低价 - Int 类型
    indicators("subsequent_high") = subsequentHigh.intValue
    indicators("subsequent_low") = subsequentLow.intValue
    
    indicators.toMap
  }

  /**
   * 添加周期指标到 Map
   */
  def addPeriodMetrics(indicators: mutable.Map[String, Any], prefix: String, metrics: PeriodMetrics): Unit = {
    indicators(s"${prefix}_open") = metrics.open
    indicators(s"${prefix}_close") = metrics.close
    indicators(s"${prefix}_high") = metrics.high
    indicators(s"${prefix}_low") = metrics.low
    indicators(s"${prefix}_change_rate") = metrics.changeRate
    indicators(s"${prefix}_volume") = metrics.volume
    indicators(s"${prefix}_volume_ratio") = metrics.volumeRatio
    indicators(s"${prefix}_amplitude") = metrics.amplitude
    indicators(s"${prefix}_upper_shadow") = metrics.upperShadow
    indicators(s"${prefix}_lower_shadow") = metrics.lowerShadow
    indicators(s"${prefix}_body") = metrics.body
    indicators(s"${prefix}_consecutive_yang") = metrics.consecutiveYang
    indicators(s"${prefix}_consecutive_yin") = metrics.consecutiveYin
    indicators(s"${prefix}_ma5") = metrics.ma5
    indicators(s"${prefix}_break5") = metrics.break5
    indicators(s"${prefix}_ma10") = metrics.ma10
    indicators(s"${prefix}_break10") = metrics.break10
    indicators(s"${prefix}_ma20") = metrics.ma20
    indicators(s"${prefix}_break20") = metrics.break20
    indicators(s"${prefix}_ma30") = metrics.ma30
    indicators(s"${prefix}_break30") = metrics.break30
    indicators(s"${prefix}_ma60") = metrics.ma60
    indicators(s"${prefix}_break60") = metrics.break60
    indicators(s"${prefix}_ma120") = metrics.ma120
    indicators(s"${prefix}_break120") = metrics.break120
    indicators(s"${prefix}_has_low_point") = metrics.hasLowPoint
    indicators(s"${prefix}_consecutive_low_point") = metrics.consecutiveLowPoint
    indicators(s"${prefix}_has_high_point") = metrics.hasHighPoint
    indicators(s"${prefix}_consecutive_high_point") = metrics.consecutiveHighPoint
    indicators(s"${prefix}_magic_nine") = metrics.magicNine
    indicators(s"${prefix}_limit_up") = metrics.limitUp
    indicators(s"${prefix}_limit_down") = metrics.limitDown
  }

  /**
   * 聚合 K 线
   */
  def aggregateKlines(klines: List[KLineData], currentIndex: Int, groupSize: Int): KLineData = {
    if (klines.isEmpty) return null
    val groupIndex = currentIndex / groupSize
    val startIndex = groupIndex * groupSize
    val endIndex = math.min(startIndex + groupSize, klines.size)
    if (startIndex >= klines.size) return klines.last
    val groupKlines = klines.slice(startIndex, endIndex)
    if (groupKlines.isEmpty) return klines.last
    val open = groupKlines.head.open
    val close = groupKlines.last.close
    val high = groupKlines.map(_.high).max
    val low = groupKlines.map(_.low).min
    val volume = groupKlines.map(_.volume).sum
    KLineData(groupKlines.head.tradeTime, open, high, low, close, volume)
  }

  /**
   * 将 K 线聚合为列表
   */
  def aggregateKlinesToList(klines: List[KLineData], groupSize: Int): List[KLineData] = {
    if (klines.isEmpty) return List.empty
    klines.grouped(groupSize).map { group =>
      val open = group.head.open
      val close = group.last.close
      val high = group.map(_.high).max
      val low = group.map(_.low).min
      val volume = group.map(_.volume).sum
      KLineData(group.head.tradeTime, open, high, low, close, volume)
    }.toList
  }

  /**
   * 周期指标数据结构
   */
  case class PeriodMetrics(
                            open: BigDecimal,
                            close: BigDecimal,
                            high: BigDecimal,
                            low: BigDecimal,
                            changeRate: BigDecimal,
                            volume: Long,
                            volumeRatio: Int,
                            amplitude: BigDecimal,
                            upperShadow: BigDecimal,
                            lowerShadow: BigDecimal,
                            body: BigDecimal,
                            consecutiveYang: Int,
                            consecutiveYin: Int,
                            ma5: BigDecimal,
                            break5: Int,
                            ma10: BigDecimal,
                            break10: Int,
                            ma20: BigDecimal,
                            break20: Int,
                            ma30: BigDecimal,
                            break30: Int,
                            ma60: BigDecimal,
                            break60: Int,
                            ma120: BigDecimal,
                            break120: Int,
                            hasLowPoint: Int,
                            consecutiveLowPoint: Int,
                            hasHighPoint: Int,
                            consecutiveHighPoint: Int,
                            magicNine: Int,
                            limitUp: Int,
                            limitDown: Int
                          )

  /**
   * 计算周期指标
   */
  def calculatePeriodMetrics(
                              kline: KLineData,
                              currentIndex: Int,
                              allKlines: List[KLineData]
                            ): PeriodMetrics = {
    if (kline == null) return createEmptyPeriodMetrics()
    
    val open = kline.open
    val close = kline.close
    val high = kline.high
    val low = kline.low
    val volume = kline.volume

    val changeRate = if (open.compareTo(BigDecimal.ZERO) != 0) {
      close.subtract(open).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
    } else {
      BigDecimal.ZERO
    }

    val amplitude = if (open.compareTo(BigDecimal.ZERO) != 0) {
      high.subtract(low).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
    } else {
      BigDecimal.ZERO
    }

    val upperShadow = high.subtract(open.max(close))
    val lowerShadow = open.min(close).subtract(low)
    val body = close.subtract(open).abs()
    val volumeRatio = calculateVolumeRatio(allKlines, currentIndex)
    val (consecutiveYang, consecutiveYin) = calculateConsecutiveLines(allKlines, currentIndex)

    val ma5 = calculateMA(allKlines, currentIndex, 5)
    val ma10 = calculateMA(allKlines, currentIndex, 10)
    val ma20 = calculateMA(allKlines, currentIndex, 20)
    val ma30 = calculateMA(allKlines, currentIndex, 30)
    val ma60 = calculateMA(allKlines, currentIndex, 60)
    val ma120 = calculateMA(allKlines, currentIndex, 120)

    val break5 = if (close.compareTo(ma5) > 0) 1 else 0
    val break10 = if (close.compareTo(ma10) > 0) 1 else 0
    val break20 = if (close.compareTo(ma20) > 0) 1 else 0
    val break30 = if (close.compareTo(ma30) > 0) 1 else 0
    val break60 = if (close.compareTo(ma60) > 0) 1 else 0
    val break120 = if (close.compareTo(ma120) > 0) 1 else 0

    val (hasLowPoint, consecutiveLowPoint) = checkLowPoint(allKlines, currentIndex)
    val (hasHighPoint, consecutiveHighPoint) = checkHighPoint(allKlines, currentIndex)
    val magicNine = calculateMagicNine(allKlines, currentIndex)

    val prevClose = if (currentIndex > 0) allKlines(currentIndex - 1).close else open
    val limitUp = if (close.compareTo(prevClose.multiply(new BigDecimal("1.10"))) >= 0) 1 else 0
    val limitDown = if (close.compareTo(prevClose.multiply(new BigDecimal("0.90"))) <= 0) 1 else 0

    PeriodMetrics(
      open, close, high, low, changeRate, volume, volumeRatio, amplitude,
      upperShadow, lowerShadow, body, consecutiveYang, consecutiveYin,
      ma5, break5, ma10, break10, ma20, break20, ma30, break30, ma60, break60,
      ma120, break120, hasLowPoint, consecutiveLowPoint, hasHighPoint,
      consecutiveHighPoint, magicNine, limitUp, limitDown
    )
  }

  /**
   * 计算跨日均线（使用历史多天的 5 分钟 K 线）
   * 一天约 48 根 5 分钟 K 线
   */
  def calculateCrossDayMA(
                           currentKline: KLineData,
                           currentIndex: Int,
                           dailyKlines: List[KLineData],
                           dailyGroups: Map[String, List[KLineData]],
                           tradingDays: Seq[String],
                           period: Int
                         ): BigDecimal = {
    val tradeDateStr = dateFormat.get().format(currentKline.tradeTime)
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 0) return BigDecimal.ZERO

    // 需要的 K 线总数
    val totalNeeded = period
    // 当天已发生的 K 线数（从 0 到 currentIndex）
    val todayCount = currentIndex + 1

    if (todayCount >= totalNeeded) {
      // 当天数据足够，直接使用当天数据
      return calculateMA(dailyKlines, currentIndex, period)
    }

    // 需要从历史天数获取的 K 线数
    val neededFromHistory = totalNeeded - todayCount
    // 估算需要的天数（一天约 48 根 5 分钟 K 线）
    val daysNeeded = (neededFromHistory / 48) + 1

    // 收集历史 K 线（从后往前）
    val historicalCloses = new scala.collection.mutable.ListBuffer[BigDecimal]()

    // 先添加当天的收盘价
    historicalCloses ++= dailyKlines.take(currentIndex + 1).map(_.close)

    // 添加历史天的 K 线（从昨天往前）
    var daysAdded = 0
    var dayIdx = currentDateIndex - 1
    while (dayIdx >= 0 && historicalCloses.size < totalNeeded) {
      val histDay = tradingDays(dayIdx)
      val histKlines = dailyGroups(histDay)
      // 添加前一天的所有 K 线收盘价（从后往前添加，保持时间顺序）
      historicalCloses ++= histKlines.map(_.close)
      daysAdded += 1
      dayIdx -= 1
    }

    // 取最近的 period 根 K 线
    if (historicalCloses.size < period) {
      return BigDecimal.ZERO
    }

    val selectedCloses = historicalCloses.takeRight(period)
    val sum = selectedCloses.reduce(_ add _)
    sum.divide(new BigDecimal(period), 4, BigDecimal.ROUND_HALF_UP)
  }

  /**
   * 跨日量比计算（使用历史多天的成交量）
   */
  def calculateCrossDayVolumeRatio(
                                    kline: KLineData,
                                    currentIndex: Int,
                                    dailyKlines: List[KLineData],
                                    dailyGroups: Map[String, List[KLineData]],
                                    tradingDays: Seq[String]
                                  ): Int = {
    val tradeDateStr = dateFormat.get().format(kline.tradeTime)
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 0) return 1

    // 收集历史成交量（从后往前）
    val historicalVolumes = new scala.collection.mutable.ListBuffer[Long]()

    // 先添加当天的成交量
    historicalVolumes ++= dailyKlines.take(currentIndex + 1).map(_.volume)

    // 添加历史天的成交量（从昨天往前）
    var dayIdx = currentDateIndex - 1
    while (dayIdx >= 0 && historicalVolumes.size < 6) {
      val histDay = tradingDays(dayIdx)
      val histKlines = dailyGroups(histDay)
      historicalVolumes ++= histKlines.map(_.volume)
      dayIdx -= 1
    }

    if (historicalVolumes.size < 6) return 1

    val currentVolume = historicalVolumes.head
    val pastVolumes = historicalVolumes.tail.take(5)
    val avgPastVolume = pastVolumes.sum / 5
    if (avgPastVolume == 0) 1
    else (currentVolume.toDouble / avgPastVolume).round.toInt
  }

  /**
   * 跨日连续阳线/阴线计算
   */
  def calculateCrossDayConsecutiveLines(
                                         kline: KLineData,
                                         currentIndex: Int,
                                         dailyKlines: List[KLineData],
                                         dailyGroups: Map[String, List[KLineData]],
                                         tradingDays: Seq[String]
                                       ): (Int, Int) = {
    val tradeDateStr = dateFormat.get().format(kline.tradeTime)
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 0) return (0, 0)

    // 收集历史收盘价（从后往前）
    val historicalCloses = new scala.collection.mutable.ListBuffer[BigDecimal]()

    // 先添加当天的收盘价
    historicalCloses ++= dailyKlines.take(currentIndex + 1).map(_.close)

    // 添加历史天的收盘价（从昨天往前，使用每根 K 线的收盘价）
    var dayIdx = currentDateIndex - 1
    while (dayIdx >= 0) {
      val histDay = tradingDays(dayIdx)
      val histKlines = dailyGroups(histDay)
      historicalCloses ++= histKlines.map(_.close)
      dayIdx -= 1
    }

    if (historicalCloses.size < 2) return (0, 0)

    var yangCount = 0
    var yinCount = 0
    var done = false

    for (i <- 1 until historicalCloses.size if !done) {
      val currentClose = historicalCloses(i)
      val prevClose = historicalCloses(i - 1)
      val isYang = currentClose.compareTo(prevClose) > 0
      val isYin = currentClose.compareTo(prevClose) < 0

      if (isYang) {
        yangCount += 1
        if (yinCount > 0) done = true
      } else if (isYin) {
        yinCount += 1
        if (yangCount > 0) done = true
      }
    }
    (yangCount, yinCount)
  }

  /**
   * 跨日神奇九转计算
   */
  def calculateCrossDayMagicNine(
                                  kline: KLineData,
                                  currentIndex: Int,
                                  dailyKlines: List[KLineData],
                                  dailyGroups: Map[String, List[KLineData]],
                                  tradingDays: Seq[String]
                                ): Int = {
    val tradeDateStr = dateFormat.get().format(kline.tradeTime)
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 0) return 0

    // 收集历史收盘价（从后往前）
    val historicalCloses = new scala.collection.mutable.ListBuffer[BigDecimal]()

    // 先添加当天的收盘价
    historicalCloses ++= dailyKlines.take(currentIndex + 1).map(_.close)

    // 添加历史天的收盘价
    var dayIdx = currentDateIndex - 1
    while (dayIdx >= 0) {
      val histDay = tradingDays(dayIdx)
      val histKlines = dailyGroups(histDay)
      historicalCloses ++= histKlines.map(_.close)
      dayIdx -= 1
    }

    if (historicalCloses.size < 9) return 0

    // 转为 List 方便索引
    val closesList = historicalCloses.toList

    // 检查上涨序列（当前收盘价 > 4 根前的收盘价）
    var count = 0
    var i = 0
    while (i < 9 && i < closesList.size) {
      if (i >= 4) {
        if (closesList(i).compareTo(closesList(i - 4)) > 0) count += 1 else count = 0
      } else {
        count = 0
      }
      i += 1
    }
    if (count == 9) return 9

    // 检查下跌序列
    count = 0
    i = 0
    while (i < 9 && i < closesList.size) {
      if (i >= 4) {
        if (closesList(i).compareTo(closesList(i - 4)) < 0) count += 1 else count = 0
      } else {
        count = 0
      }
      i += 1
    }
    if (count == 9) return -9

    0
  }

  /**
   * 跨日涨跌停判断（使用历史收盘价）
   */
  def calculateCrossDayLimit(
                              kline: KLineData,
                              currentIndex: Int,
                              dailyKlines: List[KLineData],
                              dailyGroups: Map[String, List[KLineData]],
                              tradingDays: Seq[String]
                            ): (Int, Int) = {
    val tradeDateStr = dateFormat.get().format(kline.tradeTime)
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 0) return (0, 0)

    // 获取前一根 K 线的收盘价
    val prevClose = if (currentIndex > 0) {
      dailyKlines(currentIndex - 1).close
    } else if (currentDateIndex > 0) {
      // 当天第一根 K 线，使用昨天的最后一根收盘价
      val prevDay = tradingDays(currentDateIndex - 1)
      dailyGroups(prevDay).last.close
    } else {
      kline.open
    }

    val limitUp = if (kline.close.compareTo(prevClose.multiply(new BigDecimal("1.10"))) >= 0) 1 else 0
    val limitDown = if (kline.close.compareTo(prevClose.multiply(new BigDecimal("0.90"))) <= 0) 1 else 0
    (limitUp, limitDown)
  }

  /**
   * 使用跨日均线计算的周期指标
   */
  def calculatePeriodMetricsWithCrossDayMA(
                                            kline: KLineData,
                                            currentIndex: Int,
                                            allKlines: List[KLineData],
                                            dailyGroups: Map[String, List[KLineData]],
                                            tradingDays: Seq[String]
                                          ): PeriodMetrics = {
    if (kline == null) return createEmptyPeriodMetrics()

    val open = kline.open
    val close = kline.close
    val high = kline.high
    val low = kline.low
    val volume = kline.volume

    val changeRate = if (open.compareTo(BigDecimal.ZERO) != 0) {
      close.subtract(open).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
    } else {
      BigDecimal.ZERO
    }

    val amplitude = if (open.compareTo(BigDecimal.ZERO) != 0) {
      high.subtract(low).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
    } else {
      BigDecimal.ZERO
    }

    val upperShadow = high.subtract(open.max(close))
    val lowerShadow = open.min(close).subtract(low)
    val body = close.subtract(open).abs()

    // 使用跨日量比计算
    val volumeRatio = calculateCrossDayVolumeRatio(kline, currentIndex, allKlines, dailyGroups, tradingDays)
    // 使用跨日连续阳线/阴线计算
    val (consecutiveYang, consecutiveYin) = calculateCrossDayConsecutiveLines(kline, currentIndex, allKlines, dailyGroups, tradingDays)

    // 使用跨日均线计算
    val ma5 = calculateCrossDayMA(kline, currentIndex, allKlines, dailyGroups, tradingDays, 5)
    val ma10 = calculateCrossDayMA(kline, currentIndex, allKlines, dailyGroups, tradingDays, 10)
    val ma20 = calculateCrossDayMA(kline, currentIndex, allKlines, dailyGroups, tradingDays, 20)
    val ma30 = calculateCrossDayMA(kline, currentIndex, allKlines, dailyGroups, tradingDays, 30)
    val ma60 = calculateCrossDayMA(kline, currentIndex, allKlines, dailyGroups, tradingDays, 60)
    val ma120 = calculateCrossDayMA(kline, currentIndex, allKlines, dailyGroups, tradingDays, 120)

    val break5 = if (close.compareTo(ma5) > 0) 1 else 0
    val break10 = if (close.compareTo(ma10) > 0) 1 else 0
    val break20 = if (close.compareTo(ma20) > 0) 1 else 0
    val break30 = if (close.compareTo(ma30) > 0) 1 else 0
    val break60 = if (close.compareTo(ma60) > 0) 1 else 0
    val break120 = if (close.compareTo(ma120) > 0) 1 else 0

    val (hasLowPoint, consecutiveLowPoint) = checkLowPoint(allKlines, currentIndex)
    val (hasHighPoint, consecutiveHighPoint) = checkHighPoint(allKlines, currentIndex)

    // 使用跨日神奇九转计算
    val magicNine = calculateCrossDayMagicNine(kline, currentIndex, allKlines, dailyGroups, tradingDays)

    // 使用跨日涨跌停判断
    val (limitUp, limitDown) = calculateCrossDayLimit(kline, currentIndex, allKlines, dailyGroups, tradingDays)

    PeriodMetrics(
      open, close, high, low, changeRate, volume, volumeRatio, amplitude,
      upperShadow, lowerShadow, body, consecutiveYang, consecutiveYin,
      ma5, break5, ma10, break10, ma20, break20, ma30, break30, ma60, break60,
      ma120, break120, hasLowPoint, consecutiveLowPoint, hasHighPoint,
      consecutiveHighPoint, magicNine, limitUp, limitDown
    )
  }

  /**
   * 计算日周期指标
   */
  def calculateDayMetrics(
                           dayKline: KLineData,
                           tradingDays: Seq[String],
                           dailyGroups: Map[String, List[KLineData]]
                         ): PeriodMetrics = {
    if (dayKline == null || tradingDays.isEmpty) return createEmptyPeriodMetrics()

    val tradeDateStr = dateFormat.get().format(dayKline.tradeTime)
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 0) return createEmptyPeriodMetrics()

    val open = dayKline.open
    val close = dayKline.close
    val high = dayKline.high
    val low = dayKline.low
    val volume = dayKline.volume

    val changeRate = if (open.compareTo(BigDecimal.ZERO) != 0) {
      close.subtract(open).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
    } else {
      BigDecimal.ZERO
    }

    val amplitude = if (open.compareTo(BigDecimal.ZERO) != 0) {
      high.subtract(low).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
    } else {
      BigDecimal.ZERO
    }

    val upperShadow = high.subtract(open.max(close))
    val lowerShadow = open.min(close).subtract(low)
    val body = close.subtract(open).abs()
    val volumeRatio = 1
    val (consecutiveYang, consecutiveYin) = calculateConsecutiveDayLines(dailyGroups, tradeDateStr, tradingDays)

    val ma5 = calculateDayMA(dailyGroups, tradeDateStr, tradingDays, 5)
    val ma10 = calculateDayMA(dailyGroups, tradeDateStr, tradingDays, 10)
    val ma20 = calculateDayMA(dailyGroups, tradeDateStr, tradingDays, 20)
    val ma30 = calculateDayMA(dailyGroups, tradeDateStr, tradingDays, 30)
    val ma60 = calculateDayMA(dailyGroups, tradeDateStr, tradingDays, 60)
    val ma120 = calculateDayMA(dailyGroups, tradeDateStr, tradingDays, 120)

    val break5 = if (close.compareTo(ma5) > 0) 1 else 0
    val break10 = if (close.compareTo(ma10) > 0) 1 else 0
    val break20 = if (close.compareTo(ma20) > 0) 1 else 0
    val break30 = if (close.compareTo(ma30) > 0) 1 else 0
    val break60 = if (close.compareTo(ma60) > 0) 1 else 0
    val break120 = if (close.compareTo(ma120) > 0) 1 else 0

    val (hasLowPoint, consecutiveLowPoint) = checkDayLowPoint(dailyGroups, tradeDateStr, tradingDays)
    val (hasHighPoint, consecutiveHighPoint) = checkDayHighPoint(dailyGroups, tradeDateStr, tradingDays)
    val magicNine = calculateDayMagicNine(dailyGroups, tradeDateStr, tradingDays)

    val prevClose = if (currentDateIndex > 0) {
      val prevDay = tradingDays(currentDateIndex - 1)
      dailyGroups(prevDay).last.close
    } else {
      open
    }
    val limitUp = if (close.compareTo(prevClose.multiply(new BigDecimal("1.10"))) >= 0) 1 else 0
    val limitDown = if (close.compareTo(prevClose.multiply(new BigDecimal("0.90"))) <= 0) 1 else 0

    PeriodMetrics(
      open, close, high, low, changeRate, volume, volumeRatio, amplitude,
      upperShadow, lowerShadow, body, consecutiveYang, consecutiveYin,
      ma5, break5, ma10, break10, ma20, break20, ma30, break30, ma60, break60,
      ma120, break120, hasLowPoint, consecutiveLowPoint, hasHighPoint,
      consecutiveHighPoint, magicNine, limitUp, limitDown
    )
  }

  def calculateVolumeRatio(klines: List[KLineData], currentIndex: Int): Int = {
    if (currentIndex < 5) return 1
    val currentVolume = klines(currentIndex).volume
    val pastVolumes = klines.slice(currentIndex - 5, currentIndex).map(_.volume)
    val avgPastVolume = pastVolumes.sum / 5
    if (avgPastVolume == 0) 1
    else (currentVolume.toDouble / avgPastVolume).round.toInt
  }

  def calculateConsecutiveLines(klines: List[KLineData], currentIndex: Int): (Int, Int) = {
    if (currentIndex < 1 || klines.isEmpty) return (0, 0)
    var yangCount = 0
    var yinCount = 0
    var i = currentIndex
    var done = false
    while (i > 0 && !done) {
      val currentClose = klines(i).close
      val prevClose = klines(i - 1).close
      val isYang = currentClose.compareTo(prevClose) > 0
      val isYin = currentClose.compareTo(prevClose) < 0
      if (isYang) {
        yangCount += 1
        if (yinCount > 0) done = true
      } else if (isYin) {
        yinCount += 1
        if (yangCount > 0) done = true
      }
      if (!done) i -= 1
    }
    (yangCount, yinCount)
  }

  def calculateConsecutiveDayLines(
                                    dailyGroups: Map[String, List[KLineData]],
                                    tradeDateStr: String,
                                    tradingDays: Seq[String]
                                  ): (Int, Int) = {
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 1) return (0, 0)
    var yangCount = 0
    var yinCount = 0
    var i = currentDateIndex
    var done = false
    while (i > 0 && !done) {
      val day = tradingDays(i)
      val prevDay = tradingDays(i - 1)
      val dayClose = dailyGroups(day).last.close
      val prevDayClose = dailyGroups(prevDay).last.close
      val isYang = dayClose.compareTo(prevDayClose) > 0
      val isYin = dayClose.compareTo(prevDayClose) < 0
      if (isYang) {
        yangCount += 1
        if (yinCount > 0) done = true
      } else if (isYin) {
        yinCount += 1
        if (yangCount > 0) done = true
      }
      if (!done) i -= 1
    }
    (yangCount, yinCount)
  }

  def calculateMA(klines: List[KLineData], currentIndex: Int, period: Int): BigDecimal = {
    if (currentIndex < period - 1) return BigDecimal.ZERO
    val closes = klines.slice(currentIndex - period + 1, currentIndex + 1).map(_.close)
    val sum = closes.reduce(_ add _)
    sum.divide(new BigDecimal(period), 4, BigDecimal.ROUND_HALF_UP)
  }

  def calculateDayMA(
                      dailyGroups: Map[String, List[KLineData]],
                      tradeDateStr: String,
                      tradingDays: Seq[String],
                      period: Int
                    ): BigDecimal = {
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < period - 1) return BigDecimal.ZERO
    val closes = tradingDays.slice(currentDateIndex - period + 1, currentDateIndex + 1).map { day =>
      dailyGroups(day).last.close
    }
    val sum = closes.reduce(_ add _)
    sum.divide(new BigDecimal(period), 4, BigDecimal.ROUND_HALF_UP)
  }

  def checkLowPoint(klines: List[KLineData], currentIndex: Int): (Int, Int) = {
    if (currentIndex < 2 || currentIndex >= klines.size - 1) return (0, 0)
    val currentLow = klines(currentIndex).low
    val prevLow1 = klines(currentIndex - 1).low
    val prevLow2 = klines(currentIndex - 2).low
    val nextLow = klines(currentIndex + 1).low
    if (currentLow.compareTo(prevLow1) < 0 && currentLow.compareTo(prevLow2) < 0 &&
      currentLow.compareTo(nextLow) < 0) {
      (1, 1)
    } else {
      (0, 0)
    }
  }

  def checkDayLowPoint(
                        dailyGroups: Map[String, List[KLineData]],
                        tradeDateStr: String,
                        tradingDays: Seq[String]
                      ): (Int, Int) = {
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 2 || currentDateIndex >= tradingDays.size - 1) return (0, 0)
    val currentDayLow = dailyGroups(tradeDateStr).map(_.low).min
    val prevDayLow1 = dailyGroups(tradingDays(currentDateIndex - 1)).map(_.low).min
    val prevDayLow2 = dailyGroups(tradingDays(currentDateIndex - 2)).map(_.low).min
    val nextDayLow = dailyGroups(tradingDays(currentDateIndex + 1)).map(_.low).min
    if (currentDayLow.compareTo(prevDayLow1) < 0 && currentDayLow.compareTo(prevDayLow2) < 0 &&
      currentDayLow.compareTo(nextDayLow) < 0) {
      (1, 1)
    } else {
      (0, 0)
    }
  }

  def checkHighPoint(klines: List[KLineData], currentIndex: Int): (Int, Int) = {
    if (currentIndex < 2 || currentIndex >= klines.size - 1) return (0, 0)
    val currentHigh = klines(currentIndex).high
    val prevHigh1 = klines(currentIndex - 1).high
    val prevHigh2 = klines(currentIndex - 2).high
    val nextHigh = klines(currentIndex + 1).high
    if (currentHigh.compareTo(prevHigh1) > 0 && currentHigh.compareTo(prevHigh2) > 0 &&
      currentHigh.compareTo(nextHigh) > 0) {
      (1, 1)
    } else {
      (0, 0)
    }
  }

  def checkDayHighPoint(
                         dailyGroups: Map[String, List[KLineData]],
                         tradeDateStr: String,
                         tradingDays: Seq[String]
                       ): (Int, Int) = {
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 2 || currentDateIndex >= tradingDays.size - 1) return (0, 0)
    val currentDayHigh = dailyGroups(tradeDateStr).map(_.high).max
    val prevDayHigh1 = dailyGroups(tradingDays(currentDateIndex - 1)).map(_.high).max
    val prevDayHigh2 = dailyGroups(tradingDays(currentDateIndex - 2)).map(_.high).max
    val nextDayHigh = dailyGroups(tradingDays(currentDateIndex + 1)).map(_.high).max
    if (currentDayHigh.compareTo(prevDayHigh1) > 0 && currentDayHigh.compareTo(prevDayHigh2) > 0 &&
      currentDayHigh.compareTo(nextDayHigh) > 0) {
      (1, 1)
    } else {
      (0, 0)
    }
  }

  def calculateMagicNine(klines: List[KLineData], currentIndex: Int): Int = {
    if (currentIndex < 8) return 0
    var count = 0
    var i = currentIndex
    while (i >= currentIndex - 8) {
      if (i >= 4) {
        if (klines(i).close.compareTo(klines(i - 4).close) > 0) count += 1 else count = 0
      } else {
        count = 0
      }
      i -= 1
    }
    if (count == 9) return 9
    count = 0
    i = currentIndex
    while (i >= currentIndex - 8) {
      if (i >= 4) {
        if (klines(i).close.compareTo(klines(i - 4).close) < 0) count += 1 else count = 0
      } else {
        count = 0
      }
      i -= 1
    }
    if (count == 9) -9 else 0
  }

  def calculateDayMagicNine(
                             dailyGroups: Map[String, List[KLineData]],
                             tradeDateStr: String,
                             tradingDays: Seq[String]
                           ): Int = {
    val currentDateIndex = tradingDays.indexOf(tradeDateStr)
    if (currentDateIndex < 8) return 0
    var count = 0
    var i = currentDateIndex
    while (i >= currentDateIndex - 8) {
      if (i >= 4) {
        val currentClose = dailyGroups(tradingDays(i)).last.close
        val prevClose4 = dailyGroups(tradingDays(i - 4)).last.close
        if (currentClose.compareTo(prevClose4) > 0) count += 1 else count = 0
      } else {
        count = 0
      }
      i -= 1
    }
    if (count == 9) return 9
    count = 0
    i = currentDateIndex
    while (i >= currentDateIndex - 8) {
      if (i >= 4) {
        val currentClose = dailyGroups(tradingDays(i)).last.close
        val prevClose4 = dailyGroups(tradingDays(i - 4)).last.close
        if (currentClose.compareTo(prevClose4) < 0) count += 1 else count = 0
      } else {
        count = 0
      }
      i -= 1
    }
    if (count == 9) -9 else 0
  }

  def calculateTargetsAndSubsequent(
                                     currentKline: KLineData,
                                     allKlines: List[KLineData],
                                     currentIndex: Int
                                   ): ((Int, Int, Int), (Int, Int, Int), BigDecimal, BigDecimal) = {
    val currentHigh = currentKline.high
    val currentLow = currentKline.low
    val futureKlines = allKlines.slice(currentIndex + 1, allKlines.size)
    if (futureKlines.isEmpty) {
      return ((0, 0, 0), (0, 0, 0), currentHigh, currentLow)
    }
    val subsequentHigh = futureKlines.map(_.high).max
    val subsequentLow = futureKlines.map(_.low).min
    // 使用 scala.math.BigDecimal 支持运算符
    val highBD = scala.math.BigDecimal(currentHigh)
    val lowBD = scala.math.BigDecimal(currentLow)
    val subsequentHighBD = scala.math.BigDecimal(subsequentHigh)
    val subsequentLowBD = scala.math.BigDecimal(subsequentLow)
    val buyTarget05: Int = if (subsequentHighBD >= highBD * 1.005) 1 else 0
    val buyTarget1: Int = if (subsequentHighBD >= highBD * 1.01) 1 else 0
    val buyTarget15: Int = if (subsequentHighBD >= highBD * 1.015) 1 else 0
    val sellTarget05: Int = if (subsequentLowBD <= lowBD * 0.995) 1 else 0
    val sellTarget1: Int = if (subsequentLowBD <= lowBD * 0.99) 1 else 0
    val sellTarget15: Int = if (subsequentLowBD <= lowBD * 0.985) 1 else 0
    ((buyTarget05, buyTarget1, buyTarget15), (sellTarget05, sellTarget1, sellTarget15), subsequentHigh, subsequentLow)
  }

  def
  createEmptyPeriodMetrics(): PeriodMetrics = {
    PeriodMetrics(
      BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO, 0L,
      0, BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO, BigDecimal.ZERO,
      0, 0, BigDecimal.ZERO, 0, BigDecimal.ZERO, 0, BigDecimal.ZERO, 0, BigDecimal.ZERO, 0,
      BigDecimal.ZERO, 0, BigDecimal.ZERO, 0, 0, 0, 0, 0, 0, 0, 0
    )
  }
}
