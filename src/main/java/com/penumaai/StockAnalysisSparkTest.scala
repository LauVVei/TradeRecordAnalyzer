package com.penumaai

import org.apache.spark.sql.{SparkSession, Row}
import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.math.BigDecimal

object StockAnalysisSparkTest {

  val inputDateFormat: java.lang.ThreadLocal[SimpleDateFormat] = new java.lang.ThreadLocal[SimpleDateFormat] {
    override def initialValue(): SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
  }
  val dateFormat: java.lang.ThreadLocal[SimpleDateFormat] = new java.lang.ThreadLocal[SimpleDateFormat] {
    override def initialValue(): SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd")
  }
  val timeFormat: java.lang.ThreadLocal[SimpleDateFormat] = new java.lang.ThreadLocal[SimpleDateFormat] {
    override def initialValue(): SimpleDateFormat = new SimpleDateFormat("HH:mm:ss")
  }

  case class KLineData(tradeTime: Timestamp, open: BigDecimal, high: BigDecimal, low: BigDecimal, close: BigDecimal, volume: Long)
  case class TestResult(stockCode: String, tradeDate: String, tradeTime: String, indicatorName: String, expected: String, actual: String, passed: Boolean, msg: String = "")

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("StockAnalysisSparkTest").master("local[*]").config("spark.sql.adaptive.enabled", "true").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try {
      println("=" * 80)
      println("股票分析指标验证测试程序")
      println("=" * 80)

      val inputPath = args.lift(0).getOrElse("test.data")
      val resultPath = args.lift(1).getOrElse("output/stock_analysis_result")
      println(s"输入文件：$inputPath\n结果文件：$resultPath")

      println("\n[步骤 1] 读取原始数据...")
      val rawData = readRawData(inputPath)
      println(s"成功读取 ${rawData.size} 只股票数据")

      println("\n[步骤 2] 读取结果文件...")
      val resultDf = spark.read.option("header", "true").option("inferSchema", "true").csv(resultPath)
      println(s"成功读取 ${resultDf.count()} 条结果记录")

      println("\n[步骤 3] 执行指标验证测试...")
      val allResults = new scala.collection.mutable.ListBuffer[TestResult]()

      rawData.foreach { case ((stockCode, stockName), klines) =>
        println(s"\n测试股票：$stockCode ($stockName), K 线数量：${klines.size}")
        val dailyGroups = klines.groupBy(k => dateFormat.get().format(k.tradeTime))
        
        dailyGroups.foreach { case (tradeDateStr, dailyKlines) =>
          val sortedKlines = dailyKlines.sortBy(_.tradeTime.getTime)
          val results = verifyIndicators(stockCode, tradeDateStr, sortedKlines, resultDf, spark)
          allResults ++= results
          val passed = results.count(_.passed)
          val failed = results.count(!_.passed)
          if (failed > 0) println(s"  $tradeDateStr: 通过=$passed, 失败=$failed")
        }
      }

      println("\n" + "=" * 80)
      val total = allResults.size
      val passed = allResults.count(_.passed)
      val failed = allResults.count(!_.passed)
      val rate = if (total > 0) passed.toDouble / total * 100 else 0.0
      println(s"总测试数：$total, 通过：$passed, 失败：$failed, 通过率：$rate%.2f%%")

      if (failed > 0) {
        println("\n失败的测试 (前 20 条):")
        allResults.filter(!_.passed).take(20).foreach(r => println(s"  ${r.stockCode} ${r.tradeDate} ${r.tradeTime} | ${r.indicatorName} | 期望=${r.expected}, 实际=${r.actual}"))
        saveFailed(allResults.filter(!_.passed).toSeq, resultPath + "_test_failed.csv")
      } else {
        println("\n✓ 所有测试通过！")
      }
      println("=" * 80)
    } catch {
      case e: Exception => println(s"错误：${e.getMessage}"); e.printStackTrace()
    } finally { spark.stop() }
  }

  def readRawData(inputPath: String): Map[(String, String), List[KLineData]] = {
    val lines = scala.io.Source.fromFile(inputPath).getLines().toList
    lines.flatMap { line =>
      try {
        val parts = line.split("`", 3)
        if (parts.length >= 3) {
          val stockCode = parts(0).trim
          val stockName = parts(1).trim
          implicit val formats = org.json4s.DefaultFormats
          val klineList = org.json4s.jackson.JsonMethods.parse(parts(2).trim).extract[List[Map[String, String]]]
          val klineData = klineList.flatMap { item =>
            val day = item.getOrElse("day", "")
            if (day.nonEmpty) Some(KLineData(
              new Timestamp(inputDateFormat.get().parse(day).getTime),
              new BigDecimal(item.getOrElse("open", "0")),
              new BigDecimal(item.getOrElse("high", "0")),
              new BigDecimal(item.getOrElse("low", "0")),
              new BigDecimal(item.getOrElse("close", "0")),
              item.getOrElse("volume", "0").toLong
            )) else None
          }.sortBy(_.tradeTime.getTime)
          if (klineData.nonEmpty) Some(((stockCode, stockName), klineData)) else None
        } else None
      } catch { case _: Exception => None }
    }.toMap
  }

  def verifyIndicators(stockCode: String, tradeDateStr: String, klines: List[KLineData], resultDf: org.apache.spark.sql.DataFrame, spark: SparkSession): Seq[TestResult] = {
    import spark.implicits._
    val results = new scala.collection.mutable.ListBuffer[TestResult]()
    val rows = resultDf.filter($"stockCode" === stockCode && $"tradeDate" === tradeDateStr).collect()
    if (rows.isEmpty) return Seq.empty

    klines.zipWithIndex.foreach { case (kline, idx) =>
      val timeStr = timeFormat.get().format(kline.tradeTime)
      rows.find(r => r.getAs[Timestamp]("tradeTime") != null && timeFormat.get().format(r.getAs[Timestamp]("tradeTime")) == timeStr).foreach { row =>
        results ++= verifyP5(stockCode, tradeDateStr, timeStr, kline, idx, klines, row)
      }
    }
    results.toSeq
  }

  def verifyP5(stockCode: String, tradeDateStr: String, tradeTimeStr: String, kline: KLineData, idx: Int, allKlines: List[KLineData], row: Row): Seq[TestResult] = {
    val buf = new scala.collection.mutable.ListBuffer[TestResult]()
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_open", kline.open, get(row, "p5_open"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_close", kline.close, get(row, "p5_close"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_high", kline.high, get(row, "p5_high"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_low", kline.low, get(row, "p5_low"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_volume", kline.volume, get(row, "p5_volume"))
    
    val changeRate = if (kline.open.compareTo(BigDecimal.ZERO) != 0) kline.close.subtract(kline.open).divide(kline.open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100")) else BigDecimal.ZERO
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_change_rate", changeRate, get(row, "p5_change_rate"), 0.01)
    
    val amplitude = if (kline.open.compareTo(BigDecimal.ZERO) != 0) kline.high.subtract(kline.low).divide(kline.open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100")) else BigDecimal.ZERO
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_amplitude", amplitude, get(row, "p5_amplitude"), 0.01)
    
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_upper_shadow", kline.high.subtract(kline.open.max(kline.close)), get(row, "p5_upper_shadow"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_lower_shadow", kline.open.min(kline.close).subtract(kline.low), get(row, "p5_lower_shadow"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_body", kline.close.subtract(kline.open).abs(), get(row, "p5_body"))
    
    val vr = if (idx < 5) 1 else { val past = allKlines.slice(idx - 5, idx).map(_.volume).sum / 5; if (past == 0) 1 else (kline.volume.toDouble / past).round.toInt }
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_volume_ratio", vr, get(row, "p5_volume_ratio"))
    
    val (yang, yin) = calcConsecutive(allKlines, idx)
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_consecutive_yang", yang, get(row, "p5_consecutive_yang"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_consecutive_yin", yin, get(row, "p5_consecutive_yin"))
    
    val ma5 = calcMA(allKlines, idx, 5)
    val ma10 = calcMA(allKlines, idx, 10)
    val ma20 = calcMA(allKlines, idx, 20)
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_ma5", ma5, get(row, "p5_ma5"), 0.01)
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_ma10", ma10, get(row, "p5_ma10"), 0.01)
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_ma20", ma20, get(row, "p5_ma20"), 0.01)
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_break5", if (kline.close.compareTo(ma5) > 0) 1 else 0, get(row, "p5_break5"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_break10", if (kline.close.compareTo(ma10) > 0) 1 else 0, get(row, "p5_break10"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_break20", if (kline.close.compareTo(ma20) > 0) 1 else 0, get(row, "p5_break20"))
    
    val (hasLow, _) = checkLow(allKlines, idx)
    val (hasHigh, _) = checkHigh(allKlines, idx)
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_has_low_point", hasLow, get(row, "p5_has_low_point"))
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_has_high_point", hasHigh, get(row, "p5_has_high_point"))
    
    buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_magic_nine", calcMagicNine(allKlines, idx), get(row, "p5_magic_nine"))
    
    if (idx > 0) {
      val prev = allKlines(idx - 1).close
      buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_limit_up", if (kline.close.compareTo(prev.multiply(new BigDecimal("1.10"))) >= 0) 1 else 0, get(row, "p5_limit_up"))
      buf += cmp(stockCode, tradeDateStr, tradeTimeStr, "p5_limit_down", if (kline.close.compareTo(prev.multiply(new BigDecimal("0.90"))) <= 0) 1 else 0, get(row, "p5_limit_down"))
    }
    buf.toSeq
  }

  def cmp(stockCode: String, tradeDateStr: String, tradeTimeStr: String, name: String, exp: Any, act: Any, tol: Double = 0.0): TestResult = {
    def toStr(x: Any): String = if (x == null) "null" else x.toString

    // 尝试转换为字符串比较
    val eStr = toStr(exp)
    val aStr = toStr(act)

    // 对于数字类型，尝试解析为 Double 进行容差比较
    val passed = try {
      val eNum = eStr.toDouble
      val aNum = aStr.toDouble
      if (tol > 0) Math.abs(eNum - aNum) <= tol else eNum == aNum
    } catch {
      case _: Exception => eStr == aStr  // 非数字类型直接字符串比较
    }

    TestResult(stockCode, tradeDateStr, tradeTimeStr, name, eStr, aStr, passed, if (!passed) s"期望=$exp, 实际=$act" else "")
  }

  def get(row: Row, col: String): Any = { val i = row.fieldIndex(col); if (row.isNullAt(i)) null else row.get(i) }
  def calcMA(klines: List[KLineData], idx: Int, n: Int): BigDecimal = if (idx < n - 1) BigDecimal.ZERO else { val s = klines.slice(idx - n + 1, idx + 1).map(_.close).reduce(_ add _); s.divide(new BigDecimal(n), 4, BigDecimal.ROUND_HALF_UP) }
  def calcConsecutive(klines: List[KLineData], idx: Int): (Int, Int) = {
    if (idx < 1) return (0, 0)
    var (y, n) = (0, 0); var i = idx; var done = false
    while (i > 0 && !done) { val c = klines(i).close.compareTo(klines(i - 1).close); if (c > 0) { y += 1; if (n > 0) done = true } else if (c < 0) { n += 1; if (y > 0) done = true }; if (!done) i -= 1 }
    (y, n)
  }
  def checkLow(klines: List[KLineData], idx: Int): (Int, Int) = {
    if (idx < 2 || idx >= klines.size - 1) return (0, 0)
    val c = klines(idx).low; if (c.compareTo(klines(idx - 1).low) < 0 && c.compareTo(klines(idx - 2).low) < 0 && c.compareTo(klines(idx + 1).low) < 0) (1, 1) else (0, 0)
  }
  def checkHigh(klines: List[KLineData], idx: Int): (Int, Int) = {
    if (idx < 2 || idx >= klines.size - 1) return (0, 0)
    val c = klines(idx).high; if (c.compareTo(klines(idx - 1).high) > 0 && c.compareTo(klines(idx - 2).high) > 0 && c.compareTo(klines(idx + 1).high) > 0) (1, 1) else (0, 0)
  }
  def calcMagicNine(klines: List[KLineData], idx: Int): Int = {
    if (idx < 8) return 0
    var (c, i) = (0, idx)
    while (i >= idx - 8) { if (i >= 4) { if (klines(i).close.compareTo(klines(i - 4).close) > 0) c += 1 else c = 0 } else c = 0; i -= 1 }
    if (c == 9) return 9; c = 0; i = idx
    while (i >= idx - 8) { if (i >= 4) { if (klines(i).close.compareTo(klines(i - 4).close) < 0) c += 1 else c = 0 } else c = 0; i -= 1 }
    if (c == 9) -9 else 0
  }
  def saveFailed(results: Seq[TestResult], path: String): Unit = {
    val w = new java.io.PrintWriter(path)
    try { w.println("stockCode,tradeDate,tradeTime,indicatorName,expected,actual,message"); results.foreach(r => w.println(s"${r.stockCode},${r.tradeDate},${r.tradeTime},${r.indicatorName},${r.expected},${r.actual},${r.msg}")) }
    finally w.close()
    println(s"失败详情已保存到：$path")
  }
}
