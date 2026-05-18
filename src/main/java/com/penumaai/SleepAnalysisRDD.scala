package com.penumaai

import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, DataFrame}
import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util.{Date, Properties}
import java.math.BigDecimal
import scala.collection.mutable.ListBuffer

/**
 * 睡眠分析：基于距离数据识别在床/离床状态
 * 使用30秒Epoch作为分析单元，符合PSG临床标准
 * 改进版：包含状态平滑处理和完整的判定逻辑
 */
object SleepAnalysisRDD {

  // 数据库配置
  val postgresUrl = sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
  val postgresUsername = sys.env.getOrElse("POSTGRES_USER", "postgres")
  val postgresPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "")
  val tableName = "leigan_data"

  // 分析参数配置
  val EPOCH_DURATION = 30 // 30秒一个Epoch
  val BASELINE_DURATION = 30 * 60 // 30分钟用于计算基准
  val STABLE_DURATION = 10 * 60 // 10分钟稳定时段
  val IN_BED_STD_MULTIPLIER = 5 // 在床状态的标准差倍数
  val OUT_OF_BED_STD_MULTIPLIER = 10 // 离床状态的标准差倍数
  val MOVE_THRESHOLD = 15.0 // 体动阈值，低于此值认为是稳定状态
  val INVALID_DATA_RATIO_THRESHOLD = 0.8 // 无效数据比例阈值

  // 日期时间格式
  val datetimeFormat = new SimpleDateFormat("yyyyMMddHHmmss")

  case class SleepRecord(dev_id: String, range: Double, move: Double,
                         heart: Double, resp: Double, datetime: String, timestamp: Long)

  case class EpochAnalysis(dev_id: String,
                           epoch_start: Long,
                           epoch_end: Long,
                           range_median: Double,
                           move_avg: Double,
                           heart_avg: Double,
                           resp_avg: Double,
                           in_bed: Boolean, // 初步判定结果
                           final_in_bed: Boolean, // 平滑后的最终结果
                           range_baseline: Double,
                           range_std_dev: Double,
                           data_points: Int,
                           invalid_data_ratio: Double, // 无效数据比例
                           classification_reason: String) // 分类原因

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("SleepAnalysisRDD")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      println("开始睡眠分析...")
      println("=" * 50)

      // 读取数据
      val sleepDataRDD = readSleepData(spark)
      val totalRecords = sleepDataRDD.count()
      println(s"成功读取数据量: $totalRecords")

      if (totalRecords == 0) {
        println("没有读取到数据，请检查数据库连接和数据结构")
        spark.stop()
        return
      }

      // 显示样本数据和统计信息
      showDataStatistics(spark, sleepDataRDD)

      // 按设备ID分组分析
      val deviceGroups = sleepDataRDD.groupBy(_.dev_id)
      val deviceCount = deviceGroups.count()
      println(s"\n发现 $deviceCount 个设备需要分析")

      // 对每个设备进行分析
      val analysisResults = deviceGroups.flatMap { case (devId, records) =>
        println(s"\n" + "="*30)
        analyzeDeviceSleep(devId, records.toList.sortBy(_.timestamp))
      }

      // 缓存结果以提高性能
      analysisResults.cache()

      // 显示详细分析结果
      showAnalysisResults(analysisResults)

      // 保存结果到CSV文件
      saveResultsToCSV(spark, analysisResults)

      analysisResults.unpersist()

    } catch {
      case e: Exception =>
        println(s"发生错误: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
      println("\n分析完成，Spark会话已关闭")
    }
  }

  /**
   * 显示数据统计信息
   */
  def showDataStatistics(spark: SparkSession, sleepDataRDD: RDD[SleepRecord]): Unit = {
    // 显示前5条样本数据
    println("\n=== 前5条样本数据 ===")
    sleepDataRDD.take(5).foreach { record =>
      val timeStr = new Timestamp(record.timestamp * 1000)
      println(f"设备: ${record.dev_id}%-15s 距离: ${record.range}%6.1f 体动: ${record.move}%5.1f 心率: ${record.heart}%5.1f 时间: $timeStr")
    }

    // 基本统计
    val ranges = sleepDataRDD.map(_.range)
    val moves = sleepDataRDD.map(_.move)
    val hearts = sleepDataRDD.map(_.heart)

    if (ranges.count() > 0) {
      println("\n=== 数据统计 ===")
      println(f"距离统计 - 最小值: ${ranges.min()}%6.1f, 最大值: ${ranges.max()}%6.1f, 平均值: ${ranges.mean()}%6.1f")
      println(f"体动统计 - 最小值: ${moves.min()}%6.1f, 最大值: ${moves.max()}%6.1f, 平均值: ${moves.mean()}%6.1f")
      println(f"心率统计 - 最小值: ${hearts.min()}%6.1f, 最大值: ${hearts.max()}%6.1f, 平均值: ${hearts.mean()}%6.1f")
    }

    // 设备统计
    val deviceStats = sleepDataRDD.map(record => (record.dev_id, 1))
      .reduceByKey(_ + _)
      .collect()
      .sortBy(-_._2)

    println("\n=== 设备数据分布 ===")
    deviceStats.foreach { case (devId, count) =>
      println(f"设备: $devId%-15s 数据点数: $count%6d")
    }
  }

  /**
   * 读取睡眠数据
   */
  def readSleepData(spark: SparkSession): RDD[SleepRecord] = {
    val connectionProperties = new Properties()
    connectionProperties.setProperty("user", postgresUsername)
    connectionProperties.setProperty("password", postgresPassword)
    connectionProperties.setProperty("driver", "org.postgresql.Driver")

    try {
      println("连接数据库并读取数据...")

      val df = spark.read
        .jdbc(postgresUrl, tableName, connectionProperties)
        .limit(1000000)

      println("数据库表结构:")
      df.printSchema()

      // 显示前3行数据以便调试
      println("前3行原始数据:")
      df.show(3, false)

      val resultRDD = df.rdd.flatMap { row =>
        parseStructuredRecord(row)
      }.filter(record => record.dev_id.nonEmpty && record.timestamp > 0)

      println(s"成功解析记录数: ${resultRDD.count()}")
      resultRDD

    } catch {
      case e: Exception =>
        println(s"数据读取错误: ${e.getMessage}")
        e.printStackTrace()
        spark.sparkContext.emptyRDD[SleepRecord]
    }
  }

  /**
   * 解析结构化记录
   */
  def parseStructuredRecord(row: Row): Option[SleepRecord] = {
    try {
      // 获取dev_id
      val dev_id = try {
        if (!row.isNullAt(row.fieldIndex("dev_id"))) {
          row.getString(row.fieldIndex("dev_id"))
        } else {
          ""
        }
      } catch {
        case e: Exception =>
          println(s"读取dev_id错误: ${e.getMessage}")
          ""
      }

      // 获取数值字段
      val range = getNumericFieldAsDouble(row, "range")
      val move = getNumericFieldAsDouble(row, "move")
      val heart = getNumericFieldAsDouble(row, "heart")
      val resp = getNumericFieldAsDouble(row, "resp")

      // 获取datetime
      val datetime = try {
        if (!row.isNullAt(row.fieldIndex("datetime"))) {
          row.getString(row.fieldIndex("datetime"))
        } else {
          ""
        }
      } catch {
        case e: Exception =>
          println(s"读取datetime错误: ${e.getMessage}")
          ""
      }

      // 解析时间戳
      val timestamp = parseTimestamp(datetime, row)

      if (dev_id.nonEmpty && timestamp > 0) {
        Some(SleepRecord(dev_id, range, move, heart, resp, datetime, timestamp))
      } else {
        if (dev_id.isEmpty) println("dev_id为空")
        if (timestamp <= 0) println(s"时间戳无效: $timestamp")
        None
      }
    } catch {
      case e: Exception =>
        println(s"记录解析错误: ${e.getMessage}")
        e.printStackTrace()
        None
    }
  }

  /**
   * 获取数值字段并转换为Double
   */
  def getNumericFieldAsDouble(row: Row, fieldName: String): Double = {
    try {
      if (!row.isNullAt(row.fieldIndex(fieldName))) {
        row.getAs[Any](fieldName) match {
          case bd: java.math.BigDecimal =>
            bd.doubleValue()
          case d: Double =>
            d
          case f: Float =>
            f.toDouble
          case i: Int =>
            i.toDouble
          case l: Long =>
            l.toDouble
          case s: String =>
            try {
              s.toDouble
            } catch {
              case _: Exception => 0.0
            }
          case other =>
            println(s"字段 $fieldName 的未知类型: ${other.getClass.getName}, 值: $other")
            0.0
        }
      } else {
        0.0
      }
    } catch {
      case e: Exception =>
        println(s"读取数值字段 $fieldName 错误: ${e.getMessage}")
        0.0
    }
  }

  /**
   * 解析时间戳
   */
  def parseTimestamp(datetime: String, row: Row): Long = {
    if (datetime != null && datetime.length == 14) {
      try {
        val date = datetimeFormat.parse(datetime)
        date.getTime / 1000
      } catch {
        case e: Exception =>
          parseAlternativeTimestamp(row)
      }
    } else {
      parseAlternativeTimestamp(row)
    }
  }

  /**
   * 解析备选时间戳字段
   */
  def parseAlternativeTimestamp(row: Row): Long = {
    try {
      if (!row.isNullAt(row.fieldIndex("t_s"))) {
        row.getAs[Any]("t_s") match {
          case t: Timestamp =>
            t.getTime / 1000
          case d: java.sql.Date =>
            d.getTime / 1000
          case s: String =>
            try {
              if (s.length == 10) {
                new SimpleDateFormat("yyyy-MM-dd").parse(s).getTime / 1000
              } else {
                System.currentTimeMillis() / 1000
              }
            } catch {
              case e: Exception =>
                System.currentTimeMillis() / 1000
            }
          case other =>
            System.currentTimeMillis() / 1000
        }
      } else {
        System.currentTimeMillis() / 1000
      }
    } catch {
      case e: Exception =>
        System.currentTimeMillis() / 1000
    }
  }

  /**
   * 分析单个设备的睡眠数据
   */
  def analyzeDeviceSleep(devId: String, records: List[SleepRecord]): List[EpochAnalysis] = {
    if (records.isEmpty) {
      println(s"设备 $devId 无有效数据")
      return List.empty
    }

    val sortedRecords = records.sortBy(_.timestamp)
    val startTime = new Timestamp(sortedRecords.head.timestamp * 1000)
    val endTime = new Timestamp(sortedRecords.last.timestamp * 1000)
    val durationMinutes = (sortedRecords.last.timestamp - sortedRecords.head.timestamp) / 60.0

    println(s"分析设备: $devId")
    println(s"数据点数: ${sortedRecords.size}")
    println(s"时间范围: $startTime 至 $endTime")
    println(f"持续时间: $durationMinutes%.1f 分钟")

    // 1. 计算在床基准距离
    val (baseline, stdDev) = calculateRangeBaseline(sortedRecords)
    println(f"基准距离: $baseline%.1f, 标准差: $stdDev%.1f")
    println(f"在床范围: [${baseline - IN_BED_STD_MULTIPLIER * stdDev}%.1f, ${baseline + IN_BED_STD_MULTIPLIER * stdDev}%.1f]")
    println(f"离床阈值: <${baseline - OUT_OF_BED_STD_MULTIPLIER * stdDev}%.1f 或 >${baseline + OUT_OF_BED_STD_MULTIPLIER * stdDev}%.1f")

    // 2. 将数据分割为30秒Epoch
    val epochs = splitIntoEpochs(sortedRecords)
    println(s"Epoch数量: ${epochs.size}")

    // 3. 分析每个Epoch的初步状态
    val preliminaryResults = epochs.zipWithIndex.map { case (epochRecords, index) =>
      analyzeEpoch(epochRecords, devId, baseline, stdDev)
    }

    // 4. 状态平滑处理
    val smoothedResults = applyStateSmoothing(preliminaryResults)

    // 显示该设备的前5个Epoch结果
    if (smoothedResults.nonEmpty) {
      println(s"设备 $devId 前5个Epoch分析结果:")
      smoothedResults.take(5).foreach { epoch =>
        val status = if (epoch.final_in_bed) "在床" else "离床"
        val timeStr = new Timestamp(epoch.epoch_start * 1000)
        println(f"  $timeStr - 状态: $status%-4s 原因: ${epoch.classification_reason}%-20s 距离: ${epoch.range_median}%5.1f")
      }
    }

    smoothedResults
  }

  /**
   * 分析单个Epoch的状态
   */
  def analyzeEpoch(epochRecords: List[SleepRecord], devId: String, baseline: Double, stdDev: Double): EpochAnalysis = {
    val rangeValues = epochRecords.map(_.range)
    val moveValues = epochRecords.map(_.move)
    val heartValues = epochRecords.map(_.heart)
    val respValues = epochRecords.map(_.resp)

    val rangeMedian = median(rangeValues)
    val moveAvg = if (moveValues.nonEmpty) moveValues.sum / moveValues.size else 0.0
    val heartAvg = if (heartValues.nonEmpty) heartValues.sum / heartValues.size else 0.0
    val respAvg = if (respValues.nonEmpty) respValues.sum / respValues.size else 0.0

    // 计算无效数据比例（距离为0或异常值）
    val invalidDataCount = rangeValues.count(range => range <= 0 || range > 1000)
    val invalidDataRatio = if (rangeValues.nonEmpty) invalidDataCount.toDouble / rangeValues.size else 1.0

    // 初步判定在床状态
    val (inBed, reason) = classifyEpoch(rangeMedian, invalidDataRatio, baseline, stdDev)

    EpochAnalysis(
      dev_id = devId,
      epoch_start = epochRecords.head.timestamp,
      epoch_end = epochRecords.last.timestamp,
      range_median = rangeMedian,
      move_avg = moveAvg,
      heart_avg = heartAvg,
      resp_avg = respAvg,
      in_bed = inBed, // 初步判定
      final_in_bed = inBed, // 初始时与初步判定相同
      range_baseline = baseline,
      range_std_dev = stdDev,
      data_points = epochRecords.size,
      invalid_data_ratio = invalidDataRatio,
      classification_reason = reason
    )
  }

  /**
   * 分类Epoch状态
   */
  def classifyEpoch(rangeMedian: Double, invalidDataRatio: Double, baseline: Double, stdDev: Double): (Boolean, String) = {
    // 规则1: 无效数据比例过高 -> 离床
    if (invalidDataRatio >= INVALID_DATA_RATIO_THRESHOLD) {
      return (false, s"无效数据过高(${(invalidDataRatio * 100).toInt}%)")
    }

    // 规则2: 距离显著偏离基准 -> 离床
    val lowerOutOfBedBound = baseline - OUT_OF_BED_STD_MULTIPLIER * stdDev
    val upperOutOfBedBound = baseline + OUT_OF_BED_STD_MULTIPLIER * stdDev

    if (rangeMedian < lowerOutOfBedBound || rangeMedian > upperOutOfBedBound) {
      return (false, s"距离偏离基准(>${OUT_OF_BED_STD_MULTIPLIER}σ)")
    }

    // 规则3: 距离在基准附近 -> 在床
    val lowerInBedBound = baseline - IN_BED_STD_MULTIPLIER * stdDev
    val upperInBedBound = baseline + IN_BED_STD_MULTIPLIER * stdDev

    if (rangeMedian >= lowerInBedBound && rangeMedian <= upperInBedBound) {
      return (true, s"距离在基准附近(<${IN_BED_STD_MULTIPLIER}σ)")
    }

    // 规则4: 中间状态（保守判定为离床）
    (false, "中间状态(保守判定)")
  }

  /**
   * 应用状态平滑处理
   */
  def applyStateSmoothing(epochs: List[EpochAnalysis]): List[EpochAnalysis] = {
    if (epochs.size < 3) return epochs

    val smoothed = epochs.toArray

    for (i <- 1 until smoothed.length - 1) {
      val prev = smoothed(i - 1)
      val curr = smoothed(i)
      val next = smoothed(i + 1)

      // 规则1: 孤立的离床状态（前后都是在床）-> 修正为在床
      if (!curr.in_bed && prev.in_bed && next.in_bed) {
        smoothed(i) = curr.copy(
          final_in_bed = true,
          classification_reason = curr.classification_reason + "(平滑修正:孤立离床)"
        )
      }

      // 规则2: 孤立的在床状态（前后都是离床）-> 修正为离床
      if (curr.in_bed && !prev.in_bed && !next.in_bed) {
        smoothed(i) = curr.copy(
          final_in_bed = false,
          classification_reason = curr.classification_reason + "(平滑修正:孤立在床)"
        )
      }
    }

    smoothed.toList
  }

  /**
   * 计算在床基准距离
   */
  def calculateRangeBaseline(records: List[SleepRecord]): (Double, Double) = {
    if (records.isEmpty) return (0.0, 0.0)

    // 取前30分钟数据用于基准计算
    val startTime = records.head.timestamp
    val baselineData = records.takeWhile(_.timestamp <= startTime + BASELINE_DURATION)

    if (baselineData.isEmpty) {
      val alternativeData = records.takeWhile(_.timestamp <= startTime + 60 * 60)
      if (alternativeData.isEmpty) {
        val allRanges = records.map(_.range)
        return (median(allRanges), standardDeviation(allRanges))
      }
      val ranges = alternativeData.map(_.range)
      return (median(ranges), standardDeviation(ranges))
    }

    // 寻找连续低体动时段
    val stablePeriod = findStablePeriod(baselineData)

    if (stablePeriod.isEmpty) {
      val ranges = baselineData.map(_.range)
      (median(ranges), standardDeviation(ranges))
    } else {
      println(s"找到稳定时段，数据点: ${stablePeriod.size}")
      val stableRanges = stablePeriod.map(_.range)
      (median(stableRanges), standardDeviation(stableRanges))
    }
  }

  /**
   * 寻找连续稳定时段
   */
  def findStablePeriod(records: List[SleepRecord]): List[SleepRecord] = {
    var currentWindow = ListBuffer[SleepRecord]()
    var bestWindow = ListBuffer[SleepRecord]()

    for (record <- records) {
      if (record.move <= MOVE_THRESHOLD) {
        currentWindow += record
      } else {
        if (currentWindow.size > bestWindow.size) {
          bestWindow = currentWindow
        }
        currentWindow = ListBuffer[SleepRecord]()
      }
    }

    if (currentWindow.size > bestWindow.size) {
      bestWindow = currentWindow
    }

    if (bestWindow.size >= 5) {
      bestWindow.toList
    } else {
      List.empty[SleepRecord]
    }
  }

  /**
   * 将数据分割为30秒Epoch
   */
  def splitIntoEpochs(records: List[SleepRecord]): List[List[SleepRecord]] = {
    if (records.isEmpty) return List.empty

    val sortedRecords = records.sortBy(_.timestamp)
    val epochs = ListBuffer[ListBuffer[SleepRecord]]()
    var currentEpoch = ListBuffer[SleepRecord]()

    sortedRecords.foreach { record =>
      if (currentEpoch.isEmpty) {
        currentEpoch += record
      } else {
        if (record.timestamp - currentEpoch.head.timestamp < EPOCH_DURATION) {
          currentEpoch += record
        } else {
          if (currentEpoch.nonEmpty) {
            epochs += currentEpoch
          }
          currentEpoch = ListBuffer(record)
        }
      }
    }

    if (currentEpoch.nonEmpty) {
      epochs += currentEpoch
    }

    epochs.map(_.toList).toList
  }

  /**
   * 计算中位数
   */
  def median(values: List[Double]): Double = {
    if (values.isEmpty) return 0.0
    val sorted = values.sorted
    val n = sorted.size
    if (n % 2 == 1) sorted(n / 2)
    else (sorted(n / 2 - 1) + sorted(n / 2)) / 2.0
  }

  /**
   * 计算标准差
   */
  def standardDeviation(values: List[Double]): Double = {
    if (values.isEmpty) return 0.0
    val mean = values.sum / values.size
    val variance = values.map(x => math.pow(x - mean, 2)).sum / values.size
    math.sqrt(variance)
  }

  /**
   * 显示分析结果
   */
  def showAnalysisResults(analysisResults: RDD[EpochAnalysis]): Unit = {
    val totalEpochs = analysisResults.count()
    if (totalEpochs == 0) {
      println("无分析结果")
      return
    }

    // 使用平滑后的最终结果进行统计
    val inBedEpochs = analysisResults.filter(_.final_in_bed).count()
    val outOfBedEpochs = totalEpochs - inBedEpochs
    val inBedPercentage = if (totalEpochs > 0) inBedEpochs.toDouble / totalEpochs * 100 else 0.0

    // 统计平滑修正的数量
    val smoothedEpochs = analysisResults.filter(epoch => epoch.in_bed != epoch.final_in_bed).count()

    println("\n" + "="*50)
    println("=== 最终分析结果统计 ===")
    println("="*50)
    println(f"总Epoch数量: $totalEpochs%d")
    println(f"在床Epoch数量: $inBedEpochs%d")
    println(f"离床Epoch数量: $outOfBedEpochs%d")
    println(f"在床比例: $inBedPercentage%.2f%%")
    println(f"状态平滑修正: $smoothedEpochs%d 个Epoch")
    println(f"总分析时长: ${totalEpochs * EPOCH_DURATION / 60.0}%.1f 分钟")
    println(f"在床时长: ${inBedEpochs * EPOCH_DURATION / 60.0}%.1f 分钟")
    println(f"离床时长: ${outOfBedEpochs * EPOCH_DURATION / 60.0}%.1f 分钟")

    // 按设备显示统计
    val deviceStats = analysisResults.map(epoch => (epoch.dev_id, (1, if (epoch.final_in_bed) 1 else 0)))
      .reduceByKey { case ((count1, inBed1), (count2, inBed2)) => (count1 + count2, inBed1 + inBed2) }
      .collect()

    println("\n=== 各设备分析结果 ===")
    deviceStats.foreach { case (devId, (total, inBed)) =>
      val percentage = if (total > 0) inBed.toDouble / total * 100 else 0.0
      println(f"设备: $devId%-15s Epoch数: $total%3d 在床: $inBed%3d 比例: $percentage%5.1f%%")
    }

    // 显示详细结果样本
    if (totalEpochs > 0) {
      println("\n=== 详细分析结果样本（前10个Epoch）===")
      println("设备              时间范围                 状态  最终状态  距离中位数  分类原因")
      println("-" * 80)

      analysisResults.take(10).foreach { epoch =>
        val status = if (epoch.in_bed) "在床" else "离床"
        val finalStatus = if (epoch.final_in_bed) "在床" else "离床"
        val startTime = new Timestamp(epoch.epoch_start * 1000)
        val rangeStr = f"${epoch.range_median}%6.1f"
        val statusChanged = if (epoch.in_bed != epoch.final_in_bed) "*" else " "
        println(f"${epoch.dev_id}%-15s $startTime  $status%4s $finalStatus%4s$statusChanged $rangeStr ${epoch.classification_reason}%-20s")
      }
      println("* 表示状态经过平滑修正")
    }
  }

  /**
   * 保存结果到CSV文件
   */
  def saveResultsToCSV(spark: SparkSession, analysisResults: RDD[EpochAnalysis]): Unit = {
    import spark.implicits._

    if (analysisResults.count() > 0) {
      val resultsDF = analysisResults.map { epoch =>
        (epoch.dev_id,
          new Timestamp(epoch.epoch_start * 1000).toString,
          new Timestamp(epoch.epoch_end * 1000).toString,
          epoch.range_median,
          epoch.move_avg,
          epoch.heart_avg,
          epoch.resp_avg,
          if (epoch.in_bed) "在床" else "离床", // 初步状态
          if (epoch.final_in_bed) "在床" else "离床", // 最终状态
          epoch.range_baseline,
          epoch.range_std_dev,
          epoch.data_points,
          epoch.invalid_data_ratio,
          epoch.classification_reason)
      }.toDF("设备ID", "Epoch开始时间", "Epoch结束时间", "距离中位数", "体动均值",
        "心率均值", "呼吸均值", "初步状态", "最终状态", "基准距离", "距离标准差",
        "数据点数", "无效数据比例", "分类原因")

      val outputPath = "output/sleep_analysis_results"

      resultsDF
        .coalesce(1)
        .write
        .option("header", "true")
        .mode("overwrite")
        .csv(outputPath)

      println(s"\n分析结果已保存到: $outputPath")
      println("文件包含以下列：设备ID, Epoch开始时间, Epoch结束时间, 距离中位数, 体动均值, 心率均值, 呼吸均值, 初步状态, 最终状态, 基准距离, 距离标准差, 数据点数, 无效数据比例, 分类原因")
    } else {
      println("无结果数据可保存")
    }
  }
}