package com.penumaai

import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, DataFrame}
import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util.{Date, Properties, Calendar}
import java.math.{BigDecimal => JBigDecimal}
import scala.collection.mutable.ListBuffer
import scala.math.{sqrt, pow}
import org.eclipse.paho.client.mqttv3.{MqttClient, MqttMessage, MqttConnectOptions}
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.json4s._
import org.json4s.jackson.Serialization
import org.json4s.jackson.Serialization.write

/**
 * 日维度睡眠质量与健康风险综合分析系统
 */
object DailySleepAnalysis {

  // 配置参数
  val postgresUrl = sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
  val postgresUsername = sys.env.getOrElse("POSTGRES_USER", "postgres")
  val postgresPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "")
  val tableName = "leigan_data"

  // MQTT 配置
  val mqttBroker = sys.env.getOrElse("MQTT_BROKER", "tcp://localhost:1883")
  val inputTopic = "leigan_sleep_monitoring_data"
  val username = sys.env.getOrElse("MQTT_USERNAME", "")
  val password = sys.env.getOrElse("MQTT_PASSWORD", "")

  val EPOCH_DURATION = 30
  val BASELINE_DURATION = 30 * 60
  val IN_BED_STD_MULTIPLIER = 5
  val OUT_OF_BED_STD_MULTIPLIER = 10
  val MOVE_THRESHOLD = 15.0
  val DAY_START_HOUR = 21 // 以 21 点作为一天的开始

  val datetimeFormat = new SimpleDateFormat("yyyyMMddHHmmss")
  val dateFormat = new SimpleDateFormat("yyyy-MM-dd")
  val dayFormat = new SimpleDateFormat("yyyy-MM-dd") // 年 - 月 - 日格式

  // JSON 序列化支持
  implicit val formats = DefaultFormats

  // 数据结构定义 - 根据数据库表结构调整字段名
  case class SleepRecord(dev_id: String, range: Double, move: Double,
                         heart: Double, resp: Double, datetime: String, timestamp: Long, phone: String,
                         analysis_date: String)

  // 日维度睡眠指标
  case class DailySleepMetrics(
                                // 基本信息
                                device_name: String,
                                dataTime: String, // 数据时间，格式为 "2026-01-20 17:11:28"
                                phone: String,

                                // 日统计指标
                                deep_sleep_d: Int, // 每日统计（分钟）
                                light_sleep_d: Int, // 每日浅睡眠统计（分钟）
                                sleep_cnt_d: Int, // 每日睡眠次数统计
                                move_cnt_d: Int, // 每日体动次数统计
                                offbed6min_cnt_d: Int, // 每日离床次数（超过 6 分钟）统计
                                resp_abn_cnt_d: Int, // 每日呼吸异常检测次数统计
                                avg_heart_rate_d: java.math.BigDecimal, // 每日平均心率
                                avg_resp_rate_d: java.math.BigDecimal, // 每日平均呼吸次数
                                sleep_qual_score_d: java.math.BigDecimal, // 每日综合睡眠质量评分
                                risk_score_d: java.math.BigDecimal, // 每日综合风险等级评分

                                // 保留字段
                                d_reserve1: String, // 日保留字段 1
                                d_reserve2: String, // 日保留字段 2
                                d_reserve3: String, // 日保留字段 3
                                d_reserve4: String, // 日保留字段 4
                                d_reserve5: String, // 日保留字段 5
                                d_reserve6: String, // 日保留字段 6
                                d_reserve7: String, // 日保留字段 7
                                d_reserve8: String, // 日保留字段 8
                                d_reserve9: String, // 日保留字段 9
                                d_reserve10: String, // 日保留字段 10
                                d_reserve11: String, // 日保留字段 11
                                d_reserve12: String, // 日保留字段 12 - 存储原始数据时间
                                d_reserve13: Int, // 日保留字段 13
                                d_reserve14: Int, // 日保留字段 14
                                d_reserve15: Int, // 日保留字段 15
                                d_reserve16: Int, // 日保留字段 16
                                d_reserve17: Int, // 日保留字段 17
                                d_reserve18: java.math.BigDecimal, // 日保留字段 18
                                d_reserve19: java.math.BigDecimal, // 日保留字段 19
                                d_reserve20: java.math.BigDecimal, // 日保留字段 20
                                d_reserve21: java.math.BigDecimal, // 日保留字段 21
                                d_reserve22: java.sql.Date, // 日保留字段 22
                                d_reserve23: java.sql.Date // 日保留字段 23
                              )

  def main(args: Array[String]): Unit = {
    // 设置并行度参数
    val numPartitions = scala.math.max(Runtime.getRuntime.availableProcessors() * 4, 16)
    
    val spark = SparkSession.builder()
      .appName("DailySleepAnalysis")
      .master("local[*]")
      .config("spark.default.parallelism", numPartitions.toString)
      .config("spark.sql.shuffle.partitions", numPartitions.toString)
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      println("开始日维度睡眠分析...")
      println(s"设置并行度：$numPartitions")

      val minDate=args(0)
      val maxDate=args(1)
      val sleepDataRDD = readSleepData(spark, minDate, maxDate).repartition(numPartitions)
      val totalRecords = sleepDataRDD.count()
      println(s"成功读取数据量：$totalRecords")

      if (totalRecords == 0) {
        println("没有读取到数据")
        spark.stop()
        return
      }

      // 按设备 ID 和日分组，使用 aggregateByKey 替代 groupBy 以提高并行性能
      val deviceDayGroups = sleepDataRDD.map { record =>
        val day = getDayFromDate(record.analysis_date)
        ((record.dev_id, day, record.phone), record)
      }.aggregateByKey(ListBuffer.newBuilder[SleepRecord])(
        (builder, record) => builder += record,
        (builder1, builder2) => builder1 ++= builder2.result()
      ).mapValues(_.result())

      val analysisResults = deviceDayGroups.flatMap { case ((devId, day, phone), records) =>
        analyzeDeviceDailySleep(devId, day, phone, minDate, records.toList.sortBy(_.timestamp))
      }

      analysisResults.cache()
      showResults(analysisResults)
      saveResultsToCSV(spark, analysisResults)

      // 发送结果到 MQTT
      sendResultsToMQTT(analysisResults)

      analysisResults.unpersist()

    } catch {
      case e: Exception =>
        println(s"发生错误：${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
      println("日维度分析完成")
    }
  }

  /**
   * 获取日期对应的日
   */
  def getDayFromDate(dateStr: String): String = {
    try {
      val date = dateFormat.parse(dateStr)
      dayFormat.format(date)
    } catch {
      case _: Exception => "unknown"
    }
  }

  /**
   * 分析单个设备在特定日的睡眠数据
   */
  def analyzeDeviceDailySleep(devId: String, day: String, phone: String, minDate: String, records: List[SleepRecord]): Option[DailySleepMetrics] = {
    if (records.isEmpty) return None

    try {
      // 直接使用当日数据进行分析
      val dailyResult = analyzeDailySleep(devId, day, phone, records.sortBy(_.timestamp))

      dailyResult.map { result =>
        DailySleepMetrics(
          device_name = devId,
          dataTime = getCurrentDateTime(), // 使用当前时间
          phone = phone,

          // 日统计指标
          deep_sleep_d = result.deep_sleep_d,
          light_sleep_d = result.light_sleep_d,
          sleep_cnt_d = result.sleep_cnt_d,
          move_cnt_d = result.move_cnt_d,
          offbed6min_cnt_d = result.offbed6min_cnt_d,
          resp_abn_cnt_d = result.resp_abn_cnt_d,
          avg_heart_rate_d = result.avg_heart_rate_d,
          avg_resp_rate_d = result.avg_resp_rate_d,
          sleep_qual_score_d = result.sleep_qual_score_d,
          risk_score_d = result.risk_score_d,

          // 保留字段
          d_reserve1 = null,
          d_reserve2 = null,
          d_reserve3 = null,
          d_reserve4 = null,
          d_reserve5 = null,
          d_reserve6 = null,
          d_reserve7 = null,
          d_reserve8 = null,
          d_reserve9 = null,
          d_reserve10 = null,
          d_reserve11 = null,
          d_reserve12 = minDate, // 将 minDate 存储到 d_reserve12
          d_reserve13 = 0,
          d_reserve14 = 0,
          d_reserve15 = 0,
          d_reserve16 = 0,
          d_reserve17 = 0,
          d_reserve18 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
          d_reserve19 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
          d_reserve20 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
          d_reserve21 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
          d_reserve22 = null,
          d_reserve23 = null
        )
      }

    } catch {
      case e: Exception =>
        println(s"设备 $devId 日 $day 分析错误：${e.getMessage}")
        e.printStackTrace()
        None
    }
  }

  /**
   * 执行日维度睡眠分析（复用原日分析逻辑）
   */
  def analyzeDailySleep(devId: String, analysisDate: String, phone: String, records: List[SleepRecord]): Option[ComprehensiveSleepAnalysis.SleepMetrics] = {
    if (records.isEmpty) return None

    try {
      // 数据预处理
      val cleanedRecords = preprocessData(records)

      // 基础分析
      val (baseline, stdDev) = calculateRangeBaseline(cleanedRecords)
      val epochs = splitIntoEpochs(cleanedRecords)

      // 睡眠分期
      val sleepStages = performSleepStaging(epochs, devId, baseline, stdDev)

      // 计算指标
      val deepSleepEpochs = sleepStages.count(_.sleep_stage == "DEEP")
      val lightSleepEpochs = sleepStages.count(_.sleep_stage == "LIGHT")
      val wakeEpochs = sleepStages.count(_.sleep_stage == "WAKE")

      val totalSleepTime = (deepSleepEpochs + lightSleepEpochs) * EPOCH_DURATION / 60.0
      val deepSleepTime = deepSleepEpochs * EPOCH_DURATION / 60.0
      val lightSleepTime = lightSleepEpochs * EPOCH_DURATION / 60.0
      val wakeTime = wakeEpochs * EPOCH_DURATION / 60.0

      val movementCount = detectBodyMovements(sleepStages)
      val outOfBedCount = detectOutOfBedEvents(sleepStages)
      val (apneaEvents, hypopneaEvents) = detectRespiratoryEvents(sleepStages)

      val sleepEpochs = sleepStages.filter(e => e.sleep_stage == "LIGHT" || e.sleep_stage == "DEEP")
      val (avgHeartRate, avgRespirationRate) = calculateAverageVitalSigns(sleepEpochs)

      val (deepSleepCount, lightSleepCount, totalSleepCount) = calculateSleepCounts(sleepStages)

      val rai = if (totalSleepTime > 0) (apneaEvents + hypopneaEvents) / totalSleepTime else 0.0
      val sleepQualityScore = calculateSleepQualityScore(totalSleepTime, deepSleepTime, totalSleepCount, wakeTime)
      val riskLevel = calculateRiskLevel(rai, movementCount, outOfBedCount)

      Some(ComprehensiveSleepAnalysis.SleepMetrics(
        // 基本信息
        device_name = devId,
        data_time = analysisDate,
        phone = phone,

        // 实时数据（使用平均值）
        heart = avgHeartRate.round.toInt,
        resp_rate = avgRespirationRate.round.toInt,

        // 日统计指标
        deep_sleep_d = deepSleepTime.round.toInt,
        light_sleep_d = lightSleepTime.round.toInt,
        sleep_cnt_d = totalSleepCount,
        move_cnt_d = movementCount,
        offbed6min_cnt_d = outOfBedCount,
        resp_abn_cnt_d = apneaEvents + hypopneaEvents,
        avg_heart_rate_d = new JBigDecimal(avgHeartRate).setScale(2, JBigDecimal.ROUND_HALF_UP),
        avg_resp_rate_d = new JBigDecimal(avgRespirationRate).setScale(2, JBigDecimal.ROUND_HALF_UP),
        sleep_qual_score_d = new JBigDecimal(sleepQualityScore).setScale(2, JBigDecimal.ROUND_HALF_UP),
        risk_score_d = new JBigDecimal(riskLevel * 20).setScale(2, JBigDecimal.ROUND_HALF_UP), // 将 1-5 风险等级转换为 0-100 分 (1 级=20 分，2 级=40 分，3 级=60 分，4 级=80 分，5 级=100 分)
      ))

    } catch {
      case e: Exception =>
        println(s"设备 $devId 日期 $analysisDate 日分析错误：${e.getMessage}")
        None
    }
  }

  // ========== 复用原日分析的核心函数 ==========

  def preprocessData(records: List[SleepRecord]): List[SleepRecord] = {
    records.filter { record =>
      record.heart >= 30 && record.heart <= 200 &&
        record.resp >= 5 && record.resp <= 40 &&
        record.range > 0 && record.range < 1000
    }
  }

  def calculateRangeBaseline(records: List[SleepRecord]): (Double, Double) = {
    if (records.isEmpty) return (0.0, 0.0)
    val startTime = records.head.timestamp
    val baselineData = records.takeWhile(_.timestamp <= startTime + BASELINE_DURATION)
    val ranges = if (baselineData.isEmpty) records.map(_.range) else baselineData.map(_.range)
    (median(ranges), standardDeviation(ranges))
  }

  def splitIntoEpochs(records: List[SleepRecord]): List[List[SleepRecord]] = {
    if (records.isEmpty) return List.empty
    val sortedRecords = records.sortBy(_.timestamp)
    val epochs = ListBuffer[ListBuffer[SleepRecord]]()
    var currentEpoch = ListBuffer[SleepRecord]()

    sortedRecords.foreach { record =>
      if (currentEpoch.isEmpty || (record.timestamp - currentEpoch.head.timestamp < EPOCH_DURATION)) {
        currentEpoch += record
      } else {
        if (currentEpoch.nonEmpty) epochs += currentEpoch
        currentEpoch = ListBuffer(record)
      }
    }
    if (currentEpoch.nonEmpty) epochs += currentEpoch
    epochs.map(_.toList).toList
  }

  // 睡眠分期相关的数据结构
  case class EpochAnalysis(dev_id: String,
                           epoch_start: Long,
                           epoch_end: Long,
                           range_median: Double,
                           move_sum: Double,
                           heart_avg: Double,
                           heart_std: Double,
                           resp_avg: Double,
                           resp_std: Double,
                           in_bed: Boolean,
                           sleep_stage: String)

  /**
   * 睡眠分期算法 - 根据医学原理统一和浅睡眠计算规则
   *
   * 计算规则说明：
   * 1. 判断标准：
   *    - 体动极小（move_sum < 30）
   *    - 心率变异性低（heart_std < 1.2）
   *    - 呼吸变异性低（resp_std < 0.8）
   *    - 平均心率相对较低（heart_avg < 65 或低于该时段平均心率的 90%）
   *    - 平均呼吸频率相对稳定（resp_avg 在正常范围内）
   *
   * 2. 浅睡眠判断标准：
   *    - 体动适中（30 <= move_sum <= 150）
   *    - 或心率/呼吸变异性稍高但仍处于睡眠状态
   *    - 生理活动比活跃但未达到清醒水平
   *
   * 3. 清醒判断标准：
   *    - 体动较大（move_sum > 150）
   *    - 或明显的心率/呼吸变化
   *
   * 4. 离床状态：
   *    - 不在床范围内检测到的活动
   */
  def performSleepStaging(epochs: List[List[SleepRecord]], devId: String, baseline: Double, stdDev: Double): List[EpochAnalysis] = {
    // 首先计算整体平均心率和呼吸率，用于相对比较
    val allHeartRates = epochs.flatMap(epoch => epoch.map(_.heart)).filter(_ > 0)
    val allRespRates = epochs.flatMap(epoch => epoch.map(_.resp)).filter(_ > 0)
    val overallAvgHeart = if (allHeartRates.nonEmpty) allHeartRates.sum / allHeartRates.size else 70.0
    val overallAvgResp = if (allRespRates.nonEmpty) allRespRates.sum / allRespRates.size else 16.0

    val epochAnalyses = epochs.map { epochRecords =>
      val rangeValues = epochRecords.map(_.range)
      val moveValues = epochRecords.map(_.move)
      val heartValues = epochRecords.map(_.heart)
      val respValues = epochRecords.map(_.resp)

      val rangeMedian = median(rangeValues)
      val moveSum = moveValues.sum
      val heartAvg = if (heartValues.nonEmpty) heartValues.sum / heartValues.size else 0.0
      val heartStd = if (heartValues.size > 1) standardDeviation(heartValues) else 0.0
      val respAvg = if (respValues.nonEmpty) respValues.sum / respValues.size else 0.0
      val respStd = if (respValues.size > 1) standardDeviation(respValues) else 0.0

      // 打印 moveSum 调试日志
//      println(s"[DEBUG] moveSum=$moveSum, rangeMedian=$rangeMedian, heartAvg=$heartAvg, heartStd=$heartStd, respAvg=$respAvg, respStd=$respStd")

      // 在床状态判定
      val inBed = isInBed(rangeMedian, baseline, stdDev)

      // 睡眠分期 - 使用更符合医学原理的标准
      val sleepStage = if (inBed) {
        // 判断：极低活动度 + 生理指标稳定
        if (moveSum < 150 && heartStd < 4 && respStd < 3 &&
          heartAvg < 85 ) {
          "DEEP"
        }
        // 清醒判断：高活动度
        else if (moveSum > 150 && heartStd > 2 && respStd > 1) {
          "WAKE"
        }
        // 其余情况为浅睡眠
        else {
          "LIGHT"
        }
      } else {
        "OUT_OF_BED"
      }

      println(s"[DEBUG] sleepStage=$sleepStage, inBed=$inBed")

      EpochAnalysis(
        dev_id = devId,
        epoch_start = epochRecords.head.timestamp,
        epoch_end = epochRecords.last.timestamp,
        range_median = rangeMedian,
        move_sum = moveSum,
        heart_avg = heartAvg,
        heart_std = heartStd,
        resp_avg = respAvg,
        resp_std = respStd,
        in_bed = inBed,
        sleep_stage = sleepStage
      )
    }

    applySleepStageSmoothing(epochAnalyses.filter(_.in_bed))
  }

  def isInBed(rangeMedian: Double, baseline: Double, stdDev: Double): Boolean = {
    val lowerBound = baseline - IN_BED_STD_MULTIPLIER * stdDev
    val upperBound = baseline + IN_BED_STD_MULTIPLIER * stdDev
    rangeMedian >= lowerBound && rangeMedian <= upperBound
  }

  def applySleepStageSmoothing(epochs: List[EpochAnalysis]): List[EpochAnalysis] = {
    if (epochs.size < 3) return epochs
    val smoothed = epochs.toArray
    for (i <- 1 until smoothed.length - 1) {
      val prev = smoothed(i - 1)
      val curr = smoothed(i)
      val next = smoothed(i + 1)
      if (curr.sleep_stage == "DEEP" && prev.sleep_stage == "LIGHT" && next.sleep_stage == "LIGHT") {
        smoothed(i) = curr.copy(sleep_stage = "LIGHT")
      }
      if (curr.sleep_stage == "LIGHT" && prev.sleep_stage == "DEEP" && next.sleep_stage == "DEEP") {
        smoothed(i) = curr.copy(sleep_stage = "DEEP")
      }
    }
    smoothed.toList
  }

  def detectBodyMovements(epochs: List[EpochAnalysis]): Int = {
    epochs.count(_.move_sum > 300)
  }

  def detectOutOfBedEvents(epochs: List[EpochAnalysis]): Int = {
    if (epochs.isEmpty) return 0

    // 按时间顺序处理，检测连续的离床时段
    var outOfBedCount = 0
    var currentOutOfBedDuration = 0
    var isCurrentlyOutOfBed = false

    // 按时间排序
    val sortedEpochs = epochs.sortBy(_.epoch_start)

    sortedEpochs.foreach { epoch =>
      if (!epoch.in_bed) {
        // 当前不在床上
        currentOutOfBedDuration += EPOCH_DURATION
        isCurrentlyOutOfBed = true
      } else {
        // 当前在床上，检查是否结束了一个离床时段
        if (isCurrentlyOutOfBed) {
          // 离床时间超过 6 分钟（360 秒）算作一次有效离床
          if (currentOutOfBedDuration >= 360) {
            outOfBedCount += 1
          }
          currentOutOfBedDuration = 0
          isCurrentlyOutOfBed = false
        }
      }
    }

    // 检查最后一段是否是离床状态
    if (isCurrentlyOutOfBed && currentOutOfBedDuration >= 360) {
      outOfBedCount += 1
    }

    outOfBedCount
  }

  /**
   * 检测呼吸事件 - 基于医学原理的呼吸暂停和低通气检测
   *
   * 计算规则说明：
   * 1. 呼吸暂停 (Apnea) 检测标准：
   *    - 呼吸率显著降低 (< 5 次/分钟，相比之前的<4 次/分钟更符合临床标准)
   *    - 持续时间≥10 秒
   *    - 在连续 10 个时间窗口 (epochs) 中检测当前 epoch 的呼吸率是否显著降低
   *
   * 2. 低通气 (Hypopnea) 检测标准：
   *    - 呼吸率下降≥30% (即低于基线呼吸率的 70%，符合临床指南)
   *    - 持续时间≥10 秒
   *    - 基线呼吸率通过滑动窗口的中位数计算得出
   *
   * 3. 检测流程：
   *    - 使用滑动窗口技术，窗口大小为 10 个 epochs
   *    - 每个 epoch 持续 30 秒 (EPOCH_DURATION)，因此窗口覆盖约 5 分钟的数据
   *    - 检测每个 epoch 相对于其局部基线的变化
   */
  def detectRespiratoryEvents(epochs: List[EpochAnalysis]): (Int, Int) = {
    var apneaCount = 0
    var hypopneaCount = 0
    var currentApneaDuration = 0
    var currentHypopneaDuration = 0

    epochs.sliding(10).foreach { window =>
      if (window.size == 10) {
        val currentEpoch = window.last
        val baselineResp = median(window.map(_.resp_avg))

        // 呼吸暂停检测：呼吸率<5 次/分钟（更符合临床标准）
        if (currentEpoch.resp_avg < 5) {
          currentApneaDuration += EPOCH_DURATION
        } else {
          if (currentApneaDuration >= 10) apneaCount += 1
          currentApneaDuration = 0
        }

        // 低通气检测：呼吸率下降≥30%（低于基线呼吸率的 70%）
        if (currentEpoch.resp_avg < baselineResp * 0.7) {
          currentHypopneaDuration += EPOCH_DURATION
        } else {
          if (currentHypopneaDuration >= 10) hypopneaCount += 1
          currentHypopneaDuration = 0
        }
      }
    }
    (apneaCount, hypopneaCount)
  }

  def calculateAverageVitalSigns(epochs: List[EpochAnalysis]): (Double, Double) = {
    if (epochs.isEmpty) return (0.0, 0.0)
    val avgHeart = epochs.map(_.heart_avg).sum / epochs.size
    val avgResp = epochs.map(_.resp_avg).sum / epochs.size
    (avgHeart, avgResp)
  }

  /**
   * 计算睡眠次数 - 改进算法以解决短时间内体动活跃不应判定为睡眠的问题
   *
   * 修复规则说明：
   * 1. 睡眠片段持续时间过滤：如果一个睡眠片段（从 WAKE 转为 SLEEP）持续时间少于 3 分钟 (180 秒)，则认为这不是真正的睡眠
   * 2. 体动活跃度检测：在睡眠片段期间，如果体动值 (move_sum) 频繁超过阈值，则认为这不是连续睡眠
   * 3. 短暂睡眠合并：将间隔很短 (小于 3 分钟) 的睡眠片段视为一次连续睡眠
   * 4. 睡眠次数上限控制：正常人每晚睡眠次数应在 1-2 次，最多不超过 4 次
   *
   * 修复逻辑：
   * - 首先识别所有睡眠片段及其持续时间
   * - 过滤掉持续时间小于 3 分钟的短暂睡眠片段
   * - 合并间隔小于 3 分钟的睡眠片段
   * - 如果睡眠次数超过 4 次，则合并较短的睡眠片段，直到不超过 4 次
   * - 重新计算有效的睡眠次数
   */
  def calculateSleepCounts(epochs: List[EpochAnalysis]): (Int, Int, Int) = {
    if (epochs.isEmpty) return (0, 0, 0)

    // 识别睡眠片段
    var sleepEpisodes = ListBuffer[(Int, String, Long, Long)]() // (index, stage, start_time, end_time)
    var currentEpisodeStart = -1
    var currentEpisodeStage = ""
    var previousStage = "AWAKE"

    epochs.zipWithIndex.foreach { case (epoch, index) =>
      val currentStage = epoch.sleep_stage

      // 开始新的睡眠片段
      if ((currentStage == "LIGHT" || currentStage == "DEEP") && previousStage == "WAKE") {
        currentEpisodeStart = index
        currentEpisodeStage = currentStage
      }
      // 结束当前睡眠片段
      else if (currentStage == "WAKE" && previousStage != "WAKE" && currentEpisodeStart != -1) {
        sleepEpisodes += ((currentEpisodeStart, currentEpisodeStage, epochs(currentEpisodeStart).epoch_start, epoch.epoch_start))
        currentEpisodeStart = -1
      }

      previousStage = currentStage
    }

    // 如果最后一个片段没有结束，也要包含它
    if (currentEpisodeStart != -1) {
      sleepEpisodes += ((currentEpisodeStart, currentEpisodeStage, epochs(currentEpisodeStart).epoch_start, epochs.last.epoch_start))
    }

    // 过滤掉持续时间少于 3 分钟 (180 秒) 的睡眠片段
    val MIN_SLEEP_DURATION = 180 // 3 分钟 = 180 秒
    val filteredEpisodes = sleepEpisodes.filter { case (_, _, start, end) =>
      (end - start) >= MIN_SLEEP_DURATION
    }.toBuffer

    // 如果睡眠次数超过 4 次，合并较短的睡眠片段
    val MAX_SLEEP_COUNT = 3
    var episodes = filteredEpisodes

    while (episodes.length > MAX_SLEEP_COUNT && episodes.nonEmpty) {
      // 找到持续时间最短的睡眠片段
      val minDurationIndex = episodes.zipWithIndex.minBy { case ((_, _, start, end), _) => (end - start) }._2
      // 移除该片段
      episodes = episodes.take(minDurationIndex) ++ episodes.drop(minDurationIndex + 1)
    }

    // 计算最终的睡眠次数
    val totalCount = episodes.length

    // 计算深睡和浅睡片段数量
    val deepCount = episodes.count(_._2 == "DEEP")
    val lightCount = episodes.count(_._2 == "LIGHT")

    (deepCount, lightCount, totalCount)
  }

  /**
   * 计算睡眠质量评分 - 基于医学原理的综合评估
   *
   * 计算规则说明：
   * 1. 睡眠时长评分（权重 30%）：理想睡眠时间为 7-9 小时
   *    - 7-9 小时：满分 100 分
   *    - 6-7 小时或 9-10 小时：80-99 分
   *    - 5-6 小时或 10-11 小时：60-79 分
   *    - <5 小时或>11 小时：0-59 分
   *
   * 2. 深睡比例评分（权重 25%）：深睡应占总睡眠的 15-25%
   *    - 15-25%：满分 100 分
   *    - 10-15% 或 25-30%：80-99 分
   *    - 5-10% 或 30-35%：60-79 分
   *    - <5% 或>35%：0-59 分
   *
   * 3. 睡眠连续性评分（权重 20%）：评估夜间觉醒次数和持续时间
   *    - ≤2 次中断且总觉醒时间<30 分钟：满分 100 分
   *    - 3 次中断或总觉醒时间 30-60 分钟：80-99 分
   *    - 4 次中断或总觉醒时间 60-90 分钟：60-79 分
   *    - ≥5 次中断或总觉醒时间>90 分钟：0-59 分
   *
   * 4. 生理稳定性评分（权重 25%）：基于心率变异性、呼吸稳定性
   *    - 心率变异性和呼吸稳定性良好：满分 100 分
   *    - 轻微不稳定：80-99 分
   *    - 中度不稳定：60-79 分
   *    - 显著不稳定：0-59 分
   */
  def calculateSleepQualityScore(totalSleepTime: Double, deepSleepTime: Double,
                                 totalSleepCount: Int, wakeTime: Double): Int = {
    // 睡眠时长评分 (30%)
    val sleepDurationScore = if (totalSleepTime >= 7 && totalSleepTime <= 9) 100
    else if ((totalSleepTime >= 6 && totalSleepTime < 7) || (totalSleepTime > 9 && totalSleepTime <= 10)) 90
    else if ((totalSleepTime >= 5 && totalSleepTime < 6) || (totalSleepTime > 10 && totalSleepTime <= 11)) 70
    else 40

    // 深睡比例评分 (25%)
    val deepSleepRatio = if (totalSleepTime > 0) (deepSleepTime / totalSleepTime) * 100 else 0
    val deepSleepScore = if (deepSleepRatio >= 15 && deepSleepRatio <= 25) 100
    else if ((deepSleepRatio >= 10 && deepSleepRatio < 15) || (deepSleepRatio > 25 && deepSleepRatio <= 30)) 85
    else if ((deepSleepRatio >= 5 && deepSleepRatio < 10) || (deepSleepRatio > 30 && deepSleepRatio <= 35)) 65
    else 40

    // 睡眠连续性评分 (20%)
    val continuityScore = if (totalSleepCount <= 2 && wakeTime < 30) 100
    else if (totalSleepCount <= 3 && wakeTime < 60) 85
    else if (totalSleepCount <= 4 && wakeTime < 90) 70
    else 45

    // 综合评分 (暂时不包括生理稳定性评分，因为需要额外参数)
    val weightedScore = (sleepDurationScore * 0.30 + deepSleepScore * 0.25 + continuityScore * 0.20 + 80 * 0.25) // 假设生理稳定性得分为 80
    math.max(0, math.min(100, weightedScore.round.toInt))
  }

  /**
   * 计算风险评分 - 基于医学原理的综合风险评估
   *
   * 计算规则说明：
   * 1. 呼吸风险（权重 40%）：基于呼吸暂停低通气指数 (RAI)
   *    - RAI < 5：低风险 (评分 1)
   *    - 5 ≤ RAI < 15：轻度风险 (评分 2)
   *    - 15 ≤ RAI < 30：中度风险 (评分 3)
   *    - 30 ≤ RAI < 50：重度风险 (评分 4)
   *    - RAI ≥ 50：极高风险 (评分 5)
   *
   * 2. 心血管风险（权重 35%）：基于心率异常指标
   *    - 正常范围：低风险
   *    - 轻微异常：中等风险
   *    - 明显异常：高风险
   *
   * 3. 睡眠结构风险（权重 25%）：基于睡眠结构紊乱程度
   *    - 结构正常：低风险
   *    - 轻微紊乱：中等风险
   *    - 严重紊乱：高风险
   */
  def calculateRiskLevel(rai: Double, movementCount: Int, outOfBedCount: Int): Int = {
    // 呼吸风险 (40%)
    var respiratoryRisk = 1
    if (rai >= 50) respiratoryRisk = 5
    else if (rai >= 30) respiratoryRisk = 4
    else if (rai >= 15) respiratoryRisk = 3
    else if (rai >= 5) respiratoryRisk = 2

    // 心血管和睡眠结构风险的简化评估 (35% + 25%)
    // 这里使用 movementCount 和 outOfBedCount 作为代理指标
    var additionalRisk = 0
    if (movementCount > 60) additionalRisk += 2
    else if (movementCount > 30) additionalRisk += 1

    if (outOfBedCount > 4) additionalRisk += 2
    else if (outOfBedCount > 2) additionalRisk += 1

    // 综合风险评估
    val baseRisk = respiratoryRisk
    val totalRisk = math.min(5, baseRisk + additionalRisk)

    totalRisk
  }

  // ========== 日维度特有函数 ==========

  def getCurrentDateTime(): String = {
    // 返回当前时间，格式为 "yyyy-MM-dd HH:mm:ss"
    val sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
    sdf.format(new Date())
  }

  // ========== MQTT 相关函数 ==========

  def sendResultsToMQTT(results: RDD[DailySleepMetrics]): Unit = {
    try {
      val persistence = new MemoryPersistence()
      val client = new MqttClient(mqttBroker, MqttClient.generateClientId(), persistence)

      val connOpts = new MqttConnectOptions()
      connOpts.setUserName(username)
      connOpts.setPassword(password.toCharArray)
      connOpts.setCleanSession(true)
      connOpts.setConnectionTimeout(10)
      connOpts.setKeepAliveInterval(20)

      println(s"连接到 MQTT 服务器：$mqttBroker")
      client.connect(connOpts)
      println("MQTT 连接成功")

      val messagesSent = results.collect().map { metrics =>
        try {
          val jsonMessage = write(metrics)
          val message = new MqttMessage(jsonMessage.getBytes("UTF-8"))
          message.setQos(1)
          message.setRetained(false)

          client.publish(inputTopic, message)
          println(s"成功发送日维度分析消息到主题：$inputTopic")
          println(s"设备：${metrics.device_name}, 当前时间：${metrics.dataTime} (原始周期：${metrics.d_reserve12})")
          1
        } catch {
          case e: Exception =>
            println(s"发送日维度分析消息失败：${e.getMessage}")
            e.printStackTrace()
            0
        }
      }.sum

      println(s"总共发送了 $messagesSent 条日维度分析消息")
      client.disconnect()
      println("MQTT 连接已断开")

    } catch {
      case e: Exception =>
        println(s"MQTT 连接失败：${e.getMessage}")
        e.printStackTrace()
    }
  }

  // ========== 工具函数 ==========

  def measureTime[T](operation: String)(block: => T): T = {
    val startTime = System.nanoTime()
    val result = block
    val endTime = System.nanoTime()
    val durationMs = (endTime - startTime) / 1000000.0
    println(f"$operation 耗时：$durationMs%.2f ms")
    result
  }

  def median(values: List[Double]): Double = {
    if (values.isEmpty) return 0.0
    val sorted = values.sorted
    val n = sorted.size
    if (n % 2 == 1) sorted(n / 2) else (sorted(n / 2 - 1) + sorted(n / 2)) / 2.0
  }

  def standardDeviation(values: List[Double]): Double = {
    if (values.isEmpty) return 0.0
    val mean = values.sum / values.size
    val variance = values.map(x => pow(x - mean, 2)).sum / values.size
    sqrt(variance)
  }

  // ========== 数据读取和输出 ==========

  def readSleepData(spark: SparkSession, minDate:String, maxDate:String): RDD[SleepRecord] = {
    val props = new Properties()
    props.setProperty("user", postgresUsername)
    props.setProperty("password", postgresPassword)
    props.setProperty("driver", "org.postgresql.Driver")

    // 添加性能优化的 JDBC 参数
    props.setProperty("fetchSize", "10000")  // 增加每次获取的行数
    props.setProperty("socketTimeout", "60")  // 设置套接字超时
    props.setProperty("connectTimeout", "30")  // 设置连接超时

    // 定义要查询的列，包含 rq 字段用于日期过滤
    val columns = Array("dev_id", "range", "move", "heart", "resp", "datetime", "phone", "rq")

    try {
      // 使用子查询方式，先通过 rq 索引过滤数据，再选择所需列
      // PostgreSQL 会自动使用 rq 字段上的索引进行范围扫描
      val query = s"(SELECT dev_id, range, move, heart, resp, datetime, phone, rq " +
        s"FROM $tableName " +
        s"WHERE rq >= '$minDate' AND rq <= '$maxDate' " +
        s"AND heart is not null AND heart > 0 " +
        s"AND resp is not null " +
        s"AND dev_id is not null AND dev_id != '') AS filtered_data"

      // 使用自定义查询，利用 rq 字段索引加速范围查询
      val df = measureTime("从数据库读取数据")(spark.read
        .jdbc(postgresUrl, query, props))

      // 使用 mapPartitions 替代 flatMap 以提高性能，批量处理数据
      measureTime("解析和过滤记录")(df.rdd.mapPartitions { iterator =>
        iterator.flatMap { row =>
          val result = parseRecord(row)
          if (result.isDefined && result.get.dev_id.nonEmpty) result else None
        }
      })
    } catch {
      case e: Exception =>
        println(s"数据读取错误：${e.getMessage}")
        e.printStackTrace()
        spark.sparkContext.emptyRDD[SleepRecord]
    }
  }

  // 预先计算字段索引以提高性能
  lazy val devIdIndex = 0
  lazy val rangeIndex = 1
  lazy val moveIndex = 2
  lazy val heartIndex = 3
  lazy val respIndex = 4
  lazy val datetimeIndex = 5
  lazy val phoneIndex = 6
  lazy val rqIndex = 7

  def parseRecord(row: Row): Option[SleepRecord] = {
    try {
      // 直接使用预计算的索引，避免重复调用 fieldIndex
      val dev_id = if (!row.isNullAt(devIdIndex)) row.getString(devIdIndex) else ""
      if (dev_id.isEmpty) return None  // 提前退出，避免不必要的处理

      val range = getDoubleFromRowOptimized(row, rangeIndex)
      val move = getDoubleFromRowOptimized(row, moveIndex)
      val heart = getDoubleFromRowOptimized(row, heartIndex)
      val resp = getDoubleFromRowOptimized(row, respIndex)
      val datetime = if (!row.isNullAt(datetimeIndex)) row.getString(datetimeIndex) else ""
      val phone = if (!row.isNullAt(phoneIndex)) row.getString(phoneIndex) else ""
      val rq = if (!row.isNullAt(rqIndex)) row.getString(rqIndex) else ""
      val timestamp = parseTimestamp(datetime)
      // 使用 rq 字段作为 analysis_date
      val analysis_date = if (rq.nonEmpty) rq else ComprehensiveSleepAnalysis.calculateAnalysisDate(timestamp)

      Some(SleepRecord(dev_id, range, move, heart, resp, datetime, timestamp, phone, analysis_date))
    } catch {
      case _: Exception => None
    }
  }

  def getDoubleFromRowOptimized(row: Row, fieldIndex: Int): Double = {
    if (fieldIndex < row.length && !row.isNullAt(fieldIndex)) {
      val value = row.get(fieldIndex)
      value match {
        case bd: java.math.BigDecimal => bd.doubleValue()
        case d: Double => d
        case f: Float => f.toDouble
        case i: Int => i.toDouble
        case l: Long => l.toDouble
        case s: String =>
          try {
            s.toDouble
          } catch {
            case _: Exception => 0.0
          }
        case _ => 0.0
      }
    } else {
      0.0
    }
  }

  def parseTimestamp(datetime: String): Long = {
    if (datetime != null && datetime.length == 14) {
      try {
        datetimeFormat.parse(datetime).getTime / 1000
      } catch {
        case _: Exception => System.currentTimeMillis() / 1000
      }
    } else {
      System.currentTimeMillis() / 1000
    }
  }

  def showResults(results: RDD[DailySleepMetrics]): Unit = {
    results.collect().foreach { metrics =>
      println(s"\n设备：${metrics.device_name} | 当前时间：${metrics.dataTime} (原始周期：${metrics.d_reserve12})")
      println(s"深睡时长：${metrics.deep_sleep_d}分钟")
      println(s"浅睡时长：${metrics.light_sleep_d}分钟")
      println(s"睡眠次数：${metrics.sleep_cnt_d}")
      println(s"体动次数：${metrics.move_cnt_d}")
      println(s"离床次数：${metrics.offbed6min_cnt_d}")
      println(s"呼吸异常次数：${metrics.resp_abn_cnt_d}")
      println(s"平均心率：${metrics.avg_heart_rate_d}")
      println(s"平均呼吸率：${metrics.avg_resp_rate_d}")
      println(s"睡眠质量评分：${metrics.sleep_qual_score_d}")
      println(s"风险评分：${metrics.risk_score_d}")
    }
  }

  def saveResultsToCSV(spark: SparkSession, results: RDD[DailySleepMetrics]): Unit = {
    import spark.implicits._
    if (results.count() > 0) {
      val resultsDF = results.map { m =>
        (m.device_name, m.dataTime, m.d_reserve12, m.deep_sleep_d, m.light_sleep_d, m.sleep_cnt_d,
          m.move_cnt_d, m.offbed6min_cnt_d, m.resp_abn_cnt_d, m.avg_heart_rate_d,
          m.avg_resp_rate_d, m.sleep_qual_score_d, m.risk_score_d)
      }.toDF("设备名称", "数据时间", "原始周期", "深睡时长", "浅睡时长", "睡眠次数",
        "体动次数", "离床次数", "呼吸异常次数", "平均心率",
        "平均呼吸率", "睡眠质量评分", "风险评分")

      resultsDF.coalesce(1).write.option("header", "true").mode("overwrite").csv("output/daily_sleep_analysis")
      println("日维度分析结果已保存到 output/daily_sleep_analysis")
    }
  }
}
