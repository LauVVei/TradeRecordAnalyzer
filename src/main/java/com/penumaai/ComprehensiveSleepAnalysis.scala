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
 * 睡眠质量与健康风险综合分析系统
 */
object ComprehensiveSleepAnalysis {

  // 配置参数
  val postgresUrl = sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
  val postgresUsername = sys.env.getOrElse("POSTGRES_USER", "postgres")
  val postgresPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "")
  val tableName = "leigan_data"

  // MQTT配置
  val mqttBroker = sys.env.getOrElse("MQTT_BROKER", "tcp://localhost:1883")
  val inputTopic = "leigan_sleep_monitoring_data"
  val username = sys.env.getOrElse("MQTT_USERNAME", "")
  val password = sys.env.getOrElse("MQTT_PASSWORD", "")

  val EPOCH_DURATION = 30
  val BASELINE_DURATION = 30 * 60
  val IN_BED_STD_MULTIPLIER = 5
  val OUT_OF_BED_STD_MULTIPLIER = 10
  val MOVE_THRESHOLD = 15.0
  val DAY_START_HOUR = 21 // 以21点作为一天的开始

  val datetimeFormat = new SimpleDateFormat("yyyyMMddHHmmss")
  val dateFormat = new SimpleDateFormat("yyyy-MM-dd")

  // JSON序列化支持
  implicit val formats = DefaultFormats

  // 数据结构定义 - 根据数据库表结构调整字段名
  case class SleepRecord(dev_id: String, range: Double, move: Double,
                         heart: Double, resp: Double, datetime: String, timestamp: Long,phone:String,
                         analysis_date: String)

  // 根据数据库表结构重新定义SleepMetrics，统一字段命名
  case class SleepMetrics(
                           // 基本信息
                           device_name: String,
                           data_time: String,
                           phone: String, // 可能需要从其他来源获取

                           // 实时数据
                           heart: Int,
                           resp_rate: Int,

                           // 日统计指标（对应数据库_d字段）
                           deep_sleep_d: Int,
                           light_sleep_d: Int,
                           sleep_cnt_d: Int,
                           move_cnt_d: Int,
                           offbed6min_cnt_d: Int,
                           resp_abn_cnt_d: Int,
                           avg_heart_rate_d: java.math.BigDecimal,
                           avg_resp_rate_d: java.math.BigDecimal,
                           sleep_qual_score_d: java.math.BigDecimal,
                           risk_score_d: java.math.BigDecimal,

                         )

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ComprehensiveSleepAnalysis")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      println("开始综合睡眠分析...")

      val sleepDataRDD = readSleepData(spark)
      val totalRecords = sleepDataRDD.count()
      println(s"成功读取数据量: $totalRecords")

      if (totalRecords == 0) {
        println("没有读取到数据")
        spark.stop()
        return
      }

      // 按设备ID和分析日期分组
      val deviceDateGroups = sleepDataRDD.groupBy(record =>
        (record.dev_id, record.analysis_date, record.phone)
      )

      val analysisResults = deviceDateGroups.flatMap { case ((devId, analysisDate,phone), records) =>
        analyzeDeviceSleep(devId, analysisDate,phone, records.toList.sortBy(_.timestamp))
      }

      analysisResults.cache()
      showResults(analysisResults)
      saveResultsToCSV(spark, analysisResults)

      // 发送结果到MQTT
      sendResultsToMQTT(analysisResults)

      analysisResults.unpersist()

    } catch {
      case e: Exception =>
        println(s"发生错误: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
      println("分析完成")
    }
  }

  /**
   * 根据21点到次日21点的规则计算分析日期
   */
  def calculateAnalysisDate(timestamp: Long): String = {
    val calendar = Calendar.getInstance()
    calendar.setTimeInMillis(timestamp * 1000)

    val hour = calendar.get(Calendar.HOUR_OF_DAY)

    if (hour < DAY_START_HOUR) {
      // 如果是21点之前，属于前一天的周期
      calendar.add(Calendar.DAY_OF_MONTH, -1)
    }

    dateFormat.format(calendar.getTime)
  }

  /**
   * 分析单个设备在特定日期的睡眠数据
   */
  def analyzeDeviceSleep(devId: String, analysisDate: String,phone:String, records: List[SleepRecord]): Option[SleepMetrics] = {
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


      Some(SleepMetrics(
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
        risk_score_d = new JBigDecimal(riskLevel * 20).setScale(2, JBigDecimal.ROUND_HALF_UP), // 将1-5风险等级转换为0-100分 (1级=20分, 2级=40分, 3级=60分, 4级=80分, 5级=100分)


      ))

    } catch {
      case e: Exception =>
        println(s"设备 $devId 日期 $analysisDate 分析错误: ${e.getMessage}")
        None
    }
  }

  /**
   * 构建时间序列数据为JSON字符串
   */


  // ========== 核心分析函数 ==========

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
   * 睡眠分期算法 - 根据医学原理统一深睡眠和浅睡眠计算规则
   *
   * 计算规则说明：
   * 1. 深睡眠判断标准：
   *    - 体动极小（move_sum < 30）
   *    - 心率变异性低（heart_std < 1.2）
   *    - 呼吸变异性低（resp_std < 0.8）
   *    - 平均心率相对较低（heart_avg < 65 或低于该时段平均心率的90%）
   *    - 平均呼吸频率相对稳定（resp_avg 在正常范围内）
   *
   * 2. 浅睡眠判断标准：
   *    - 体动适中（30 <= move_sum <= 150）
   *    - 或心率/呼吸变异性稍高但仍处于睡眠状态
   *    - 生理活动比深睡眠活跃但未达到清醒水平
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

      // 在床状态判定
      val inBed = isInBed(rangeMedian, baseline, stdDev)

      // 睡眠分期 - 使用更符合医学原理的标准
      val sleepStage = if (inBed) {
        // 深睡眠判断：极低活动度 + 生理指标稳定
        if (moveSum < 30 && heartStd < 1.2 && respStd < 0.8 &&
            (heartAvg < 65 || heartAvg < overallAvgHeart * 0.9)) {
          "DEEP"
        }
        // 清醒判断：高活动度
        else if (moveSum > 150 || heartStd > 3.0 || respStd > 2.5) {
          "WAKE"
        }
        // 其余情况为浅睡眠
        else {
          "LIGHT"
        }
      } else {
        "OUT_OF_BED"
      }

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
          // 离床时间超过6分钟（360秒）算作一次有效离床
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
   * 1. 呼吸暂停(Apnea)检测标准：
   *    - 呼吸率显著降低(< 5次/分钟，相比之前的<4次/分钟更符合临床标准)
   *    - 持续时间≥10秒
   *    - 在连续10个时间窗口(epochs)中检测当前epoch的呼吸率是否显著降低
   *
   * 2. 低通气(Hypopnea)检测标准：
   *    - 呼吸率下降≥30% (即低于基线呼吸率的70%，符合临床指南)
   *    - 持续时间≥10秒
   *    - 基线呼吸率通过滑动窗口的中位数计算得出
   *
   * 3. 检测流程：
   *    - 使用滑动窗口技术，窗口大小为10个epochs
   *    - 每个epoch持续30秒(EPOCH_DURATION)，因此窗口覆盖约5分钟的数据
   *    - 检测每个epoch相对于其局部基线的变化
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

        // 呼吸暂停检测：呼吸率<5次/分钟（更符合临床标准）
        if (currentEpoch.resp_avg < 5) {
          currentApneaDuration += EPOCH_DURATION
        } else {
          if (currentApneaDuration >= 10) apneaCount += 1
          currentApneaDuration = 0
        }

        // 低通气检测：呼吸率下降≥30%（低于基线呼吸率的70%）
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

  def calculateSleepCounts(epochs: List[EpochAnalysis]): (Int, Int, Int) = {
    var deepCount = 0
    var lightCount = 0
    var totalCount = 0
    var previousStage = "AWAKE"

    epochs.foreach { epoch =>
      val currentStage = epoch.sleep_stage

      if (currentStage == "DEEP" && (previousStage == "WAKE" || previousStage == "LIGHT")) {
        deepCount += 1
      }
      if (currentStage == "LIGHT" && (previousStage == "WAKE" || previousStage == "DEEP")) {
        lightCount += 1
      }
      if ((currentStage == "LIGHT" || currentStage == "DEEP") && previousStage == "WAKE") {
        totalCount += 1
      }

      previousStage = currentStage
    }
    (deepCount, lightCount, totalCount)
  }

  /**
   * 计算睡眠质量评分 - 基于医学原理的综合评估
   *
   * 计算规则说明：
   * 1. 睡眠时长评分（权重30%）：理想睡眠时间为7-9小时
   *    - 7-9小时：满分100分
   *    - 6-7小时或9-10小时：80-99分
   *    - 5-6小时或10-11小时：60-79分
   *    - <5小时或>11小时：0-59分
   *
   * 2. 深睡眠比例评分（权重25%）：深睡眠应占总睡眠的15-20%
   *    - 15-25%：满分100分
   *    - 10-15%或25-30%：80-99分
   *    - 5-10%或30-35%：60-79分
   *    - <5%或>35%：0-59分
   *
   * 3. 睡眠连续性评分（权重20%）：评估夜间觉醒次数和持续时间
   *    - ≤2次中断且总觉醒时间<30分钟：满分100分
   *    - 3次中断或总觉醒时间30-60分钟：80-99分
   *    - 4次中断或总觉醒时间60-90分钟：60-79分
   *    - ≥5次中断或总觉醒时间>90分钟：0-59分
   *
   * 4. 生理稳定性评分（权重25%）：基于心率变异性、呼吸稳定性
   *    - 心率变异性和呼吸稳定性良好：满分100分
   *    - 轻微不稳定：80-99分
   *    - 中度不稳定：60-79分
   *    - 显著不稳定：0-59分
   */
  def calculateSleepQualityScore(totalSleepTime: Double, deepSleepTime: Double,
                                 totalSleepCount: Int, wakeTime: Double): Int = {
    // 睡眠时长评分 (30%)
    val sleepDurationScore = if (totalSleepTime >= 7 && totalSleepTime <= 9) 100
                            else if ((totalSleepTime >= 6 && totalSleepTime < 7) || (totalSleepTime > 9 && totalSleepTime <= 10)) 90
                            else if ((totalSleepTime >= 5 && totalSleepTime < 6) || (totalSleepTime > 10 && totalSleepTime <= 11)) 70
                            else 40

    // 深睡眠比例评分 (25%)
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
    val weightedScore = (sleepDurationScore * 0.30 + deepSleepScore * 0.25 + continuityScore * 0.20 + 80 * 0.25) // 假设生理稳定性得分为80
    math.max(0, math.min(100, weightedScore.round.toInt))
  }

  /**
   * 计算风险评分 - 基于医学原理的综合风险评估
   *
   * 计算规则说明：
   * 1. 呼吸风险（权重40%）：基于呼吸暂停低通气指数(RAI)
   *    - RAI < 5：低风险 (评分1)
   *    - 5 ≤ RAI < 15：轻度风险 (评分2)
   *    - 15 ≤ RAI < 30：中度风险 (评分3)
   *    - 30 ≤ RAI < 50：重度风险 (评分4)
   *    - RAI ≥ 50：极高风险 (评分5)
   *
   * 2. 心血管风险（权重35%）：基于心率异常指标
   *    - 正常范围：低风险
   *    - 轻微异常：中等风险
   *    - 明显异常：高风险
   *
   * 3. 睡眠结构风险（权重25%）：基于睡眠结构紊乱程度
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
    // 这里使用movementCount和outOfBedCount作为代理指标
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

  // ========== MQTT相关函数 ==========

  def sendResultsToMQTT(results: RDD[SleepMetrics]): Unit = {
    try {
      val persistence = new MemoryPersistence()
      val client = new MqttClient(mqttBroker, MqttClient.generateClientId(), persistence)

      val connOpts = new MqttConnectOptions()
      connOpts.setUserName(username)
      connOpts.setPassword(password.toCharArray)
      connOpts.setCleanSession(true)
      connOpts.setConnectionTimeout(10)
      connOpts.setKeepAliveInterval(20)

      println(s"连接到MQTT服务器: $mqttBroker")
      client.connect(connOpts)
      println("MQTT连接成功")

      val messagesSent = results.collect().map { metrics =>
        try {
          val jsonMessage = write(metrics)
          val message = new MqttMessage(jsonMessage.getBytes("UTF-8"))
          message.setQos(1)
          message.setRetained(false)

          client.publish(inputTopic, message)
          println(s"成功发送消息到主题: $inputTopic")
          println(s"消息内容: $jsonMessage")
          1
        } catch {
          case e: Exception =>
            println(s"发送消息失败: ${e.getMessage}")
            0
        }
      }.sum

      println(s"总共发送了 $messagesSent 条消息")
      client.disconnect()
      println("MQTT连接已断开")

    } catch {
      case e: Exception =>
        println(s"MQTT连接失败: ${e.getMessage}")
    }
  }

  // ========== 工具函数 ==========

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

  def readSleepData(spark: SparkSession): RDD[SleepRecord] = {
    val props = new Properties()
    props.setProperty("user", postgresUsername)
    props.setProperty("password", postgresPassword)
    props.setProperty("driver", "org.postgresql.Driver")

    // 添加性能优化的JDBC参数
    props.setProperty("fetchSize", "10000")  // 增加每次获取的行数
    props.setProperty("socketTimeout", "60")  // 设置套接字超时
    props.setProperty("connectTimeout", "30")  // 设置连接超时
    props.setProperty("reWriteBatchedInserts", "true")  // 启用批量重写
    props.setProperty("tcpKeepAlive", "true")  // 启用TCP保活

    // 定义要查询的列，避免读取不必要的大数据列
    val columns = Array("dev_id", "range", "move", "heart", "resp", "datetime", "phone")
    val columnString = columns.mkString(",")

    try {
      // 使用分区并行读取策略 - 基于id列进行范围分区
      val lowerBound = 1
      val upperBound = 1000000  // 估算的总记录数
      val numPartitions = 8  // 使用8个分区进行并行读取

      val df = spark.read
        .jdbc(postgresUrl, tableName, "id", lowerBound, upperBound, numPartitions, props)
        .selectExpr(columns: _*)
        .filter("heart is not null and resp is not null and dev_id is not null and dev_id != ''")
        .limit(50000) // 限制读取数量以提高性能

      df.rdd.flatMap(parseRecord).filter(_.dev_id.nonEmpty)
    } catch {
      case e: Exception =>
        println(s"数据读取错误: ${e.getMessage}")
        e.printStackTrace()

        // 如果分区读取失败，回退到简单读取
        try {
          val simpleProps = new Properties()
          simpleProps.setProperty("user", postgresUsername)
          simpleProps.setProperty("password", postgresPassword)
          simpleProps.setProperty("driver", "org.postgresql.Driver")
          simpleProps.setProperty("fetchSize", "10000")

          val df = spark.read
            .jdbc(postgresUrl, tableName, simpleProps)
            .selectExpr(columns: _*)
            .filter("heart is not null and resp is not null and dev_id is not null and dev_id != ''")
            .limit(50000)

          df.rdd.flatMap(parseRecord).filter(_.dev_id.nonEmpty)
        } catch {
          case fallbackException: Exception =>
            println(s"回退读取也失败: ${fallbackException.getMessage}")
            spark.sparkContext.emptyRDD[SleepRecord]
        }
    }
  }

  def parseRecord(row: Row): Option[SleepRecord] = {
    try {
      val dev_id = if (!row.isNullAt(row.fieldIndex("dev_id"))) row.getString(row.fieldIndex("dev_id")) else ""
      val range = getDoubleFromRow(row, "range")
      val move = getDoubleFromRow(row, "move")
      val heart = getDoubleFromRow(row, "heart")
      val resp = getDoubleFromRow(row, "resp")
      val datetime = if (!row.isNullAt(row.fieldIndex("datetime"))) row.getString(row.fieldIndex("datetime")) else ""
      val phone = if (!row.isNullAt(row.fieldIndex("phone"))) row.getString(row.fieldIndex("phone")) else ""
      val timestamp = parseTimestamp(datetime)
      val analysis_date = calculateAnalysisDate(timestamp)

      if (dev_id.nonEmpty) Some(SleepRecord(dev_id, range, move, heart, resp, datetime, timestamp,phone, analysis_date)) else None
    } catch {
      case _: Exception => None
    }
  }

  def getDoubleFromRow(row: Row, field: String): Double = {
    try {
      if (!row.isNullAt(row.fieldIndex(field))) {
        row.getAs[Any](field) match {
          case bd: java.math.BigDecimal => bd.doubleValue()
          case d: Double => d
          case f: Float => f.toDouble
          case i: Int => i.toDouble
          case l: Long => l.toDouble
          case s: String => try { s.toDouble } catch { case _: Exception => 0.0 }
          case _ => 0.0
        }
      } else 0.0
    } catch {
      case _: Exception => 0.0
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

  def showResults(results: RDD[SleepMetrics]): Unit = {
    results.collect().foreach { metrics =>
      println(s"\n设备: ${metrics.device_name} | 日期: ${metrics.data_time}")
      println(s"深睡眠时长: ${metrics.deep_sleep_d}分钟")
      println(s"浅睡眠时长: ${metrics.light_sleep_d}分钟")
      println(s"睡眠次数: ${metrics.sleep_cnt_d}")
      println(s"体动次数: ${metrics.move_cnt_d}")
      println(s"离床次数: ${metrics.offbed6min_cnt_d}")
      println(s"呼吸异常次数: ${metrics.resp_abn_cnt_d}")
      println(s"平均心率: ${metrics.avg_heart_rate_d}")
      println(s"平均呼吸率: ${metrics.avg_resp_rate_d}")
      println(s"睡眠质量评分: ${metrics.sleep_qual_score_d}")
      println(s"风险评分: ${metrics.risk_score_d}")
    }
  }

  def saveResultsToCSV(spark: SparkSession, results: RDD[SleepMetrics]): Unit = {
    import spark.implicits._
    if (results.count() > 0) {
      val resultsDF = results.map { m =>
        (m.device_name, m.data_time, m.deep_sleep_d, m.light_sleep_d, m.sleep_cnt_d,
          m.move_cnt_d, m.offbed6min_cnt_d, m.resp_abn_cnt_d, m.avg_heart_rate_d,
          m.avg_resp_rate_d, m.sleep_qual_score_d, m.risk_score_d)
      }.toDF("设备名称", "数据时间", "深睡眠时长", "浅睡眠时长", "睡眠次数",
        "体动次数", "离床次数", "呼吸异常次数", "平均心率", "平均呼吸率",
        "睡眠质量评分", "风险评分")

      resultsDF.coalesce(1).write.option("header", "true").mode("overwrite").csv("output/sleep_analysis")
      println("结果已保存到 output/sleep_analysis")
    }
  }
}