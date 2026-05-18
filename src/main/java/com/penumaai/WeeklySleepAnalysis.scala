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
 * 周维度睡眠质量与健康风险综合分析系统
 * 基于日维度数据 leigan_sleep_monitoring_data_day 进行周统计
 * 结果写入 MQTT 和数据库表 leigan_sleep_monitoring_data_week
 */
object WeeklySleepAnalysis {

  // 配置参数
  val postgresUrl = sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
  val postgresUsername = sys.env.getOrElse("POSTGRES_USER", "postgres")
  val postgresPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "")
  val dayTableName = "leigan_sleep_monitoring_data_day"
  val weekTableName = "leigan_sleep_monitoring_data_week"

  // MQTT 配置
  val mqttBroker = sys.env.getOrElse("MQTT_BROKER", "tcp://localhost:1883")
  val mqttOutputTopic = "leigan_sleep_monitoring_data"
  val username = sys.env.getOrElse("MQTT_USERNAME", "")
  val password = sys.env.getOrElse("MQTT_PASSWORD", "")

  val datetimeFormat = new SimpleDateFormat("yyyyMMddHHmmss")
  val dateFormat = new SimpleDateFormat("yyyyMMdd")

  // JSON 序列化支持
  implicit val formats = DefaultFormats

  // 日维度数据结构（用于从数据库读取）
  case class DailySleepMetrics(
                                device_name: String,
                                dataTime: String,
                                phone: String,
                                deep_sleep_d: Int,
                                light_sleep_d: Int,
                                sleep_cnt_d: Int,
                                move_cnt_d: Int,
                                offbed6min_cnt_d: Int,
                                resp_abn_cnt_d: Int,
                                avg_heart_rate_d: JBigDecimal,
                                avg_resp_rate_d: JBigDecimal,
                                sleep_qual_score_d: JBigDecimal,
                                risk_score_d: JBigDecimal,
                                d_reserve1: String,
                                d_reserve2: String,
                                d_reserve3: String,
                                d_reserve4: String,
                                d_reserve5: String,
                                d_reserve6: String,
                                d_reserve7: String,
                                d_reserve8: String,
                                d_reserve9: String,
                                d_reserve10: String,
                                d_reserve11: String,
                                d_reserve12: String,
                                d_reserve13: Int,
                                d_reserve14: Int,
                                d_reserve15: Int,
                                d_reserve16: Int,
                                d_reserve17: Int,
                                d_reserve18: JBigDecimal,
                                d_reserve19: JBigDecimal,
                                d_reserve20: JBigDecimal,
                                d_reserve21: JBigDecimal,
                                d_reserve22: java.sql.Date,
                                d_reserve23: java.sql.Date
                              )

  // 周维度数据结构（用于输出）
  case class WeeklySleepMetrics(
                                 // 基本信息
                                 device_name: String,
                                 dataTime: String, // 当前生成时间
                                 phone: String,

                                 // 周统计指标
                                 deep_sleep_w: Int, // 每周深睡时长（分钟）
                                 light_sleep_w: Int, // 每周浅睡时长（分钟）
                                 sleep_cnt_w: Int, // 每周睡眠次数
                                 move_cnt_w: Int, // 每周体动次数
                                 offbed6min_cnt_w: Int, // 每周离床次数
                                 resp_abn_cnt_w: Int, // 每周呼吸异常次数
                                 avg_heart_rate_w: JBigDecimal, // 每周平均心率
                                 avg_resp_rate_w: JBigDecimal, // 每周平均呼吸率
                                 sleep_qual_score_w: JBigDecimal, // 每周睡眠质量评分
                                 risk_score_w: JBigDecimal, // 每周风险评分

                                 // 保留字段
                                 w_reserve1: String,
                                 w_reserve2: String,
                                 w_reserve3: String,
                                 w_reserve4: String,
                                 w_reserve5: String,
                                 w_reserve6: String,
                                 w_reserve7: String,
                                 w_reserve8: String,
                                 w_reserve9: String,
                                 w_reserve10: String,
                                 w_reserve11: String,
                                 w_reserve12: String, // 年度第几周（格式：yyyy-Www）
                                 w_reserve13: Int,
                                 w_reserve14: Int,
                                 w_reserve15: Int,
                                 w_reserve16: Int,
                                 w_reserve17: Int,
                                 w_reserve18: JBigDecimal,
                                 w_reserve19: JBigDecimal,
                                 w_reserve20: JBigDecimal,
                                 w_reserve21: JBigDecimal,
                                 w_reserve22: java.sql.Date,
                                 w_reserve23: java.sql.Date
                               )

  def main(args: Array[String]): Unit = {
    // 设置并行度参数
    val numPartitions = scala.math.max(Runtime.getRuntime.availableProcessors() * 4, 16)

    val spark = SparkSession.builder()
      .appName("WeeklySleepAnalysis")
      .master("local[*]")
      .config("spark.default.parallelism", numPartitions.toString)
      .config("spark.sql.shuffle.partitions", numPartitions.toString)
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      println("开始周维度睡眠分析...")
      println(s"设置并行度：$numPartitions")

      // 从日维度表读取数据
      val minDate = args(0)
      val maxDate = args(1)
      val dailyDataRDD = readDailyData(spark, minDate, maxDate).repartition(numPartitions)
      val totalRecords = dailyDataRDD.count()
      println(s"成功读取日维度数据量：$totalRecords")

      if (totalRecords == 0) {
        println("没有读取到数据")
        spark.stop()
        return
      }

      // 按设备 ID 和周分组
      val deviceWeekGroups = dailyDataRDD.map { record =>
        val weekNum = getWeekOfYear(record.d_reserve12)
        ((record.device_name, weekNum, record.phone), record)
      }.aggregateByKey(ListBuffer.newBuilder[DailySleepMetrics])(
        (builder, record) => builder += record,
        (builder1, builder2) => builder1 ++= builder2.result()
      ).mapValues(_.result())

      // 分析周维度数据
      val analysisResults = deviceWeekGroups.flatMap { case ((device_name, weekNum, phone), records) =>
        analyzeDeviceWeeklySleep(device_name, weekNum, phone, records.toList)
      }

      analysisResults.cache()
      showResults(analysisResults)

      // 保存结果到数据库
      saveResultsToDatabase(spark, analysisResults)

      // 发送结果到 MQTT
      sendResultsToMQTT(analysisResults)

      analysisResults.unpersist()

    } catch {
      case e: Exception =>
        println(s"发生错误：${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
      println("周维度分析完成")
    }
  }

  /**
   * 获取日期对应的年度第几周（格式：yyyy-Www）
   */
  def getWeekOfYear(dateStr: String): String = {
    try {
      val date = dateFormat.parse(dateStr)
      val calendar = Calendar.getInstance()
      calendar.setTime(date)

      // 设置为周一为一周的开始
      calendar.setFirstDayOfWeek(Calendar.MONDAY)
      calendar.setMinimalDaysInFirstWeek(4)

      val year = calendar.get(Calendar.YEAR)
      val week = calendar.get(Calendar.WEEK_OF_YEAR)

      f"$year-W$week%02d"
    } catch {
      case _: Exception => "unknown"
    }
  }

  /**
   * 分析单个设备在特定周的睡眠数据
   */
  def analyzeDeviceWeeklySleep(device_name: String, weekNum: String, phone: String, records: List[DailySleepMetrics]): Option[WeeklySleepMetrics] = {
    if (records.isEmpty) return None

    try {
      // 过滤掉 null 值
      val validRecords = records.filter(_ != null)
      if (validRecords.isEmpty) return None

      // 计算周统计指标
      val deepSleepTotal = validRecords.map(r => if (r.deep_sleep_d > 0) r.deep_sleep_d else 0).sum
      val lightSleepTotal = validRecords.map(r => if (r.light_sleep_d > 0) r.light_sleep_d else 0).sum
      val sleepCntTotal = validRecords.map(r => if (r.sleep_cnt_d > 0) r.sleep_cnt_d else 0).sum
      val moveCntTotal = validRecords.map(r => if (r.move_cnt_d > 0) r.move_cnt_d else 0).sum
      val offbedCntTotal = validRecords.map(r => if (r.offbed6min_cnt_d > 0) r.offbed6min_cnt_d else 0).sum
      val respAbnCntTotal = validRecords.map(r => if (r.resp_abn_cnt_d > 0) r.resp_abn_cnt_d else 0).sum

      // 计算平均值（心率和呼吸率）
      val validHeartRates = validRecords.filter(r => r.avg_heart_rate_d != null && r.avg_heart_rate_d.doubleValue() > 0)
      val validRespRates = validRecords.filter(r => r.avg_resp_rate_d != null && r.avg_resp_rate_d.doubleValue() > 0)
      
      val avgHeartRate = if (validHeartRates.nonEmpty) {
        new JBigDecimal(validHeartRates.map(_.avg_heart_rate_d.doubleValue()).sum / validHeartRates.size)
          .setScale(2, JBigDecimal.ROUND_HALF_UP)
      } else {
        new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP)
      }

      val avgRespRate = if (validRespRates.nonEmpty) {
        new JBigDecimal(validRespRates.map(_.avg_resp_rate_d.doubleValue()).sum / validRespRates.size)
          .setScale(2, JBigDecimal.ROUND_HALF_UP)
      } else {
        new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP)
      }

      // 计算周睡眠质量评分（取平均值）
      val validQualityScores = validRecords.filter(r => r.sleep_qual_score_d != null && r.sleep_qual_score_d.doubleValue() > 0)
      val avgQualityScore = if (validQualityScores.nonEmpty) {
        new JBigDecimal(validQualityScores.map(_.sleep_qual_score_d.doubleValue()).sum / validQualityScores.size)
          .setScale(2, JBigDecimal.ROUND_HALF_UP)
      } else {
        new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP)
      }

      // 计算周风险评分（取平均值）
      val validRiskScores = validRecords.filter(r => r.risk_score_d != null && r.risk_score_d.doubleValue() > 0)
      val avgRiskScore = if (validRiskScores.nonEmpty) {
        new JBigDecimal(validRiskScores.map(_.risk_score_d.doubleValue()).sum / validRiskScores.size)
          .setScale(2, JBigDecimal.ROUND_HALF_UP)
      } else {
        new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP)
      }

      Some(WeeklySleepMetrics(
        device_name = device_name,
        dataTime = getCurrentDateTime(),
        phone = phone,

        deep_sleep_w = deepSleepTotal.round.toInt,
        light_sleep_w = lightSleepTotal.round.toInt,
        sleep_cnt_w = sleepCntTotal.round.toInt,
        move_cnt_w = moveCntTotal.round.toInt,
        offbed6min_cnt_w = offbedCntTotal.round.toInt,
        resp_abn_cnt_w = respAbnCntTotal.round.toInt,
        avg_heart_rate_w = avgHeartRate,
        avg_resp_rate_w = avgRespRate,
        sleep_qual_score_w = avgQualityScore,
        risk_score_w = avgRiskScore,

        w_reserve1 = null,
        w_reserve2 = null,
        w_reserve3 = null,
        w_reserve4 = null,
        w_reserve5 = null,
        w_reserve6 = null,
        w_reserve7 = null,
        w_reserve8 = null,
        w_reserve9 = null,
        w_reserve10 = null,
        w_reserve11 = null,
        w_reserve12 = weekNum, // 存储年度第几周（格式：yyyy-Www）
        w_reserve13 = validRecords.size, // 有效天数
        w_reserve14 = 0,
        w_reserve15 = 0,
        w_reserve16 = 0,
        w_reserve17 = 0,
        w_reserve18 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
        w_reserve19 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
        w_reserve20 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
        w_reserve21 = new JBigDecimal(0.0).setScale(2, JBigDecimal.ROUND_HALF_UP),
        w_reserve22 = null,
        w_reserve23 = null
      ))

    } catch {
      case e: Exception =>
        println(s"设备 $device_name 周 $weekNum 分析错误：${e.getMessage}")
        e.printStackTrace()
        None
    }
  }

  /**
   * 获取当前日期时间
   */
  def getCurrentDateTime(): String = {
    val sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
    sdf.format(new Date())
  }

  // ========== MQTT 相关函数 ==========

  def sendResultsToMQTT(results: RDD[WeeklySleepMetrics]): Unit = {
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

          client.publish(mqttOutputTopic, message)
          println(s"成功发送周维度分析消息到主题：$mqttOutputTopic")
          println(s"设备：${metrics.device_name}, 周：${metrics.w_reserve12}")
          1
        } catch {
          case e: Exception =>
            println(s"发送周维度分析消息失败：${e.getMessage}")
            e.printStackTrace()
            0
        }
      }.sum

      println(s"总共发送了 $messagesSent 条周维度分析消息")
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

  // ========== 数据读取和输出 ==========

  def readDailyData(spark: SparkSession, minDate: String, maxDate: String): RDD[DailySleepMetrics] = {
    val props = new Properties()
    props.setProperty("user", postgresUsername)
    props.setProperty("password", postgresPassword)
    props.setProperty("driver", "org.postgresql.Driver")

    // 添加性能优化的 JDBC 参数
    props.setProperty("fetchSize", "10000")
    props.setProperty("socketTimeout", "60")
    props.setProperty("connectTimeout", "30")

    try {
      // 从日维度表读取数据
      val df = measureTime("从数据库读取日维度数据")(spark.read
        .jdbc(postgresUrl, dayTableName, props)
        .filter(s"d_reserve12 >= '$minDate' AND d_reserve12 <= '$maxDate'")
        .filter("device_name is not null AND device_name != ''"))

      // 使用 mapPartitions 处理数据
      measureTime("解析日维度记录")(df.rdd.mapPartitions { iterator =>
        iterator.flatMap { row =>
          parseDailyRecord(row)
        }
      })
    } catch {
      case e: Exception =>
        println(s"数据读取错误：${e.getMessage}")
        e.printStackTrace()
        spark.sparkContext.emptyRDD[DailySleepMetrics]
    }
  }

  def parseDailyRecord(row: Row): Option[DailySleepMetrics] = {
    try {
      val device_name = if (!row.isNullAt(1)) row.getAs[String]("device_name") else ""
      if (device_name.isEmpty) return None

      val deep_sleep_d = if (!row.isNullAt(2)) row.getInt(2) else 0
      val light_sleep_d = if (!row.isNullAt(3)) row.getInt(3) else 0
      val sleep_cnt_d = if (!row.isNullAt(4)) row.getInt(4) else 0
      val move_cnt_d = if (!row.isNullAt(5)) row.getInt(5) else 0
      val offbed6min_cnt_d = if (!row.isNullAt(6)) row.getInt(6) else 0
      val resp_abn_cnt_d = if (!row.isNullAt(7)) row.getInt(7) else 0
      
      val avg_heart_rate_d = if (!row.isNullAt(8)) row.getAs[JBigDecimal](8) else new JBigDecimal(0.0)
      val avg_resp_rate_d = if (!row.isNullAt(9)) row.getAs[JBigDecimal](9) else new JBigDecimal(0.0)
      val sleep_qual_score_d = if (!row.isNullAt(10)) row.getAs[JBigDecimal](10) else new JBigDecimal(0.0)
      val risk_score_d = if (!row.isNullAt(11)) row.getAs[JBigDecimal](11) else new JBigDecimal(0.0)

      val dataTime = if (!row.isNullAt(36)) row.getString(36) else ""
      val phone = if (!row.isNullAt(35)) row.getString(35) else ""

      Some(DailySleepMetrics(
        device_name = device_name,
        dataTime = dataTime,
        phone = phone,
        deep_sleep_d = deep_sleep_d,
        light_sleep_d = light_sleep_d,
        sleep_cnt_d = sleep_cnt_d,
        move_cnt_d = move_cnt_d,
        offbed6min_cnt_d = offbed6min_cnt_d,
        resp_abn_cnt_d = resp_abn_cnt_d,
        avg_heart_rate_d = avg_heart_rate_d,
        avg_resp_rate_d = avg_resp_rate_d,
        sleep_qual_score_d = sleep_qual_score_d,
        risk_score_d = risk_score_d,
        d_reserve1 = if (!row.isNullAt(12)) row.getString(12) else null,
        d_reserve2 = if (!row.isNullAt(13)) row.getString(13) else null,
        d_reserve3 = if (!row.isNullAt(14)) row.getString(14) else null,
        d_reserve4 = if (!row.isNullAt(15)) row.getString(15) else null,
        d_reserve5 = if (!row.isNullAt(16)) row.getString(16) else null,
        d_reserve6 = if (!row.isNullAt(17)) row.getString(17) else null,
        d_reserve7 = if (!row.isNullAt(18)) row.getString(18) else null,
        d_reserve8 = if (!row.isNullAt(19)) row.getString(19) else null,
        d_reserve9 = if (!row.isNullAt(20)) row.getString(20) else null,
        d_reserve10 = if (!row.isNullAt(21)) row.getString(21) else null,
        d_reserve11 = if (!row.isNullAt(22)) row.getString(22) else null,
        d_reserve12 = if (!row.isNullAt(23)) row.getString(23) else null,
        d_reserve13 = if (!row.isNullAt(24)) row.getInt(24) else 0,
        d_reserve14 = if (!row.isNullAt(25)) row.getInt(25) else 0,
        d_reserve15 = if (!row.isNullAt(26)) row.getInt(26) else 0,
        d_reserve16 = if (!row.isNullAt(27)) row.getInt(27) else 0,
        d_reserve17 = if (!row.isNullAt(28)) row.getInt(28) else 0,
        d_reserve18 = if (!row.isNullAt(29)) row.getAs[JBigDecimal](29) else new JBigDecimal(0.0),
        d_reserve19 = if (!row.isNullAt(30)) row.getAs[JBigDecimal](30) else new JBigDecimal(0.0),
        d_reserve20 = if (!row.isNullAt(31)) row.getAs[JBigDecimal](31) else new JBigDecimal(0.0),
        d_reserve21 = if (!row.isNullAt(32)) row.getAs[JBigDecimal](32) else new JBigDecimal(0.0),
        d_reserve22 = if (!row.isNullAt(33)) row.getAs[java.sql.Date](33) else null,
        d_reserve23 = if (!row.isNullAt(34)) row.getAs[java.sql.Date](34) else null
      ))
    } catch {
      case e: Exception =>
        println(s"解析日维度记录失败：${e.getMessage}")
        None
    }
  }

  def showResults(results: RDD[WeeklySleepMetrics]): Unit = {
    results.collect().foreach { metrics =>
      println(s"\n设备：${metrics.device_name} | 周：${metrics.w_reserve12}")
      println(s"深睡时长：${metrics.deep_sleep_w}分钟")
      println(s"浅睡时长：${metrics.light_sleep_w}分钟")
      println(s"睡眠次数：${metrics.sleep_cnt_w}")
      println(s"体动次数：${metrics.move_cnt_w}")
      println(s"离床次数：${metrics.offbed6min_cnt_w}")
      println(s"呼吸异常次数：${metrics.resp_abn_cnt_w}")
      println(s"平均心率：${metrics.avg_heart_rate_w}")
      println(s"平均呼吸率：${metrics.avg_resp_rate_w}")
      println(s"睡眠质量评分：${metrics.sleep_qual_score_w}")
      println(s"风险评分：${metrics.risk_score_w}")
    }
  }

  def saveResultsToDatabase(spark: SparkSession, results: RDD[WeeklySleepMetrics]): Unit = {
    val resultCount = results.count()
    if (resultCount > 0) {
      println(s"准备保存 $resultCount 条周维度数据到数据库表 $weekTableName")

      try {
        import java.sql.{Connection, DriverManager, PreparedStatement}
        Class.forName("org.postgresql.Driver")

        val conn = DriverManager.getConnection(postgresUrl, postgresUsername, postgresPassword)
        conn.setAutoCommit(false)

        val upsertSql = s"""
          INSERT INTO $weekTableName (
            id, device_name, deep_sleep_w, light_sleep_w, sleep_cnt_w, move_cnt_w,
            offbed6min_cnt_w, resp_abn_cnt_w, avg_heart_rate_w, avg_resp_rate_w,
            sleep_qual_score_w, risk_score_w, w_reserve1, w_reserve2, w_reserve3,
            w_reserve4, w_reserve5, w_reserve6, w_reserve7, w_reserve8, w_reserve9,
            w_reserve10, w_reserve11, w_reserve12, w_reserve13, w_reserve14, w_reserve15,
            w_reserve16, w_reserve17, w_reserve18, w_reserve19, w_reserve20, w_reserve21,
            w_reserve22, w_reserve23, phone, data_time
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,  ?)
          ON CONFLICT (id) DO UPDATE SET
            device_name = EXCLUDED.device_name,
            deep_sleep_w = EXCLUDED.deep_sleep_w,
            light_sleep_w = EXCLUDED.light_sleep_w,
            sleep_cnt_w = EXCLUDED.sleep_cnt_w,
            move_cnt_w = EXCLUDED.move_cnt_w,
            offbed6min_cnt_w = EXCLUDED.offbed6min_cnt_w,
            resp_abn_cnt_w = EXCLUDED.resp_abn_cnt_w,
            avg_heart_rate_w = EXCLUDED.avg_heart_rate_w,
            avg_resp_rate_w = EXCLUDED.avg_resp_rate_w,
            sleep_qual_score_w = EXCLUDED.sleep_qual_score_w,
            risk_score_w = EXCLUDED.risk_score_w,
            w_reserve1 = EXCLUDED.w_reserve1,
            w_reserve2 = EXCLUDED.w_reserve2,
            w_reserve3 = EXCLUDED.w_reserve3,
            w_reserve4 = EXCLUDED.w_reserve4,
            w_reserve5 = EXCLUDED.w_reserve5,
            w_reserve6 = EXCLUDED.w_reserve6,
            w_reserve7 = EXCLUDED.w_reserve7,
            w_reserve8 = EXCLUDED.w_reserve8,
            w_reserve9 = EXCLUDED.w_reserve9,
            w_reserve10 = EXCLUDED.w_reserve10,
            w_reserve11 = EXCLUDED.w_reserve11,
            w_reserve12 = EXCLUDED.w_reserve12,
            w_reserve13 = EXCLUDED.w_reserve13,
            w_reserve14 = EXCLUDED.w_reserve14,
            w_reserve15 = EXCLUDED.w_reserve15,
            w_reserve16 = EXCLUDED.w_reserve16,
            w_reserve17 = EXCLUDED.w_reserve17,
            w_reserve18 = EXCLUDED.w_reserve18,
            w_reserve19 = EXCLUDED.w_reserve19,
            w_reserve20 = EXCLUDED.w_reserve20,
            w_reserve21 = EXCLUDED.w_reserve21,
            w_reserve22 = EXCLUDED.w_reserve22,
            w_reserve23 = EXCLUDED.w_reserve23,
            phone = EXCLUDED.phone,
            data_time = EXCLUDED.data_time
        """

        val pstmt = conn.prepareStatement(upsertSql)
        var batchCount = 0
        val batchSize = 100

        results.collect().foreach { m =>
          val id = s"${m.device_name}_${m.w_reserve12}"
          pstmt.setString(1, id)
          pstmt.setString(2, m.device_name)
          pstmt.setInt(3, m.deep_sleep_w)
          pstmt.setInt(4, m.light_sleep_w)
          pstmt.setInt(5, m.sleep_cnt_w)
          pstmt.setInt(6, m.move_cnt_w)
          pstmt.setInt(7, m.offbed6min_cnt_w)
          pstmt.setInt(8, m.resp_abn_cnt_w)
          pstmt.setBigDecimal(9, m.avg_heart_rate_w)
          pstmt.setBigDecimal(10, m.avg_resp_rate_w)
          pstmt.setBigDecimal(11, m.sleep_qual_score_w)
          pstmt.setBigDecimal(12, m.risk_score_w)
          pstmt.setString(13, m.w_reserve1)
          pstmt.setString(14, m.w_reserve2)
          pstmt.setString(15, m.w_reserve3)
          pstmt.setString(16, m.w_reserve4)
          pstmt.setString(17, m.w_reserve5)
          pstmt.setString(18, m.w_reserve6)
          pstmt.setString(19, m.w_reserve7)
          pstmt.setString(20, m.w_reserve8)
          pstmt.setString(21, m.w_reserve9)
          pstmt.setString(22, m.w_reserve10)
          pstmt.setString(23, m.w_reserve11)
          pstmt.setString(24, m.w_reserve12)
          pstmt.setInt(25, m.w_reserve13)
          pstmt.setInt(26, m.w_reserve14)
          pstmt.setInt(27, m.w_reserve15)
          pstmt.setInt(28, m.w_reserve16)
          pstmt.setInt(29, m.w_reserve17)
          pstmt.setBigDecimal(30, m.w_reserve18)
          pstmt.setBigDecimal(31, m.w_reserve19)
          pstmt.setBigDecimal(32, m.w_reserve20)
          pstmt.setBigDecimal(33, m.w_reserve21)
          pstmt.setDate(34, m.w_reserve22)
          pstmt.setDate(35, m.w_reserve23)
          pstmt.setString(36, m.phone)
          pstmt.setString(37, m.dataTime)
          pstmt.addBatch()

          batchCount += 1
          if (batchCount % batchSize == 0) {
            pstmt.executeBatch()
            conn.commit()
            println(s"已批量插入 $batchCount 条记录")
          }
        }

        // 执行剩余的批次
        pstmt.executeBatch()
        conn.commit()
        pstmt.close()
        conn.close()

        println(s"成功保存 $resultCount 条周维度数据到数据库表 $weekTableName (upsert 模式)")
      } catch {
        case e: Exception =>
          println(s"保存数据到数据库失败：${e.getMessage}")
          e.printStackTrace()
      }
    } else {
      println("没有数据需要保存到数据库")
    }
  }
}
