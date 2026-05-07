package com.penumaai

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}

import java.io.{BufferedReader, InputStreamReader, OutputStream, IOException}
import java.net.{HttpURLConnection, URL}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.{List => JList, Map => JMap}
import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.util.{Try, Using}
import scala.collection.JavaConverters._

/**
 * 鹰序大模型 (Falcon TST) 预测客户端
 * 使用 Java 原生 HttpURLConnection 实现 HTTP 请求
 *
 * 模型配置:
 * - 输入维度：从 fields.conf 读取
 * - 序列长度：48 (lookback)
 * - 总输入大小：SEQ_LEN × INPUT_DIM
 *
 * 使用方式:
 * main(new String[]{})                              - 预测 1 条
 * main(new String[]{"csv 路径", null, "10"})         - 预测 10 条
 * main(new String[]{"csv 路径", "300251", "50"})    - 预测指定股票 50 条
 */
object StockModelPredictor {

  private val SERVICE_URL: String = "http://211.154.161.188:8000"
  private val objectMapper: ObjectMapper = new ObjectMapper()

  // 模型配置
  private val SEQ_LEN: Int = 48

  // 从配置文件读取特征列名
  private val FEATURE_COLUMNS: Array[String] = loadFeatureColumns()
  private val INPUT_DIM: Int = FEATURE_COLUMNS.length
  private val TOTAL_FEATURES: Int = SEQ_LEN * INPUT_DIM

  /**
   * 从 fields.conf 加载特征列名
   */
  private def loadFeatureColumns(): Array[String] = {
    val configPaths = List("output_fields.conf", "fields.conf", "src/main/resources/output_fields.conf")

    for (configPath <- configPaths) {
      try {
        val path = Paths.get(configPath)
        if (Files.exists(path)) {
          val lines = Files.readAllLines(path, StandardCharsets.UTF_8).asScala
          val columns = lines
            .map(_.trim)
            .filter(line => line.nonEmpty && !line.startsWith("#"))
            .toArray

          if (columns.nonEmpty) {
            println(s"已加载 ${columns.length} 个特征列名 from $configPath")
            return columns
          }
        }
      } catch {
        case _: Exception => // 继续尝试下一个路径
      }
    }

    // 默认回退值
    println("警告：未找到配置文件，使用默认特征列名")
    Array("p5_open", "p5_close", "p5_high", "p5_low", "p5_change_rate")
  }

  /**
   * 预测结果类
   */
  case class PredictionResult(
    var success: Boolean = false,
    var predictions: ListBuffer[Int] = ListBuffer[Int](),
    var probabilities: Option[List[Array[Double]]] = None,
    var message: String = ""
  )

  /**
   * 主函数
   */
  def main(args: Array[String]): Unit = {
    println("============================================================")
    println("鹰序大模型 (Falcon TST) 预测")
    println("============================================================")

    // 解析参数
    val csvPath = if (args.length > 0) args(0) else "stock_analysis_result.csv"
    val stockCode = if (args.length > 1 && args(1) != null) Some(args(1)) else None
    val sampleCount = if (args.length > 2) args(2).toInt else 120

    println("配置:")
    println(s"  CSV 文件：$csvPath")
    println(s"  股票代码：${stockCode.getOrElse("全部")}")
    println(s"  预测样本数：$sampleCount")
    println("============================================================")

    try {
      // 1. 检查服务状态
      println("\n[步骤 1] 检查服务状态...")
      if (!checkHealth()) {
        println("✗ 服务不可用，请确保 server.py 已启动")
        return
      }
      println("✓ 服务正常")

      // 2. 读取 CSV 数据
      println(s"\n[步骤 2] 读取 CSV 文件：$csvPath")
      var csvData = readCSV(csvPath)
      println(s"读取到 ${csvData.size} 行数据")

      // 3. 筛选股票数据
      if (stockCode.isDefined) {
        val code = stockCode.get
        csvData = csvData.filter { row =>
          Option(row.get("stock_code")) match {
            case Some(num: Number) => code == String.valueOf(num.longValue())
            case Some(value) => code == String.valueOf(value)
            case _ => false
          }
        }
        println(s"筛选后 ($code): ${csvData.size} 行")
      }

      if (csvData.size < SEQ_LEN) {
        println(s"✗ 数据不足，需要至少 $SEQ_LEN 条历史记录")
        return
      }

      // 4. 构建样本
      println(s"\n[步骤 3] 构建样本数据 (lookback=$SEQ_LEN)...")
      val samples = buildSamples(csvData, sampleCount)
      println(s"✓ 样本构建完成：${samples.size} 条")

      // 5. 发送预测
      println("\n[步骤 4] 发送预测请求...")
      val result = predict(samples)

      // 6. 输出结果
      println("\n[步骤 5] 预测结果:")
      println("============================================================")

      if (result.success) {
        var buyCount = 0
        val predictions = result.predictions.toList
        val probabilities = result.probabilities

        for ((prediction, i) <- predictions.zipWithIndex) {
          if (prediction == 1) buyCount += 1

          // 只显示前 5 个、后 5 个或总共不超过 10 个
          val shouldShow = i < 5 || i >= predictions.size - 5 || predictions.size <= 10
          if (shouldShow) {
            val signal = if (prediction == 1) "✓ 买入" else "✗ 无"
            print(f"  样本 $i%2d: $signal")

            if (probabilities.isDefined && i < probabilities.get.size) {
              val prob = probabilities.get(i)(1)
              printf(f" (概率：$prob%.4f)")
            }
            println()
          } else if (i == 5 && predictions.size > 10) {
            println(s"  ... 共 ${predictions.size - 10} 条 ...")
          }
        }

        println("------------------------------------------------------------")
        val buyPercent = buyCount.toDouble / predictions.size * 100
        println(f"  汇总：买入 $buyCount%d/${predictions.size} ($buyPercent%.2f%%)")
        println(f"  买入比例：$buyPercent%.2f%%")

        if (probabilities.isDefined && probabilities.get.nonEmpty) {
          val avgProb = probabilities.get.map(_ (1)).sum / probabilities.get.size
          println(f"  平均买入概率：$avgProb%.4f")
        }
      } else {
        println(s"  预测失败：${result.message}")
      }

      println("============================================================")

    } catch {
      case e: Exception =>
        System.err.println(s"错误：${e.getMessage}")
        e.printStackTrace()
    }
  }

  /**
   * 检查服务健康状态 (使用 HttpURLConnection)
   */
  def checkHealth(): Boolean = {
    var conn: HttpURLConnection = null
    try {
      val url = new URL(SERVICE_URL + "/health")
      conn = url.openConnection().asInstanceOf[HttpURLConnection]
      conn.setRequestMethod("GET")
      conn.setConnectTimeout(5000)
      conn.setReadTimeout(5000)

      val status = conn.getResponseCode
      if (status != 200) {
        return false
      }

      val response = readResponse(conn.getInputStream)
      val node = objectMapper.readTree(response)
      node.path("model_loaded").asBoolean(false)

    } finally {
      if (conn != null) {
        conn.disconnect()
      }
    }
  }

  /**
   * 读取 CSV 文件
   */
  def readCSV(csvPath: String): List[Map[String, Any]] = {
    val lines = Files.readAllLines(Paths.get(csvPath), StandardCharsets.UTF_8).asScala.toList

    if (lines.isEmpty) {
      return List.empty
    }

    val headers = lines.head.split(",").map(_.trim)

    (for {
      i <- 1 until lines.size
      line = lines(i)
      if line.trim.nonEmpty
      values = line.split(",", -1)
    } yield {
      (headers.zipWithIndex.map { case (header, j) =>
        val value = if (j < values.length) values(j).trim else ""
        val parsedValue = if (value.isEmpty) {
          Double.NaN: Any
        } else {
          Try(value.toDouble).getOrElse(value: Any)
        }
        header -> parsedValue
      }).toMap
    }).toList
  }

  /**
   * 构建样本数据
   */
  def buildSamples(csvData: List[Map[String, Any]], sampleCount: Int): List[Array[Double]] = {
    // 按时间戳排序
    val sortedData = csvData.sortWith { (a, b) =>
      val aTs = Option(a.get("timestamp")).map(_.toString).getOrElse("")
      val bTs = Option(b.get("timestamp")).map(_.toString).getOrElse("")
      aTs.compareTo(bTs) < 0
    }

    val maxSamples = sortedData.size - SEQ_LEN + 1
    val actualCount = Math.min(sampleCount, maxSamples)

    val samples = new mutable.ListBuffer[Array[Double]]()

    for (s <- 0 until actualCount) {
      val endIndex = sortedData.size - 1 - s
      val startIndex = endIndex - SEQ_LEN + 1

      if (startIndex >= 0) {
        val sampleArray = new Array[Double](TOTAL_FEATURES)

        for {
          t <- 0 until SEQ_LEN
          row = sortedData(startIndex + t)
          f <- 0 until INPUT_DIM
        } {
          val col = FEATURE_COLUMNS(f)
          val value = Option(row.get(col))
          val doubleValue = value match {
            case Some(null) => 0.0
            case Some(num: Number) =>
              val dv = num.doubleValue()
              if (java.lang.Double.isNaN(dv) || java.lang.Double.isInfinite(dv)) 0.0 else dv
            case Some(value) =>
              Try(value.toString.toDouble).getOrElse(0.0)
            case None => 0.0
          }
          sampleArray(t * INPUT_DIM + f) = doubleValue
        }

        samples += sampleArray
      }
    }

    samples.reverse.toList
  }

  /**
   * 批量预测 (使用 HttpURLConnection)
   */
  def predict(samples: List[Array[Double]]): PredictionResult = {
    // 构建请求 JSON
    val dataArray: ArrayNode = objectMapper.createArrayNode()

    for (sample <- samples) {
      val sampleArray: ArrayNode = objectMapper.createArrayNode()
      for (value <- sample) {
        sampleArray.add(value)
      }
      dataArray.add(sampleArray)
    }

    val requestBody: ObjectNode = objectMapper.createObjectNode()
    requestBody.set("data", dataArray)
    requestBody.put("return_probs", true)

    val jsonBody = objectMapper.writeValueAsString(requestBody)

    // 发送 POST 请求
    var conn: HttpURLConnection = null
    try {
      val url = new URL(SERVICE_URL + "/predict")
      conn = url.openConnection().asInstanceOf[HttpURLConnection]
      conn.setRequestMethod("POST")
      conn.setDoOutput(true)
      conn.setConnectTimeout(10000)
      conn.setReadTimeout(60000)
      conn.setRequestProperty("Content-Type", "application/json; charset=utf-8")
      conn.setRequestProperty("Accept", "application/json")

      // 发送请求体
      Using(conn.getOutputStream) { os =>
        val input = jsonBody.getBytes(StandardCharsets.UTF_8)
        os.write(input, 0, input.length)
      }.get

      val status = conn.getResponseCode
      if (status != 200) {
        val errorResponse = readResponse(conn.getErrorStream)
        throw new IOException(s"预测请求失败：$status - $errorResponse")
      }

      val responseBody = readResponse(conn.getInputStream)
      parsePredictionResponse(responseBody)

    } finally {
      if (conn != null) {
        conn.disconnect()
      }
    }
  }

  /**
   * 读取输入流响应
   */
  private def readResponse(inputStream: java.io.InputStream): String = {
    if (inputStream == null) {
      return ""
    }
    Using(new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8))) { reader =>
      val response = new StringBuilder
      var line: String = null
      while ({ line = reader.readLine(); line != null }) {
        response.append(line)
      }
      response.toString
    }.get
  }

  /**
   * 解析预测响应
   */
  def parsePredictionResponse(json: String): PredictionResult = {
    val node = objectMapper.readTree(json)

    val result = PredictionResult(
      success = node.path("success").asBoolean(false),
      message = node.path("message").asText("")
    )

    val predictionsNode = node.path("predictions")
    if (predictionsNode.isArray) {
      predictionsNode.forEach { predNode =>
        result.predictions += predNode.asInt()
      }
    }

    val probsNode = node.path("probabilities")
    if (probsNode != null && probsNode.isArray) {
      val probabilities = ListBuffer[Array[Double]]()
      probsNode.forEach { probArray =>
        if (probArray != null && probArray.isArray) {
          val probs = new Array[Double](probArray.size())
          for (i <- 0 until probArray.size()) {
            probs(i) = probArray.get(i).asDouble()
          }
          probabilities += probs
        }
      }
      result.probabilities = Some(probabilities.toList)
    }

    result
  }
}
