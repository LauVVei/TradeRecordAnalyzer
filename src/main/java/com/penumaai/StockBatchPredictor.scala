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
 * 鹰序大模型 (Falcon TST) 批量预测客户端
 * 遍历目录下所有 CSV 文件，按 gpdm（股票代码）分批处理
 *
 * 模型配置:
 * - 输入维度：从 fields.conf 读取
 * - 序列长度：48 (lookback)
 * - 总输入大小：SEQ_LEN × INPUT_DIM
 *
 * 预测说明:
 * - 模型输出 P(卖出) 概率
 * - P(卖出) > 0.8: 卖出信号 (SELL)
 * - P(卖出) <= 0.8: 不操作 (HOLD)
 * - 卖出成功率 = 预测卖出且实际卖出 / 预测卖出总数 × 100%
 *
 * 使用方式:
 * main(new String[]{})                                    - 使用默认配置
 * main(new String[]{"csv 目录", "10"})                     - 处理指定目录，每批 10 条
 * main(new String[]{"csv 目录", "50", "output.csv"})      - 输出结果到指定文件
 */
object StockBatchPredictor {

  // 从配置文件读取服务地址
  private val SERVICE_URL: String = BatchPredictorConfig.getSellServiceUrl
  private val PROB_THRESHOLD: Double = BatchPredictorConfig.getSellProbThreshold
  private val objectMapper: ObjectMapper = new ObjectMapper()

  // 模型配置
  private val SEQ_LEN: Int = BatchPredictorConfig.getSeqLen

  // 从配置文件读取特征列名
  private val FEATURE_COLUMNS: Array[String] = loadFeatureColumns()
  private val INPUT_DIM: Int = FEATURE_COLUMNS.length
  private val TOTAL_FEATURES: Int = SEQ_LEN * INPUT_DIM

  // 从配置文件读取实际标签列名
  private val LABEL_COLUMN: String = loadLabelColumn()

  /**
   * 从 fields.conf 加载特征列名
   */
  private def loadFeatureColumns(): Array[String] = {
    val configPaths = List("output_fields.conf", "src/main/resources/output_fields.conf")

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
   * 从 fields.conf 加载实际标签列名
   * 配置格式：label_sell_column=buy_target_1
   */
  private def loadLabelColumn(): String = {
    val configPaths = List("fields.conf", "src/main/resources/output_fields.conf")

    for (configPath <- configPaths) {
      try {
        val path = Paths.get(configPath)
        if (Files.exists(path)) {
          val lines = Files.readAllLines(path, StandardCharsets.UTF_8).asScala
          for (line <- lines) {
            val trimmed = line.trim
            if (trimmed.startsWith("label_sell_column=")) {
              val labelCol = trimmed.substring("label_sell_column=".length).trim
              println(s"已加载标签列名：$labelCol from $configPath")
              return labelCol
            }
          }
        }
      } catch {
        case _: Exception => // 继续尝试下一个路径
      }
    }

    // 默认回退值：从 batch_predictor.conf 读取
    val defaultLabel = BatchPredictorConfig.getSellLabelColumn
    println(s"警告：未找到 label_sell_column 配置，使用默认值 $defaultLabel")
    defaultLabel
  }

  // 统计信息
  private var totalFiles: Int = 0
  private var processedFiles: Int = 0
  private var totalStocks: Int = 0
  private var totalPredictions: Int = 0
  private var totalBuySignals: Int = 0

  /**
   * 时间戳信息类
   */
  case class TimestampInfo(
    tradeDate: String,
    tradeTime: String,
    fullTimestamp: String
  )

  /**
   * 主函数
   */
  def main(args: Array[String]): Unit = {
    println("============================================================")
    println("鹰序大模型 (Falcon TST) 批量卖出预测")
    println("============================================================")

    // 解析参数
    val csvDir = if (args.length > 0) args(0) else "."
    val batchSize = if (args.length > 1) args(1).toInt else BatchPredictorConfig.getDefaultBatchSize
    val outputPath = if (args.length > 2) args(2) else BatchPredictorConfig.getSellOutputFile

    println("配置:")
    println(s"  CSV 目录：$csvDir")
    println(s"  每批数量：$batchSize")
    println(s"  输出文件：$outputPath")
    println(s"  服务地址：$SERVICE_URL")
    println(s"  概率阈值：$PROB_THRESHOLD")
    println("============================================================")

    Try {
      // 1. 检查服务状态
      println("\n[步骤 1] 检查服务状态...")
      if (!checkHealth()) {
        println("✗ 服务不可用，请确保 server.py 已启动")
        return
      }
      println("✓ 服务正常")

      // 2. 查找所有 CSV 文件
      println("\n[步骤 2] 查找 CSV 文件...")
      val csvFiles = findCsvFiles(csvDir)
      println(s"找到 ${csvFiles.size} 个 CSV 文件")

      if (csvFiles.isEmpty) {
        println("未找到 CSV 文件，请检查目录路径")
        return
      }

      // 3. 初始化输出文件
      initOutputFile(outputPath)

      // 4. 遍历处理每个文件
      println("\n[步骤 3] 开始批量处理...")
      println("============================================================")

      csvFiles.foreach { csvFile =>
        processFile(csvFile, batchSize, outputPath)
      }

      // 5. 输出汇总统计
      println("\n============================================================")
      println("批量处理完成！")
      println("============================================================")
      println("汇总统计:")
      println(s"  处理文件数：$processedFiles/$totalFiles")
      println(s"  处理股票数：$totalStocks")
      println(s"  总预测次数：$totalPredictions")
      println(s"  触发卖出信号：$totalBuySignals")
      if (totalBuySignals > 0) {
        println(f"  卖出信号占比：${totalBuySignals.toDouble / totalPredictions * 100}%.2f%%")
      }
      println(s"  结果已保存到：$outputPath")
      println("============================================================")

    }.failed.foreach { e =>
      System.err.println(s"错误：${e.getMessage}")
      e.printStackTrace()
    }
  }

  /**
   * 查找目录下所有 CSV 文件
   */
  private def findCsvFiles(dirPath: String): List[java.nio.file.Path] = {
    val dir = Paths.get(dirPath)

    if (!Files.exists(dir)) {
      throw new IOException(s"目录不存在：$dirPath")
    }

    import scala.collection.JavaConverters._
    Files.walk(dir)
      .iterator()
      .asScala
      .filter(Files.isRegularFile(_))
      .filter(p => p.toString.toLowerCase.endsWith(".csv"))
      .filter(p => !p.toString.contains("prediction_result")) // 排除结果文件
      .toList
  }

  /**
   * 检测股票代码列名（支持多种列名）
   */
  private def detectStockCodeColumn(csvData: List[Map[String, Any]]): String = {
    if (csvData.isEmpty) {
      return "gpdm"
    }

    // 可能的股票代码列名
    val possibleColumns = Array(
      "gpdm", "stock_code", "stockCode", "code", "stock_id", "stockId",
      "证券代码", "股票代码", "代码"
    )

    val firstRow = csvData.head
    val columnNames = firstRow.keySet

    // 输出所有列名用于调试
    println(s"  CSV 列名：${columnNames.mkString(", ")}")

    // 精确匹配
    possibleColumns.find(firstRow.contains).foreach { col =>
      println(s"  匹配到列名：$col")
      return col
    }

    // 模糊匹配
    columnNames.find { key =>
      val lowerKey = key.toLowerCase
      lowerKey.contains("stock") || lowerKey.contains("code") || lowerKey.contains("gpdm")
    } match {
      case Some(key) =>
        println(s"  模糊匹配到列名：$key")
        return key
      case None =>
    }

    // 默认返回 gpdm
    println("  警告：未找到股票代码列，使用默认值 gpdm")
    "gpdm"
  }

  /**
   * 检测交易时间列名（支持多种列名）
   */
  private def detectTradeTimeColumn(csvData: List[Map[String, Any]]): String = {
    if (csvData.isEmpty) {
      return "trade_time"
    }

    // 可能的交易时间列名（按优先级排序）
    val possibleColumns = Array(
      "trade_time", "tradeTime", "time", "timestamp", "datetime", "trade_datetime",
      "交易时间", "时间"
    )

    val firstRow = csvData.head
    val columnNames = firstRow.keySet

    // 精确匹配
    possibleColumns.find(firstRow.contains).foreach { col =>
      return col
    }

    // 模糊匹配：优先匹配包含 time 的列
    columnNames.find { key =>
      val lowerKey = key.toLowerCase
      lowerKey.contains("time") || lowerKey.contains("datetime")
    } match {
      case Some(key) => return key
      case None =>
    }

    // 默认返回 trade_time
    println("  警告：未找到交易时间列，使用默认值 trade_time")
    "trade_time"
  }

  /**
   * 获取交易时间值（用于排序）
   */
  private def getTradeTimeValue(row: Map[String, Any], columnName: String): String = {
    row.get(columnName) match {
      case Some(value) if value.toString.nonEmpty => value.toString
      case _ =>
        // 尝试从其他时间列获取
        val fallbackColumns = Array("timestamp", "datetime", "trade_datetime", "trade_date")
        fallbackColumns.foreach { col =>
          row.get(col) match {
            case Some(value) if value.toString.nonEmpty =>
              return value.toString
            case _ =>
          }
        }
        ""
    }
  }

  /**
   * 初始化输出文件
   */
  private def initOutputFile(outputPath: String): Unit = {
    val header = List(
      "file_name",
      "gpdm",
      "trade_date",
      "trade_time",
      "timestamp",
      "prediction",
      "probability",
      "signal",
      "actual",
      "actual_signal",
      "match_result"
    )
    Files.write(Paths.get(outputPath), header.asJava, StandardCharsets.UTF_8)
  }

  /**
   * 处理单个文件
   */
  private def processFile(csvFile: java.nio.file.Path, batchSize: Int, outputPath: String): Unit = {
    totalFiles += 1
    val fileName = csvFile.getFileName.toString
    println(s"\n处理文件 [${processedFiles + 1}/$totalFiles]: $fileName")

    Try {
      // 读取 CSV 数据
      val csvData = readCSV(csvFile.toString)
      if (csvData.isEmpty) {
        println("  跳过：文件为空")
        return
      }

      // 检测股票代码列名（支持多种列名）
      val stockCodeColumn = detectStockCodeColumn(csvData)
      println(s"  检测到股票代码列：$stockCodeColumn")

      // 检测交易时间列名（支持多种列名）
      val tradeTimeColumn = detectTradeTimeColumn(csvData)
      println(s"  检测到交易时间列：$tradeTimeColumn")

      // 先按股票代码分组，再按交易时间排序
      val groupedAndSorted = csvData
        .groupBy { row =>
          Option(row.get(stockCodeColumn)) match {
            case Some(codeObj) => String.valueOf(codeObj)
            case None => "UNKNOWN"
          }
        }
        .map { case (code, rows) =>
          // 每组内按交易时间升序排序
          val sortedRows = rows.sortWith { (a, b) =>
            val aTime = getTradeTimeValue(a, tradeTimeColumn)
            val bTime = getTradeTimeValue(b, tradeTimeColumn)
            aTime.compareTo(bTime) < 0
          }
          (code, sortedRows)
        }

      println(s"  读取到 ${csvData.size} 行数据，共 ${groupedAndSorted.size} 只股票")

      // 处理每只股票
      for ((gpdm, stockData) <- groupedAndSorted) {
        if (gpdm == "UNKNOWN") {
          println(s"  跳过 gpdm=UNKNOWN 的数据 (${stockData.size} 行)")
        } else {
          // stockData 已经按交易时间排序，直接使用
          val sortedStockData = stockData

          // 至少需要 SEQ_LEN (48) 条数据才能构建一个样本
          if (sortedStockData.size < SEQ_LEN) {
            println(s"  跳过 $gpdm: 数据不足 $SEQ_LEN 条 (实际：${sortedStockData.size})")
          } else {
            // 计算实际可预测的样本数
            val actualSamples = sortedStockData.size - SEQ_LEN + 1

            // 如果 batchSize <= 0，预测所有可能的样本；否则取较小值
            val samplesToPredict = if (batchSize <= 0) actualSamples else Math.min(batchSize, actualSamples)

            println(s"  处理 $gpdm: 数据 ${sortedStockData.size} 条，可预测 $samplesToPredict 条")

            // 构建样本
            val samples = buildSamples(sortedStockData, samplesToPredict)
            if (samples.isEmpty) {
              println(s"  跳过 $gpdm: 无法构建样本")
            } else {
              // 逐条发送预测请求
              var sellPredictCount = 0     // 预测卖出的数量（概率>阈值）
              var sellCorrectCount = 0     // 预测卖出且实际卖出的数量
              var successCount = 0         // 成功预测的数量
              var totalCompare = 0         // 总预测数

              for ((sample, i) <- samples.zipWithIndex) {
                // 获取样本对应的时间戳和实际值
                // samples(0) 是最旧样本，窗口结束于索引 SEQ_LEN-1
                // samples(i) 窗口结束于索引 SEQ_LEN-1+i
                val sampleEndIndex = SEQ_LEN - 1 + i
                val row = sortedStockData(sampleEndIndex)
                val tsInfo = if (sampleEndIndex >= 0 && sampleEndIndex < sortedStockData.size) {
                  extractTimestampInfo(row)
                } else {
                  TimestampInfo("", "", "")
                }

                println(s"MODEL_INPUT_SELL gpdm=$gpdm time=${tsInfo.fullTimestamp} featureCount=${sample.length} sample=${sample.mkString("[", ",", "]")}")
                val result = predictSingle(sample)

                if (result.success) {
                  successCount += 1
                  totalCompare += 1

                  // 获取实际标签 (label_column: 1=卖出，0=买入/持有)
                  val actualLabel = getActualLabel(row)

                  val prediction = result.predictions.head

                  // 获取 P(类别 1) 概率
                  // 模型返回格式可能是：
                  // 1. 二维数组 [[0.2, 0.8]] - [P(类别 0), P(类别 1)]
                  // 2. 一维数组 [0.8] - 只返回 P(类别 1)
                  val probArray = result.probabilities match {
                    case Some(probs) if probs.nonEmpty => probs.head
                    case _ => Array.empty[Double]
                  }
                  val prob0 = if (probArray.length > 0) probArray(0) else 0.0
                  val prob1 = if (probArray.length > 1) probArray(1) else if (probArray.length == 1) probArray(0) else 0.0

                  // 根据概率判断是否卖出：P(卖出)>阈值 则卖出，否则不操作
                  val shouldSell = prob1 > PROB_THRESHOLD
                  val signal = if (shouldSell) "SELL" else "HOLD"
                  val signalIcon = if (shouldSell) "✗" else "-"

                  // 只统计预测卖出的情况
                  if (shouldSell) {
                    sellPredictCount += 1

                    // 实际也是卖出，则统计为正确
                    if (actualLabel == 1) {
                      sellCorrectCount += 1
                    }

                    val actualSignal = if (actualLabel == 1) "SELL" else "HOLD"
                    val actualIcon = if (actualLabel == 1) "✗" else "-"
                    val matchIcon = if (actualLabel == 1) "✓" else "✗"

                    // 打印卖出预测的详细结果
                    println(f"    [${i + 1}%03d] $gpdm | 预测：$signalIcon $signal (P=${prob1}%.4f) | 实际：$actualIcon $actualSignal | 匹配：$matchIcon | 日期：${tsInfo.tradeDate} ${tsInfo.tradeTime}")

                    // 保存单条结果（带实际值）
                    saveSingleResultWithActual(fileName, gpdm, tsInfo, if (shouldSell) 1 else 0, actualLabel, prob1, signal, outputPath)

                    totalBuySignals += 1  // 复用 totalBuySignals 统计卖出信号总数
                    totalPredictions += 1
                  }
                } else {
                  println(f"    [${i + 1}%03d] $gpdm | ✗ 预测失败：${result.message}")
                }
              }

              // 更新统计
              totalStocks += 1

              // 输出简要汇总（按股票维度统计卖出成功率）
              if (successCount > 0) {
                // 卖出成功率 = 预测卖出且实际卖出 / 预测卖出总数 × 100%
                val sellAccuracy = if (sellPredictCount > 0) sellCorrectCount.toDouble / sellPredictCount * 100 else 0.0
                val actualSellCount = sortedStockData.count(row => getActualLabel(row) == 1)
                println(f"  ✓ $gpdm: 总预测 $successCount 条，触发卖出 $sellPredictCount 条，卖出成功率：$sellAccuracy%.2f%% ($sellCorrectCount/$sellPredictCount), 实际卖出 $actualSellCount 条")
              }
            }
          }
        }
      }

      processedFiles += 1

    }.failed.foreach { e =>
      System.err.println(s"  处理文件失败：${e.getMessage}")
      e.printStackTrace()
    }
  }

  /**
   * 保存结果到文件
   */
  private def saveResults(
    fileName: String,
    gpdm: String,
    stockData: List[Map[String, Any]],
    result: StockModelPredictor.PredictionResult,
    outputPath: String
  ): Int = {
    var buyCount = 0

    // 按时间排序股票数据
    val sortedData = stockData.sortWith { (a, b) =>
      val aTs = getSortTimestamp(a)
      val bTs = getSortTimestamp(b)
      Option(aTs).getOrElse("").compareTo(Option(bTs).getOrElse("")) < 0
    }

    println("    详细预测结果:")

    val lines = for {
      (prediction, i) <- result.predictions.zipWithIndex
    } yield {
      val probability: Double = result.probabilities match {
        case Some(probsList) if i < probsList.size =>
          val probs = probsList(i)
          val prob0 = if (probs.length > 0) probs(0) else 0.0
          val prob1 = if (probs.length > 1) probs(1) else 0.0
          // prediction 是模型预测的类别 (0 或 1)
          // 取预测类别对应的概率
          if (prediction == 0) prob0 else prob1
        case _ => 0.0
      }

      // 根据样本索引获取对应的时间戳
      // 样本 i 对应的是从位置 (sortedData.size - 1 - i - SEQ_LEN + 1) 到 (sortedData.size - 1 - i) 的窗口
      // 我们取窗口结束位置的时间戳
      val sampleEndIndex = sortedData.size - 1 - i
      val tsInfo = if (sampleEndIndex >= 0 && sampleEndIndex < sortedData.size) {
        extractTimestampInfo(sortedData(sampleEndIndex))
      } else {
        TimestampInfo("", "", "")
      }

      // prediction: 0=买入 (BUY), 1=卖出 (SELL)
      val signal = if (prediction == 0) "BUY" else "SELL"

      // 输出详细结果到控制台
      val signalIcon = if (prediction == 0) "✓" else "✗"
      val probsPair: (Double, Double) = result.probabilities match {
        case Some(probsList) if i < probsList.size =>
          val probs = probsList(i)
          (if (probs.length > 0) probs(0) else 0.0, if (probs.length > 1) probs(1) else 0.0)
        case _ => (0.0, 0.0)
      }
      val prob0 = probsPair._1
      val prob1 = probsPair._2
      println(f"      [${i + 1}%02d] $signalIcon $signal | 日期：${tsInfo.tradeDate} ${tsInfo.tradeTime} | P(0)=$prob0%.4f P(1)=$prob1%.4f")

      if (prediction == 0) buyCount += 1

      f"$fileName,$gpdm,${tsInfo.tradeDate},${tsInfo.tradeTime},${tsInfo.fullTimestamp},$prediction,$probability%.4f,$signal"
    }

    // 追加写入文件
    Files.write(Paths.get(outputPath), lines.asJava, StandardCharsets.UTF_8, java.nio.file.StandardOpenOption.APPEND)

    buyCount
  }

  /**
   * 从单行数据中提取时间戳信息
   */
  private def extractTimestampInfo(row: Map[String, Any]): TimestampInfo = {
    // 尝试多种列名获取 trade_date
    val tradeDate = getStringValue(row, "trade_date")
      .orElse(getStringValue(row, "tradeDate"))
      .orElse(getStringValue(row, "date"))
      .orElse(getStringValue(row, "trade_datetime"))
      .orElse(getStringValue(row, "datetime"))
      .orElse(getStringValue(row, "timestamp"))
      .getOrElse("")

    // 尝试多种列名获取 trade_time
    var tradeTimeVal = getStringValue(row, "trade_time")
      .orElse(getStringValue(row, "tradeTime"))
      .orElse(getStringValue(row, "time"))
      .getOrElse("")

    // 如果 tradeTimeVal 包含空格，说明是完整日期时间，需要拆分
    var tradeDateFinal = tradeDate
    var tradeTime = tradeTimeVal

    // 如果 tradeDate 为空但 tradeTimeVal 包含空格（完整日期时间）
    if (tradeTimeVal.contains(" ") && tradeDateFinal.isEmpty) {
      val parts = tradeTimeVal.split(" ")
      tradeDateFinal = parts(0)
      tradeTime = if (parts.length > 1) parts(1) else ""
    }

    // 如果还是空的，尝试从 timestamp 或 datetime 提取
    if (tradeDateFinal.isEmpty && tradeTime.isEmpty) {
      val fullTs = getStringValue(row, "timestamp")
        .orElse(getStringValue(row, "datetime"))
        .getOrElse("")
      if (fullTs.contains(" ")) {
        val parts = fullTs.split(" ")
        tradeDateFinal = parts(0)
        tradeTime = if (parts.length > 1) parts(1) else ""
      } else if (fullTs.nonEmpty) {
        tradeDateFinal = fullTs
      }
    }

    val fullTimestamp = getTimestampValue(row)
    TimestampInfo(tradeDateFinal, tradeTime, fullTimestamp)
  }

  /**
   * 获取字符串值
   */
  private def getStringValue(row: Map[String, Any], column: String): Option[String] = {
    row.get(column) match {
      case Some(null) => None
      case Some(value) =>
        val str = value.toString
        // 过滤掉"None"字符串
        if (str == "None" || str.trim.isEmpty) None else Some(str)
      case None => None
    }
  }

  /**
   * 获取用于排序的时间戳值（支持多种列名）
   */
  private def getSortTimestamp(row: Map[String, Any]): String = {
    // 尝试完整时间戳列名
    val timestampColumns = Array("timestamp", "datetime", "trade_datetime")
    timestampColumns.foreach { col =>
      row.get(col) match {
        case Some(value) if value.toString.nonEmpty =>
          return value.toString
        case _ =>
      }
    }

    // 尝试组合 trade_date 和 trade_time
    val tradeDate = getStringValue(row, "trade_date")
      .orElse(getStringValue(row, "tradeDate"))
      .orElse(getStringValue(row, "date"))
      .getOrElse("")

    val tradeTime = getStringValue(row, "trade_time")
      .orElse(getStringValue(row, "tradeTime"))
      .orElse(getStringValue(row, "time"))
      .getOrElse("")

    // 如果 tradeTime 包含日期（有空格），直接返回
    if (tradeTime.contains(" ")) {
      return tradeTime
    }

    // 组合日期和时间
    if (tradeDate.nonEmpty && tradeTime.nonEmpty) {
      return s"$tradeDate $tradeTime"
    }
    if (tradeDate.nonEmpty) {
      return tradeDate
    }
    if (tradeTime.nonEmpty) {
      return tradeTime
    }

    ""
  }

  /**
   * 获取行中的时间戳值（支持多种列名）
   */
  private def getTimestampValue(row: Map[String, Any]): String = {
    // 可能的时间戳列名
    val possibleColumns = Array(
      "timestamp", "trade_date", "trade_time", "datetime", "date", "time",
      "交易日期", "交易时间", "时间"
    )

    // 先尝试精确匹配
    possibleColumns.foreach { col =>
      row.get(col) match {
        case Some(value) if value.toString.nonEmpty =>
          return value.toString
        case _ =>
      }
    }

    // 尝试组合 trade_date 和 trade_time
    (row.get("trade_date"), row.get("trade_time")) match {
      case (Some(tradeDate), Some(tradeTime)) =>
        return s"$tradeDate $tradeTime"
      case (Some(tradeDate), None) =>
        return tradeDate.toString
      case (None, Some(tradeTime)) =>
        return tradeTime.toString
      case _ =>
    }

    // 尝试模糊匹配
    row.keySet.find { key =>
      val lowerKey = key.toLowerCase
      lowerKey.contains("time") || lowerKey.contains("date") || lowerKey.contains("datetime")
    } match {
      case Some(key) =>
        row.get(key) match {
          case Some(value) if value.toString.nonEmpty =>
            return value.toString
          case _ =>
        }
      case None =>
    }

    ""
  }

  /**
   * 检查服务健康状态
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
    val lines = Files.readAllLines(Paths.get(csvPath), StandardCharsets.UTF_8).asScala

    if (lines.isEmpty) {
      return List.empty
    }

    val headers = lines.head.split(",").map(_.trim)

    // 识别需要保持为字符串的列（股票代码、时间戳等）
    val stringColumns = Set(
      "gpdm", "stock_code", "stockCode", "code", "stock_id", "stockId",
      "证券代码", "股票代码", "stock_name", "stockName",
      "证券名称", "股票名称",
      "trade_date", "trade_time", "tradeDate", "tradeTime", "trading_date", "trading_time",
      "timestamp", "datetime", "date", "time",
      "created_at", "updated_at", "update_time", "create_time"
    )

    val result = new ListBuffer[Map[String, Any]]()

    for (i <- 1 until lines.size) {
      val line = lines(i)
      if (line.trim.nonEmpty) {
        val values = line.split(",", -1)
        val row = Map.newBuilder[String, Any]

        for (j <- headers.indices) {
          val header = headers(j).trim
          val value = if (j < values.length) values(j).trim else ""

          val parsedValue = if (value.isEmpty) {
            ""
          } else if (stringColumns.contains(header)) {
            value
          } else {
            // 其他列尝试转换为数字
            Try(value.toDouble).getOrElse(value: Any)
          }
          row += ((header, parsedValue))
        }

        result += row.result()
      }
    }

    result.toList
  }

  /**
   * 构建样本数据
   * 返回的样本顺序：samples(0) 是最新的样本（窗口结束于最后一条数据）
   * 样本内部结构：[t0 的所有特征，t1 的所有特征，..., t47 的所有特征]
   *               其中 t0 是最早时刻，t47 是最新时刻
   */
  def buildSamples(csvData: List[Map[String, Any]], sampleCount: Int): List[Array[Double]] = {
    // 按时间戳排序（支持多种列名）- 从小到大（旧到新）
    val sortedData = csvData.sortWith { (a, b) =>
      val aTs = getSortTimestamp(a)
      val bTs = getSortTimestamp(b)
      Option(aTs).getOrElse("").compareTo(Option(bTs).getOrElse("")) < 0
    }

    // 转换为 Array 以支持高效的随机访问
    val dataArray = sortedData.toArray
    val dataSize = dataArray.length

    val maxSamples = dataSize - SEQ_LEN + 1
    val actualCount = Math.min(sampleCount, maxSamples)

    val samples = new mutable.ListBuffer[Array[Double]]()

    // s=0 时取最新的样本（窗口结束于最后一条数据）
    for (s <- 0 until actualCount) {
      val endIndex = dataSize - 1 - s
      val startIndex = endIndex - SEQ_LEN + 1

      if (startIndex >= 0) {
        val sampleArray = new Array[Double](TOTAL_FEATURES)

        // t=0 对应最早时刻 (startIndex), t=47 对应最新时刻 (endIndex)
        for {
          t <- 0 until SEQ_LEN
          row = dataArray(startIndex + t)
          f <- 0 until INPUT_DIM
        } {
          val col = FEATURE_COLUMNS(f)
          val doubleValue = row.get(col) match {
            case None => 0.0  // key 不存在
            case Some(null) => 0.0  // 值为 null
            case Some(num: Number) =>
              val dv = num.doubleValue()
              if (java.lang.Double.isNaN(dv) || java.lang.Double.isInfinite(dv)) 0.0 else dv
            case Some(value) =>
              Try(value.toString.toDouble).getOrElse(0.0)
          }
          sampleArray(t * INPUT_DIM + f) = doubleValue
        }

        samples += sampleArray
      }
    }

    // 反转顺序：samples(0) 是最旧的样本（与 StockModelPredictor 保持一致）
    samples.reverse.toList
  }

  /**
   * 单条数据预测
   */
  def predictSingle(sample: Array[Double]): StockModelPredictor.PredictionResult = {
    // 构建请求 JSON
    val dataArray: ArrayNode = objectMapper.createArrayNode()
    val sampleArray: ArrayNode = objectMapper.createArrayNode()
    sample.foreach(value => sampleArray.add(value))
    dataArray.add(sampleArray)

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
      StockModelPredictor.parsePredictionResponse(responseBody)

    } finally {
      if (conn != null) {
        conn.disconnect()
      }
    }
  }

  /**
   * 批量预测
   */
  def predict(samples: List[Array[Double]]): StockModelPredictor.PredictionResult = {
    // 构建请求 JSON
    val dataArray: ArrayNode = objectMapper.createArrayNode()

    samples.foreach { sample =>
      val sampleArray: ArrayNode = objectMapper.createArrayNode()
      sample.foreach(value => sampleArray.add(value))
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
      StockModelPredictor.parsePredictionResponse(responseBody)

    } finally {
      if (conn != null) {
        conn.disconnect()
      }
    }
  }

  /**
   * 保存单条结果到文件
   */
  private def saveSingleResult(
    fileName: String,
    gpdm: String,
    tsInfo: TimestampInfo,
    prediction: Int,
    probability: Double,
    signal: String,
    outputPath: String
  ): Unit = {
    val line = f"$fileName,$gpdm,${tsInfo.tradeDate},${tsInfo.tradeTime},${tsInfo.fullTimestamp},$prediction,$probability%.4f,$signal"
    val lines = new java.util.ArrayList[String]()
    lines.add(line)
    Files.write(Paths.get(outputPath), lines, StandardCharsets.UTF_8, java.nio.file.StandardOpenOption.APPEND)
  }

  /**
   * 获取实际标签 (从 CSV 数据中读取)
   * 标签列名从配置文件的 label_column 配置项读取
   * 返回：1=卖出，0=买入/持有，-1=未找到标签
   */
  private def getActualLabel(row: Map[String, Any]): Int = {
    row.get(LABEL_COLUMN) match {
      case Some(value) =>
        val strVal = value.toString.trim
        // 处理数字和字符串
        if (strVal == "1" || strVal == "1.0" || strVal == "SELL") {
          return 1  // 卖出
        } else if (strVal == "0" || strVal == "0.0" || strVal == "BUY") {
          return 0  // 买入/持有
        } else {
          // 尝试转换为数字
          try {
            val numVal = strVal.toDouble
            if (numVal >= 0.5) return 1 else return 0
          } catch {
            case _: Exception => // 返回 -1 表示无法解析
          }
        }
      case None =>
    }

    // 默认返回 -1 表示没有找到标签
    -1
  }

  /**
   * 保存单条结果到文件（带实际值）
   */
  private def saveSingleResultWithActual(
    fileName: String,
    gpdm: String,
    tsInfo: TimestampInfo,
    prediction: Int,
    actual: Int,
    probability: Double,
    signal: String,
    outputPath: String
  ): Unit = {
    val actualSignal = if (actual == 0) "BUY" else if (actual == 1) "SELL" else "N/A"
    val matchResult = if (prediction == actual) "CORRECT" else "WRONG"
    val line = f"$fileName,$gpdm,${tsInfo.tradeDate},${tsInfo.tradeTime},${tsInfo.fullTimestamp},$prediction,$probability%.4f,$signal,$actual,$actualSignal,$matchResult"
    val lines = new java.util.ArrayList[String]()
    lines.add(line)
    Files.write(Paths.get(outputPath), lines, StandardCharsets.UTF_8, java.nio.file.StandardOpenOption.APPEND)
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
}
