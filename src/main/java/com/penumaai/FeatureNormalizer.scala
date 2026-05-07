package com.penumaai

import scala.io.Source
import scala.util.{Try, Using}
import java.nio.file.{Files, Paths}

/**
 * 特征归一化工具类 - Min-Max 归一化
 *
 * 归一化公式：x_normalized = (x - min) / (max - min)
 *
 * 输出范围：[0, 1]
 * 边界处理：当 max = min 时，归一化为 0
 */
class FeatureNormalizer(val statsMap: Map[String, FeatureNormalizer.FeatureStats]) {

  /**
   * 对单个值进行归一化
   */
  def normalizeValue(feature: String, value: Double): Double = {
    statsMap.get(feature) match {
      case Some(stats) => stats.normalize(value)
      case None => 0.0
    }
  }

  /**
   * 对单个数据行进行归一化
   */
  def normalize(data: Map[String, Any]): Map[String, Any] = {
    val normalizedData = scala.collection.mutable.Map[String, Any]()

    // 复制非特征字段
    data.foreach { case (key, value) =>
      if (!FeatureNormalizer.BASE_FEATURES.contains(key)) {
        normalizedData(key) = value
      }
    }

    // 归一化特征字段
    FeatureNormalizer.BASE_FEATURES.foreach { feature =>
      data.get(feature) match {
        case Some(valueObj) =>
          val value = FeatureNormalizer.parseDouble(valueObj)
          val normalized = if (!value.isNaN) {
            normalizeValue(feature, value)
          } else {
            0.0
          }
          normalizedData(feature) = normalized
        case None =>
          normalizedData(feature) = 0.0
      }
    }

    normalizedData.toMap
  }

  /**
   * 批量归一化数据
   */
  def normalizeAll(dataList: List[Map[String, Any]]): List[Map[String, Any]] = {
    dataList.map(normalize)
  }

  /**
   * 将统计信息序列化为 Map 格式（便于保存）
   *
   * @return {featureName -> (min, max)}
   */
  def serializeStats: Map[String, (Double, Double)] = {
    statsMap.map { case (feature, stats) =>
      feature -> (stats.min, stats.max)
    }
  }

  /**
   * 保存统计信息到 JSON 文件
   */
  def saveStatsToJson(filePath: String): Unit = {
    FeatureNormalizer.saveStatsToJson(filePath, statsMap)
  }
}

object FeatureNormalizer {

  /**
   * 保存统计信息到 JSON 文件（静态方法）
   */
  def saveStatsToJson(filePath: String, statsMap: Map[String, FeatureStats]): Unit = {
    val content = statsMap.map { case (feature, stats) =>
      s"""  "$feature": [${stats.min}, ${stats.max}]"""
    }.mkString("{\n", ",\n", "\n}")

    Files.write(Paths.get(filePath), content.getBytes)
  }

  /**
   * 特征统计信息（最小值、最大值）
   */
  case class FeatureStats(min: Double, max: Double) {
    private val range: Double = max - min

    /**
     * 对单个值进行归一化
     */
    def normalize(value: Double): Double = {
      if (range > 0) {
        (value - min) / range
      } else {
        0.0
      }
    }
  }

  /**
   * 基础特征列表（已去除神奇九转 p5_magic_nine）
   */
  val BASE_FEATURES: Seq[String] = Seq(
    // ========== p5 5 分钟周期 - 核心特征 (36 个) ==========
    // K 线特征
    "p5_open", "p5_close", "p5_high", "p5_low",
    "p5_change_rate", "p5_volume", "p5_volume_ratio",
    "p5_amplitude", "p5_upper_shadow", "p5_lower_shadow", "p5_body",
    // 形态特征
    "p5_consecutive_yang", "p5_consecutive_yin",
    "p5_has_low_point", "p5_has_high_point",
    "p5_limit_up", "p5_limit_down",
    // 均线特征
    "p5_ma5", "p5_ma10", "p5_ma20", "p5_ma30", "p5_ma60", "p5_ma120",
    // 突破信号
    "p5_break5", "p5_break10", "p5_break20", "p5_break30", "p5_break60", "p5_break120",

    // ========== p10 10 分钟周期 - 短期趋势确认 (15 个) ==========
    // 核心 K 线和量价
    "p10_open", "p10_close", "p10_high", "p10_low",
    "p10_change_rate", "p10_volume", "p10_volume_ratio",
    "p10_amplitude", "p10_body",
    // 均线
    "p10_ma5", "p10_ma10", "p10_ma20",
    // 突破信号
    "p10_break5", "p10_break10", "p10_break20",

    // ========== p30 30 分钟周期 - 中期趋势参考 (10 个) ==========
    // 核心 K 线和量价
    "p30_open", "p30_close", "p30_high", "p30_low",
    "p30_change_rate", "p30_volume", "p30_volume_ratio",
    // 均线
    "p30_ma5", "p30_ma10", "p30_ma20",

    // ========== pday 日线 - 大趋势背景 (8 个) ==========
    "pday_open", "pday_close", "pday_high", "pday_low",
    "pday_change_rate", "pday_volume",
    "pday_ma5", "pday_ma20"
  )

  /**
   * 从数据列表计算全局统计信息
   */
  def computeGlobalStats(dataList: List[Map[String, Any]]): Map[String, FeatureStats] = {
    // 初始化 min/max
    var minMap = BASE_FEATURES.map(f => f -> Double.MaxValue).toMap
    var maxMap = BASE_FEATURES.map(f => f -> Double.MinValue).toMap

    // 计算每个特征的最小值和最大值
    dataList.foreach { data =>
      BASE_FEATURES.foreach { feature =>
        data.get(feature).foreach { valueObj =>
          val value = FeatureNormalizer.parseDouble(valueObj)
          if (!value.isNaN) {
            minMap = minMap.updated(feature, math.min(minMap(feature), value))
            maxMap = maxMap.updated(feature, math.max(maxMap(feature), value))
          }
        }
      }
    }

    // 构建统计信息映射表
    BASE_FEATURES.map { feature =>
      val min = if (minMap(feature) == Double.MaxValue) 0.0 else minMap(feature)
      val max = if (maxMap(feature) == Double.MinValue) 1.0 else maxMap(feature)
      feature -> FeatureStats(min, max)
    }.toMap
  }

  /**
   * 从 CSV 文件计算全局统计信息
   * 
   * @param csvPath CSV 文件路径
   * @return 特征统计信息映射表
   */
  def computeGlobalStatsFromCsv(csvPath: String): Map[String, FeatureStats] = {
    val lines = Using(Source.fromFile(csvPath))(_.getLines().toList).get

    if (lines.size < 2) {
      throw new IllegalArgumentException("CSV 数据至少需要包含表头和一行数据")
    }

    // 解析表头
    val headers = lines.head.split(",").map(_.trim.replace("\"", ""))
    val columnIndexMap = headers.zipWithIndex.toMap

    // 初始化 min/max
    var minMap = BASE_FEATURES.map(f => f -> Double.MaxValue).toMap
    var maxMap = BASE_FEATURES.map(f => f -> Double.MinValue).toMap

    // 计算每个特征的最小值和最大值
    lines.tail.foreach { line =>
      val values = line.split(",")
      BASE_FEATURES.foreach { feature =>
        columnIndexMap.get(feature).foreach { colIndex =>
          if (colIndex < values.length) {
            val value = FeatureNormalizer.parseDouble(values(colIndex).trim.replace("\"", ""))
            if (!value.isNaN) {
              minMap = minMap.updated(feature, math.min(minMap(feature), value))
              maxMap = maxMap.updated(feature, math.max(maxMap(feature), value))
            }
          }
        }
      }
    }

    // 构建统计信息映射表
    BASE_FEATURES.map { feature =>
      val min = if (minMap(feature) == Double.MaxValue) 0.0 else minMap(feature)
      val max = if (maxMap(feature) == Double.MinValue) 1.0 else maxMap(feature)
      feature -> FeatureStats(min, max)
    }.toMap
  }

  /**
   * 从序列化的 Map 创建归一化器
   * 
   * @param serializedStats {featureName -> (min, max)}
   * @return FeatureNormalizer 实例
   */
  def fromSerializedStats(serializedStats: Map[String, (Double, Double)]): FeatureNormalizer = {
    val statsMap = serializedStats.map { case (feature, (min, max)) =>
      feature -> FeatureStats(min, max)
    }
    new FeatureNormalizer(statsMap)
  }

  /**
   * 从 JSON 文件加载统计信息
   * 
   * @param filePath 文件路径
   * @return 特征统计信息映射表
   */
  def loadStatsFromJson(filePath: String): Map[String, FeatureStats] = {
    val content = Using(Source.fromFile(filePath))(_.mkString).get

    // 简单的 JSON 解析
    val statsMap = scala.collection.mutable.Map[String, FeatureStats]()
    val lines = content.split("\n")

    lines.foreach { line =>
      val trimmed = line.trim.replace(",", "").replace("}", "").replace("{", "")
      if (trimmed.contains(":")) {
        val parts = trimmed.split(":")
        val feature = parts(0).trim.replace("\"", "")
        val values = parts(1).trim.replace("[", "").replace("]", "")
        val nums = values.split(",")
        val min = nums(0).trim.toDouble
        val max = nums(1).trim.toDouble
        statsMap(feature) = FeatureStats(min, max)
      }
    }

    statsMap.toMap
  }

  /**
   * 从 JSON 文件加载并创建归一化器
   */
  def loadFromJson(filePath: String): FeatureNormalizer = {
    val statsMap = loadStatsFromJson(filePath)
    new FeatureNormalizer(statsMap)
  }

  /**
   * 解析对象为 Double 类型
   */
  private def parseDouble(valueObj: Any): Double = {
    valueObj match {
      case d: Double => d
      case f: Float => f.toDouble
      case i: Int => i.toDouble
      case l: Long => l.toDouble
      case n: Number => n.doubleValue()
      case s: String =>
        Try(s.trim.toDouble).getOrElse(Double.NaN)
      case _ => Double.NaN
    }
  }

  // ==================== 使用示例 ====================
  def main(args: Array[String]): Unit = {
    // 示例 1: 从数据列表计算统计信息并归一化
    val dataList = List(
      Map(
        "stock_code" -> "000001",
        "p5_open" -> 10.5,
        "p5_close" -> 10.8,
        "p5_high" -> 11.0,
        "p5_low" -> 10.3
      ),
      Map(
        "stock_code" -> "000002",
        "p5_open" -> 20.5,
        "p5_close" -> 21.8,
        "p5_high" -> 22.0,
        "p5_low" -> 20.0
      )
    )

    // 计算全局统计信息
    val statsMap = computeGlobalStats(dataList)
    println(s"统计信息：$statsMap")

    // 创建归一化器
    val normalizer = new FeatureNormalizer(statsMap)

    // 归一化数据
    val normalizedData = normalizer.normalize(dataList.head)
    println(s"归一化后的数据：$normalizedData")

    // 保存统计信息
    normalizer.saveStatsToJson("stats.json")
    println("统计信息已保存到 stats.json")

    // 加载统计信息
    val loadedStats = loadStatsFromJson("stats.json")
    val loadedNormalizer = new FeatureNormalizer(loadedStats)

    // 使用加载的归一化器处理新数据
    val newData = Map(
      "p5_open" -> 10.6,
      "p5_close" -> 10.9,
      "p5_high" -> 11.2,
      "p5_low" -> 10.4
    )
    val normalizedNewData = loadedNormalizer.normalize(newData)
    println(s"新数据归一化结果：$normalizedNewData")

    // 示例 2: 直接从 CSV 文件计算统计信息
    // val statsFromCsv = computeGlobalStatsFromCsv("data/stock_analysis_result.csv")
    // val normalizerFromCsv = new FeatureNormalizer(statsFromCsv)
  }
}
