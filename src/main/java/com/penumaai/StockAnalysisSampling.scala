package com.penumaai

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import scala.io.Source
import scala.util.{Try, Using}

/**
 * 股票分析数据采样工具
 *
 * 从 CSV 文件或目录读取数据，根据 output_fields.conf 配置选择指定字段输出到新文件
 * 支持读取单个 CSV 文件或包含多个 CSV 文件的目录
 */
object StockAnalysisSampling {

  /**
   * 解析日期范围参数
   * 格式：startDate~endDate 或 singleDate
   * 日期格式支持：YYYY-MM-DD
   *
   * @param dateRange 日期范围字符串
   * @return (startDate, endDate) 或 (singleDate, singleDate)
   */
  def parseDateRange(dateRange: String): Option[(String, String)] = {
    if (dateRange == null || dateRange.trim.isEmpty) {
      return None
    }

    val trimmed = dateRange.trim

    // 尝试分割日期范围
    val parts = trimmed.split("~")
    if (parts.length == 2) {
      val startDate = normalizeDate(parts(0).trim)
      val endDate = normalizeDate(parts(1).trim)
      if (startDate.nonEmpty && endDate.nonEmpty) {
        return Some((startDate, endDate))
      }
    }

    // 单个日期
    val normalized = normalizeDate(trimmed)
    if (normalized.nonEmpty) {
      Some((normalized, normalized))
    } else {
      None
    }
  }

  /**
   * 标准化日期格式为 DD/MM/YYYY（CSV 中的格式）
   * 输入支持：YYYY-MM-DD, YYYY/MM/DD, DD/MM/YYYY
   *
   * @param dateStr 日期字符串
   * @return 标准化后的日期字符串（DD/MM/YYYY 格式）
   */
  def normalizeDate(dateStr: String): String = {
    val date = dateStr.trim

    // YYYY-MM-DD 格式 -> DD/MM/YYYY
    if (date.matches("\\d{4}-\\d{2}-\\d{2}")) {
      val parts = date.split("-")
      return s"${parts(2)}/${parts(1)}/${parts(0)}"
    }

    // YYYY/MM/DD 格式 -> DD/MM/YYYY
    if (date.matches("\\d{4}/\\d{2}/\\d{2}")) {
      val parts = date.split("/")
      return s"${parts(2)}/${parts(1)}/${parts(0)}"
    }

    // 已经是 DD/MM/YYYY 格式
    if (date.matches("\\d{2}/\\d{2}/\\d{4}")) {
      return date
    }

    // 无法识别的格式，返回空字符串
    ""
  }

  /**
   * 检查是否为有效的日期范围参数
   * 日期范围应该是 YYYY-MM-DD~YYYY-MM-DD 或 YYYY-MM-DD 格式
   *
   * @param param 参数值
   * @return 是否为有效的日期范围
   */
  def isValidDateRange(param: String): Boolean = {
    if (param == null || param.trim.isEmpty) return false

    val trimmed = param.trim

    // 检查是否包含路径分隔符，如果是路径则不是日期范围
    if (trimmed.contains("/") && !trimmed.matches("\\d{4}/\\d{2}/\\d{2}")) {
      return false
    }

    // 检查是否符合日期格式
    val parts = trimmed.split("~")
    if (parts.length == 2) {
      return normalizeDate(parts(0).trim).nonEmpty && normalizeDate(parts(1).trim).nonEmpty
    }

    // 单个日期
    normalizeDate(trimmed).nonEmpty
  }

  /**
   * 根据 tradeDate 字段范围过滤数据
   * tradeDate 字段格式：DD/MM/YYYY
   *
   * @param df DataFrame
   * @param startDate 开始日期（DD/MM/YYYY 格式）
   * @param endDate 结束日期（DD/MM/YYYY 格式）
   * @return 过滤后的 DataFrame
   */
  def filterByTradeDate(
    df: org.apache.spark.sql.DataFrame,
    startDate: String,
    endDate: String
  ): org.apache.spark.sql.DataFrame = {
    // tradeDate 字段是字符串类型，格式为 DD/MM/YYYY
    // 需要转换为 YYYY-MM-DD 格式以便比较

    val dfWithNormalizedDate = df.withColumn(
      "tradeDate_normalized",
      // 处理 DD/MM/YYYY 格式 -> YYYY-MM-DD
      when(
        col("tradeDate").rlike("^\\d{2}/\\d{2}/\\d{4}$"),
        concat(
          split(col("tradeDate"), "/")(2),
          lit("-"),
          split(col("tradeDate"), "/")(1),
          lit("-"),
          split(col("tradeDate"), "/")(0)
        )
      ).otherwise(col("tradeDate"))
    )

    // 将输入的日期也转换为 YYYY-MM-DD 格式进行比较
    val startParts = startDate.split("/")
    val startDateComp = s"${startParts(2)}-${startParts(1)}-${startParts(0)}"

    val endParts = endDate.split("/")
    val endDateComp = s"${endParts(2)}-${endParts(1)}-${endParts(0)}"

    val filtered = dfWithNormalizedDate.filter(
      col("tradeDate_normalized") >= lit(startDateComp) &&
        col("tradeDate_normalized") <= lit(endDateComp)
    )

    // 移除临时列
    filtered.drop("tradeDate_normalized")
  }

  /**
   * 从配置文件中读取需要输出的字段列表
   *
   * @param configPath 配置文件路径
   * @return 字段名列表
   */
  def readFieldConfig(configPath: String): List[String] = {
    Using(Source.fromFile(configPath, "UTF-8")) { source =>
      source.getLines()
        .map(_.trim)
        .filter(line => line.nonEmpty && !line.startsWith("#"))
        .toList
    }.getOrElse {
      println(s"警告：无法读取配置文件 $configPath，将输出所有字段")
      Nil
    }
  }

  /**
   * 从 CSV 文件或目录中读取数据
   * 支持读取单个 CSV 文件或包含多个 CSV 文件的目录
   *
   * @param spark SparkSession
   * @param csvPath CSV 文件路径或目录路径
   * @return DataFrame
   */
  def readCsvData(spark: SparkSession, csvPath: String): org.apache.spark.sql.DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .option("encoding", "UTF-8")
      .csv(csvPath)
  }

  /**
   * 选择指定字段并输出到新文件
   *
   * @param df DataFrame
   * @param fields 字段列表
   * @param outputPath 输出文件路径
   * @param format 输出格式 (csv 或 parquet)
   */
  def selectAndWrite(
    df: org.apache.spark.sql.DataFrame,
    fields: List[String],
    outputPath: String,
    format: String = "csv"
  ): Unit = {
    val availableFields = df.columns.toSet
    val validFields = fields.filter(f => availableFields.contains(f))
    val invalidFields = fields.filterNot(f => availableFields.contains(f))

    if (invalidFields.nonEmpty) {
      println(s"警告：以下字段在数据中不存在，将被忽略：${invalidFields.mkString(", ")}")
    }

    if (validFields.isEmpty) {
      println("错误：没有有效的字段可以输出")
      return
    }

    println(s"选择 ${validFields.length} 个字段进行输出")

    val selectedDf = df.select(validFields.map(col): _*)

    format.toLowerCase match {
      case "csv" =>
        selectedDf.write
          .option("header", "true")
          .option("encoding", "UTF-8")
          .mode("overwrite")
          .csv(outputPath)
      case "parquet" =>
        selectedDf.write
          .mode("overwrite")
          .parquet(outputPath)
      case _ =>
        println(s"不支持的输出格式：$format，默认使用 CSV")
        selectedDf.write
          .option("header", "true")
          .option("encoding", "UTF-8")
          .mode("overwrite")
          .csv(outputPath)
    }

    println(s"数据已输出到：$outputPath")
  }

  /**
   * 获取所有可用字段
   *
   * @param df DataFrame
   * @return 字段名列表
   */
  def getAvailableFields(df: org.apache.spark.sql.DataFrame): List[String] = {
    df.columns.toList
  }

  /**
   * 按周期筛选字段
   *
   * @param fields 所有字段
   * @param periods 周期列表 (如 List("p5", "p10", "pday"))
   * @return 筛选后的字段
   */
  def filterByPeriod(fields: List[String], periods: List[String]): List[String] = {
    if (periods.isEmpty) {
      fields
    } else {
      fields.filter(f => periods.exists(p => f.startsWith(p)))
    }
  }

  def main(args: Array[String]): Unit = {
    // 解析命令行参数
    val csvPath = if (args.length > 0) args(0) else "stock_analysis_result.csv"
    val configPath = if (args.length > 1) args(1) else "output_fields.conf"
    val outputPath = if (args.length > 2) args(2) else "stock_analysis_output"
    val format = if (args.length > 3) args(3) else "csv"
    // 只有当第 5 个参数是有效的日期范围格式时才使用
    val dateRange = if (args.length > 4 && isValidDateRange(args(4))) args(4) else ""

    // 创建 SparkSession
    val spark = SparkSession.builder()
      .appName("StockAnalysisSampling")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      println("=" * 60)
      println("股票分析数据采样工具")
      println("=" * 60)

      // 读取 CSV 数据
      println(s"\n正在读取 CSV 文件：$csvPath")
      val df = readCsvData(spark, csvPath+"/*")
      val originalCount = df.count()
      println(s"数据加载完成，共 ${originalCount} 行，${df.columns.length} 列")

      // 显示所有可用字段
      val allFields = getAvailableFields(df)
      println(s"\n可用字段列表 (${allFields.length} 个):")
      allFields.grouped(10).foreach(group => println("  " + group.mkString(", ")))

      // 日期范围过滤
      var filteredDf = df
      if (dateRange.nonEmpty) {
        println(s"\n正在应用日期范围过滤：$dateRange")
        parseDateRange(dateRange) match {
          case Some((startDate, endDate)) =>
            println(s"  过滤范围：$startDate 至 $endDate")
            filteredDf = filterByTradeDate(df, startDate, endDate)
            val filteredCount = filteredDf.count()
            println(s"  过滤后数据：${filteredCount} 行 (原 ${originalCount} 行，过滤 ${originalCount - filteredCount} 行)")
          case None =>
            println(s"  警告：无法解析日期范围 '$dateRange'，跳过过滤")
        }
      } else if (args.length > 4) {
        // 如果提供了第 5 个参数但不是有效的日期范围格式，给出提示
        println(s"\n提示：第 5 个参数 '${args(4)}' 不是有效的日期范围格式，已跳过过滤")
        println(s"  日期范围格式应为：YYYY-MM-DD 或 YYYY-MM-DD~YYYY-MM-DD")
      }

      // 读取字段配置
      println(s"\n正在读取字段配置：$configPath")
      val configFields = readFieldConfig(configPath)

      if (configFields.isEmpty) {
        println("配置文件为空或不存在，将输出所有字段")
        selectAndWrite(filteredDf, allFields, outputPath, format)
      } else {
        println(s"\n配置字段列表 (${configFields.length} 个):")
//        configFields.grouped(10).foreach(group => println("  " + group.mkString(", ")))
        selectAndWrite(filteredDf, configFields, outputPath, format)
      }

      // 输出统计信息
      println("\n" + "=" * 60)
      println("处理完成!")
      println("=" * 60)

    } catch {
      case e: Exception =>
        println(s"错误：${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
