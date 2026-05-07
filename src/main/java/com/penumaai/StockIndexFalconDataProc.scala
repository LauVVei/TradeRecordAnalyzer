package com.penumaai

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 股票指数数据预处理 - 归一化和特征选择
 *
 * 使用 FeatureNormalizer 进行 Min-Max 归一化
 *
 * 输出字段说明:
 * - stock_code: 股票代码
 * - stock_name: 股票名称
 * - trade_date: 交易日期
 * - trade_time: 交易时间
 * - timestamp: 统一时间戳
 * - buy_target_05: 买入后当日内涨幅是否超过 0.5% (1=超过，0=未超过)
 * - sell_target_05: 卖出后当日内跌幅是否超过 0.5% (1=超过，0=未超过)
 * - 归一化后的特征列 (p5_*, p10_*, p30_*, pday_*)
 */
object StockIndexFalconDataProc {

  def main(args: Array[String]): Unit = {
    // 创建 SparkSession
    val spark = SparkSession.builder()
      .appName("StockIndexFalconDataProc")
      .master("local[1]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    // 输入输出路径
    val inputPath = args.lift(0).getOrElse("data/stock_analysis_result.csv")
    val outputPath = args.lift(1).getOrElse("output/normalized_data")
    val statsPath = args.lift(2).getOrElse("output/feature_stats.json")

    println(s"输入路径：$inputPath")
    println(s"输出路径：$outputPath")
    println(s"统计信息保存路径：$statsPath")

    // 读取 CSV 数据，明确指定 trade_time 为字符串类型
    val df = spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .option("timestampFormat", "dd/MM/yyyy HH:mm:ss")
      .csv(inputPath)

    println(s"原始数据行数：${df.count()}")
    println(s"原始数据列数：${df.columns.length}")

    // 数据处理
    val processedDf = processData(spark, df, statsPath)

    println(s"\n处理后数据行数：${processedDf.count()}")

    // 输出结果到 CSV
    processedDf.write
      .option("header", "true")
      .mode("overwrite")
      .csv(outputPath)

    println(s"处理完成，数据已输出到：$outputPath")

    // 显示样本数据
    println("\n处理后的数据样本:")
    processedDf.show(5, truncate = false)

    // 输出 Schema 信息
    println("\n数据 Schema:")
    processedDf.printSchema()

    spark.stop()
  }

  /**
   * 数据处理主流程：只做归一化和特征选择
   */
  def processData(spark: SparkSession, df: DataFrame, statsPath: String): DataFrame = {
    import spark.implicits._

    // 1. 数据清洗和类型转换
    val cleanedDf = cleanData(df)

    // 2. 计算全局统计信息用于归一化
    println("计算全局统计信息用于特征归一化...")
    val statsMap = computeGlobalStats(spark, cleanedDf)

    // 3. 保存统计信息到 JSON 文件（用于后续预测时归一化新数据）
    FeatureNormalizer.saveStatsToJson(statsPath, statsMap)
    println(s"特征统计信息已保存到：$statsPath")

    // 4. 创建归一化器
    val normalizer = new FeatureNormalizer(statsMap)

    // 5. 特征选择并归一化，输出为平铺的 CSV 格式
    val resultDf = extractAndNormalizeFeatures(spark, cleanedDf, normalizer)

    resultDf
  }

  /**
   * 数据清洗
   */
  def cleanData(df: DataFrame): DataFrame = {
    df
      // 过滤空值
      .filter(col("id").isNotNull)
      .filter(col("stock_code").isNotNull)
      .filter(col("stock_name").isNotNull)
      .filter(col("trade_date").isNotNull)
      .filter(col("trade_time").isNotNull)
      // 过滤目标值为空或无效的记录
      .filter(col("buy_target_05").isNotNull)
      .filter(col("sell_target_05").isNotNull)
      // 转换时间字段为 timestamp
      .withColumn("timestamp", to_timestamp(concat_ws(" ",
        to_date(col("trade_date"), "dd/MM/yyyy"),
        col("trade_time")
      )))
      // 确保目标值为数值类型
      .withColumn("buy_target_05", col("buy_target_05").cast("double"))
      .withColumn("sell_target_05", col("sell_target_05").cast("double"))
      // trade_time 保持原始字符串值，去除可能的前后空格
      .withColumn("trade_time", trim(col("trade_time")))
  }

  /**
   * 计算全局统计信息 (用于归一化)
   * 使用 Spark 聚合计算，性能更好
   */
  def computeGlobalStats(spark: SparkSession, df: DataFrame): Map[String, FeatureNormalizer.FeatureStats] = {
    import spark.implicits._

    // 使用 FeatureNormalizer 的特征列表
    val baseFeatures = FeatureNormalizer.BASE_FEATURES

    // 计算每个特征的最小值和最大值（显式转换为 double）
    val aggExprs = baseFeatures.flatMap { colName =>
      Seq(
        min(col(colName).cast("double")).alias(s"${colName}_min"),
        max(col(colName).cast("double")).alias(s"${colName}_max")
      )
    }

    val statsRow = df.agg(aggExprs.head, aggExprs.tail: _*).first()

    baseFeatures.map { colName =>
      val minVal = Option(statsRow.getAs[Double](s"${colName}_min")).getOrElse(0.0)
      val maxVal = Option(statsRow.getAs[Double](s"${colName}_max")).getOrElse(1.0)
      colName -> FeatureNormalizer.FeatureStats(minVal, maxVal)
    }.toMap
  }

  /**
   * 提取核心特征并归一化，输出为平铺的 CSV 格式
   */
  def extractAndNormalizeFeatures(spark: SparkSession, df: DataFrame, normalizer: FeatureNormalizer): DataFrame = {
    import spark.implicits._

    // 使用 FeatureNormalizer 的特征列表
    val baseFeatures = FeatureNormalizer.BASE_FEATURES

    // 选择基础字段（保持 trade_time 原始值）
    val baseCols = Seq(
      col("stock_code"),
      col("stock_name"),
      col("trade_date"),
      col("trade_time"),
      col("timestamp").alias("timestamp"),
      col("buy_target_05"),
      col("sell_target_05")
    )

    // 创建归一化特征列（使用 normalizer 中的统计信息）
    val normalizedCols = baseFeatures.map { colName =>
      val c = col(colName).cast("double")
      normalizer.statsMap.get(colName) match {
        case Some(stats) =>
          val range = stats.max - stats.min
          if (range > 0) {
            ((c - lit(stats.min)) / lit(range)).alias(colName)
          } else {
            lit(0.0).alias(colName)
          }
        case None =>
          lit(0.0).alias(colName)
      }
    }

    // 合并所有列
    val allCols = baseCols ++ normalizedCols

    df.select(allCols: _*)
  }
}
