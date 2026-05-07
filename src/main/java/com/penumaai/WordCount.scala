package com.penumaai

import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import scala.collection.mutable

/**
 * 使用 RDD 的经典 WordCount 实现
 */
object WordCount {

  def main(args: Array[String]): Unit = {
    // 创建 SparkSession
    val spark = SparkSession.builder()
      .appName("WordCount with RDD")
      .master("local[*]")  // 本地模式运行，使用所有核心
      .config("spark.sql.adaptive.enabled", "true")
      .getOrCreate()

    // 设置日志级别为 WARN，减少输出信息
    spark.sparkContext.setLogLevel("WARN")

    try {
      // 处理命令行参数
      val inputPath = if (args.length > 0) args(0) else "data/input.txt"
      val outputPath = if (args.length > 1) args(1) else "data/output/wordcount"

      println(s"输入文件: $inputPath")
      println(s"输出目录: $outputPath")

      // 方法1: 经典的 WordCount 实现
      val wordCounts1 = classicWordCount(spark, inputPath)

      println("=== 方法1: 经典实现结果 ===")
      wordCounts1.take(20).foreach { case (word, count) =>
        println(s"$word: $count")
      }

      // 方法2: 使用更函数式的方式
      val wordCounts2 = functionalWordCount(spark, inputPath)

      println("\n=== 方法2: 函数式实现结果（前20个）===")
      wordCounts2.take(20).foreach { case (word, count) =>
        println(s"$word: $count")
      }

      // 保存结果到文件
      wordCounts1.saveAsTextFile(outputPath)
      println(s"\n结果已保存到: $outputPath")

      // 显示统计信息
      showStatistics(spark, inputPath)

    } catch {
      case e: Exception =>
        println(s"发生错误: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      // 停止 SparkSession
      spark.stop()
    }
  }

  /**
   * 经典的 WordCount 实现
   */
  def classicWordCount(spark: SparkSession, inputPath: String): RDD[(String, Int)] = {
    val lines = spark.sparkContext.textFile(inputPath)

    lines.flatMap(_.split("\\s+"))        // 按空白字符分割单词
      .filter(_.nonEmpty)              // 过滤空字符串
      .map(_.toLowerCase())            // 转换为小写
      .map(word => (word, 1))          // 映射为 (word, 1) 对
      .reduceByKey(_ + _)              // 按单词聚合计数
      .sortBy(-_._2)                   // 按计数降序排序
  }

  /**
   * 更函数式的 WordCount 实现
   */
  def functionalWordCount(spark: SparkSession, inputPath: String): RDD[(String, Int)] = {
    spark.sparkContext.textFile(inputPath)
      .flatMap(_.split("\\W+"))           // 使用非单词字符分割
      .filter(_.matches("[a-zA-Z]+"))     // 只保留纯字母单词
      .filter(_.length > 2)               // 过滤掉短单词
      .map(_.toLowerCase())
      .map((_, 1))
      .reduceByKey(_ + _)
      .sortBy(-_._2)
  }

  /**
   * 显示统计信息
   */
  def showStatistics(spark: SparkSession, inputPath: String): Unit = {
    val lines = spark.sparkContext.textFile(inputPath)

    val totalLines = lines.count()
    val totalWords = lines.flatMap(_.split("\\s+")).filter(_.nonEmpty).count()
    val totalChars = lines.map(_.length).reduce(_ + _)

    println("\n=== 统计信息 ===")
    println(s"总行数: $totalLines")
    println(s"总单词数: $totalWords")
    println(s"总字符数: $totalChars")

    // 显示最长的5个单词
    val longestWords = lines.flatMap(_.split("\\s+"))
      .filter(_.nonEmpty)
      .map(word => (word, word.length))
      .sortBy(-_._2)
      .take(5)

    println("最长的5个单词:")
    longestWords.foreach { case (word, length) =>
      println(s"  $word ($length 字符)")
    }
  }
}