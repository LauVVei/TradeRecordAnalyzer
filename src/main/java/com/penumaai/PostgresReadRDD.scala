package com.penumaai

import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import java.util.Properties
import java.sql.{Connection, DriverManager, ResultSet}

/**
 * 使用 RDD 方式读取 PostgreSQL 数据并去重 dev_id
 */
object PostgresReadRDD {

  // 数据库配置
  val postgresUrl = sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
  val postgresUsername = sys.env.getOrElse("POSTGRES_USER", "postgres")
  val postgresPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "")
  val tableName = "leigan_data"

  def main(args: Array[String]): Unit = {
    // 创建 SparkSession
    val spark = SparkSession.builder()
      .appName("PostgresReadRDD")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    // 设置日志级别
    spark.sparkContext.setLogLevel("WARN")

    try {
      println("开始读取 PostgreSQL 数据...")

      // 方法1: 使用 JDBC RDD 方式读取
      val distinctDevIds = readWithJDBCRDD(spark)

      // 方法2: 使用自定义分区读取（大数据量时更高效）
//      val distinctDevIdsParallel = readWithParallelJDBC(spark)

      // 显示结果
//      println("=== 方法1结果 - 去重的 dev_id ===")
      println(">>>>数据量:"+distinctDevIds.count())

//      distinctDevIds.foreach(println)

      println(s"\n总共有 ${distinctDevIds.count()} 个不同的设备ID")

//      println("\n=== 方法2结果 - 并行读取去重的 dev_id ===")
//      distinctDevIdsParallel.foreach(println)

//      println(s"\n并行读取总共有 ${distinctDevIdsParallel.count()} 个不同的设备ID")

      // 保存结果到文件（可选）
      // distinctDevIds.saveAsTextFile("output/distinct_dev_ids")

    } catch {
      case e: Exception =>
        println(s"发生错误: ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
      println("Spark会话已关闭")
    }
  }

  /**
   * 方法1: 使用传统的 JDBC RDD 方式读取数据
   */
  def readWithJDBCRDD(spark: SparkSession): RDD[String] = {
    println("使用方法1: JDBC RDD 读取数据...")

    // 创建数据库连接属性
    val connectionProperties = new Properties()
    connectionProperties.setProperty("user", postgresUsername)
    connectionProperties.setProperty("password", postgresPassword)
    connectionProperties.setProperty("driver", "org.postgresql.Driver")

    // 使用 Spark SQL 读取数据到 DataFrame，然后转换为 RDD
    val df = spark.read
      .jdbc(postgresUrl, tableName, connectionProperties)
      .limit(1000000)  // 限制100条记录

    // 转换为 RDD 并处理
    val devIdRDD = df.rdd.map(row => {
      // 获取 dev_id 字段，处理可能的 null 值
      if (row.isNullAt(row.fieldIndex("dev_id"))) ""
      else row.getString(row.fieldIndex("dev_id"))
    }).filter(_.nonEmpty)  // 过滤空字符串

    // 去重
    devIdRDD
  }

  /**
   * 方法2: 使用自定义并行方式读取（适合大数据量）
   */
  def readWithParallelJDBC(spark: SparkSession): RDD[String] = {
    println("使用方法2: 自定义并行 JDBC 读取...")

    // 创建并行集合，每个分区处理一部分数据
    val partitions = 4  // 分区数量
    val partitionRDD = spark.sparkContext.parallelize(0 until partitions, partitions)

    // 在每个分区中执行数据库查询
    val distinctDevIds = partitionRDD.flatMap { partitionId =>
      // 注册 PostgreSQL 驱动
      Class.forName("org.postgresql.Driver")

      var connection: Connection = null
      var resultSet: ResultSet = null

      try {
        // 创建数据库连接
        connection = DriverManager.getConnection(postgresUrl, postgresUsername, postgresPassword)

        // 计算每个分区应该读取的数据范围
        val limit = 25  // 每个分区读取25条，总共100条
        val offset = partitionId * limit

        // 执行 SQL 查询
        val sql = s"""
          SELECT DISTINCT dev_id
          FROM $tableName
          WHERE dev_id IS NOT NULL AND dev_id != ''
          ORDER BY dev_id
          LIMIT $limit OFFSET $offset
        """

        val statement = connection.createStatement()
        resultSet = statement.executeQuery(sql)

        // 处理结果集
        var results = List[String]()
        while (resultSet.next()) {
          results = resultSet.getString("dev_id") :: results
        }

        results
      } catch {
        case e: Exception =>
          println(s"分区 $partitionId 查询错误: ${e.getMessage}")
          List.empty[String]
      } finally {
        // 关闭资源
        if (resultSet != null) resultSet.close()
        if (connection != null) connection.close()
      }
    }

    distinctDevIds.distinct()
  }

  /**
   * 方法3: 直接使用 SQL 查询去重（最高效）
   */
  def readWithDirectSQL(spark: SparkSession): RDD[String] = {
    println("使用方法3: 直接 SQL 查询去重...")

    // 创建数据库连接属性
    val connectionProperties = new Properties()
    connectionProperties.setProperty("user", postgresUsername)
    connectionProperties.setProperty("password", postgresPassword)
    connectionProperties.setProperty("driver", "org.postgresql.Driver")

    // 直接查询去重后的 dev_id
    val distinctQuery = s"""
      (SELECT DISTINCT dev_id
       FROM $tableName
       WHERE dev_id IS NOT NULL AND dev_id != ''
       LIMIT 100) as distinct_devices
    """

    val df = spark.read
      .jdbc(postgresUrl, distinctQuery, connectionProperties)

    // 转换为 RDD
    df.rdd.map(row => row.getString(0)).filter(_.nonEmpty)
  }
}
