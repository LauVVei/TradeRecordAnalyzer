package com.penumaai

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import java.util.UUID
import java.time.LocalDateTime
import java.io.{BufferedInputStream, BufferedOutputStream}
import java.nio.file.{Files, Path, Paths, StandardCopyOption}

/**
 * 交易记录统计分析 - 按账户+股票代码维度
 *
 * 计算指标:
 * - 总收益 (sum of net_profit)
 * - 平均收益率 (avg net_profit / avg cost)
 * - 总交易次数
 * - 盈利交易次数 (net_profit > 0)
 * - 亏损交易次数 (net_profit <= 0)
 * - 盈利占比
 * - 亏损占比
 *
 * 数据源: PostgreSQL trade_record 表
 * 目标表: PostgreSQL stock_asset_allocation 表
 */
object TradeRecordAnalyzer {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("TradeRecordAnalyzer")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // PostgreSQL 配置参数
    val jdbcUrl = if (args.length > 0) args(0) else sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
    val dbUser = if (args.length > 1) args(1) else sys.env.getOrElse("POSTGRES_USER", "postgres")
    val dbPassword = if (args.length > 2) args(2) else sys.env.getOrElse("POSTGRES_PASSWORD", "")

    println(s"数据库连接: $jdbcUrl")
    println(s"用户名: $dbUser")

    // 从 PostgreSQL 读取源表数据
    val tradeDF = readTradeDataFromPG(spark, jdbcUrl, dbUser, dbPassword)
    val holdingDF = readTableFromPG(spark, jdbcUrl, dbUser, dbPassword, "public.stock_holding")
    val latestPriceDF = readTableFromPG(spark, jdbcUrl, dbUser, dbPassword, "public.stock_latest_price")
    val allocationDF = readTableFromPG(spark, jdbcUrl, dbUser, dbPassword, "public.stock_asset_allocation")

    // 执行分析
    val resultDF = analyzeTradeByAccountAndStock(tradeDF, holdingDF, latestPriceDF, allocationDF)

    // 显示结果
    resultDF.show(100, truncate = false)

    // 将结果写入 PostgreSQL stock_asset_allocation 表
    saveResultToPG(resultDF, jdbcUrl, dbUser, dbPassword)

    spark.stop()
  }

  /**
   * 从 PostgreSQL 读取交易记录数据
   */
  def readTradeDataFromPG(spark: SparkSession, jdbcUrl: String, user: String, password: String): DataFrame = {
    println("正在从 PostgreSQL trade_record 表读取数据...")

    val tradeDF = spark.read
      .format("jdbc")
      .option("url", jdbcUrl)
      .option("dbtable", "public.trade_record")
      .option("user", user)
      .option("password", password)
      .option("driver", "org.postgresql.Driver")
      .load()

    val count = tradeDF.count()
    println(s"共读取 ${count} 条交易记录")

    tradeDF
  }

  def readTableFromPG(spark: SparkSession, jdbcUrl: String, user: String, password: String, table: String): DataFrame = {
    val df = spark.read
      .format("jdbc")
      .option("url", jdbcUrl)
      .option("dbtable", table)
      .option("user", user)
      .option("password", password)
      .option("driver", "org.postgresql.Driver")
      .load()

    println(s"Loaded $table: ${df.count()} rows")
    df
  }

  /**
   * 按账户+股票代码维度分析交易数据
   * 输出字段映射到 stock_asset_allocation 表结构
   */
  def analyzeTradeByAccountAndStock(
      tradeDF: DataFrame,
      holdingDF: DataFrame,
      latestPriceDF: DataFrame,
      allocationDF: DataFrame): DataFrame = {
    // 打印调试信息
    println(s"\n=== 交易数据统计分析 ===")
    val totalCount = tradeDF.count()
    println(s"总交易记录数: ${totalCount}")

    // 按 trade_type 统计
    println("\n按交易类型统计:")
    tradeDF.groupBy("trade_type").count().orderBy("trade_type").show()

    // 按 trade_account + gpdm 统计 net_profit 为 null 的数量
    val nullProfitCount = tradeDF.filter(col("net_profit").isNull).count()
    val validProfitCount = tradeDF.filter(col("net_profit").isNotNull).count()
    println(s"\nnet_profit 为 null 的记录: ${nullProfitCount}")
    println(s"net_profit 有效的记录: ${validProfitCount}")

    val tradeAggDF = tradeDF
      .groupBy(col("trade_account"), col("gpdm").alias("stock_code"))
      .agg(
        count("*").alias("total_trades"),
        sum(when(col("net_profit").isNotNull, 1).otherwise(0)).alias("profit_trade_count"),
        sum(when(col("net_profit") > 0, 1).otherwise(0)).alias("win_trades"),
        sum(when(col("net_profit") <= 0, 1).otherwise(0)).alias("loss_trades"),
        sum(when(col("net_profit").isNotNull, col("net_profit")).otherwise(lit(0))).alias("realized_profit"),
        sum(when(col("previous_trade_id").isNull && col("trade_direction") === "BUY", col("cjl")).otherwise(lit(0)))
          .alias("open_buy_quantity"),
        sum(when(col("previous_trade_id").isNull && col("trade_direction") === "BUY", col("cjje")).otherwise(lit(0)))
          .alias("open_buy_amount")
      )
      .withColumn("win_rate",
        when(col("profit_trade_count") > 0,
          round(col("win_trades") / col("profit_trade_count") * 100, 4)
        ).otherwise(0.0)
      )

    val holdingBaseDF = holdingDF
      .filter(coalesce(col("quantity"), lit(0)) > 0)
      .select(
        col("trade_account"),
        col("stock_code"),
        coalesce(col("stock_name"), lit("")).alias("holding_stock_name"),
        col("quantity")
      )

    val latestPriceBaseDF = latestPriceDF
      .select(
        col("stock_code"),
        coalesce(col("stock_name"), lit("")).alias("latest_stock_name"),
        col("latest_price")
      )

    val allocationBaseDF = allocationDF
      .select(
        col("trade_account"),
        col("stock_code"),
        col("init_price")
      )

    val joinedDF = holdingBaseDF.alias("h")
      .join(latestPriceBaseDF.alias("p"), Seq("stock_code"), "left")
      .join(allocationBaseDF.alias("a"), Seq("trade_account", "stock_code"), "left")
      .join(tradeAggDF.alias("t"), Seq("trade_account", "stock_code"), "left")
      .withColumn("stock_name", coalesce(col("h.holding_stock_name"), col("p.latest_stock_name"), lit("")))
      .withColumn("current_price",
        when(col("a.init_price").isNotNull && col("a.init_price") > 0, col("a.init_price"))
          .when(col("t.open_buy_quantity") > 0, col("t.open_buy_amount") / col("t.open_buy_quantity"))
          .otherwise(lit(0.0))
      )
      .withColumn("latest_price", coalesce(col("p.latest_price"), col("current_price"), lit(0.0)))
      .withColumn("allocation_amount", round(col("quantity") * col("current_price"), 2))
      .withColumn("market_value", round(col("quantity") * col("latest_price"), 2))
      .withColumn("current_profit", round(col("market_value") - col("allocation_amount"), 2))
      .withColumn("profit_rate",
        when(col("allocation_amount") =!= 0,
          round(col("current_profit") / col("allocation_amount") * 100, 4)
        ).otherwise(0.0)
      )

    val accountAssetDF = joinedDF
      .groupBy("trade_account")
      .agg(
        round(sum(col("market_value")), 2).alias("total_assets"),
        lit(new java.math.BigDecimal("0.00")).alias("available_amount")
      )

    val resultDF = joinedDF
      .join(accountAssetDF, Seq("trade_account"), "left")
      .withColumn("allocation_ratio",
        when(col("total_assets") =!= 0,
          round(col("market_value") / col("total_assets") * 100, 2)
        ).otherwise(0.0)
      )
      .withColumn("user_id", lit(0L))
      .withColumn("total_trades", coalesce(col("total_trades"), lit(0)))
      .withColumn("win_trades", coalesce(col("win_trades"), lit(0)))
      .withColumn("loss_trades", coalesce(col("loss_trades"), lit(0)))
      .withColumn("win_rate", round(coalesce(col("win_rate"), lit(0.0)), 2))
      .withColumn("current_price", round(col("current_price"), 4))
      .withColumn("created_time", lit(LocalDateTime.now().toString))
      .withColumn("updated_time", lit(LocalDateTime.now().toString))
      .select(
        col("user_id"),
        col("trade_account"),
        col("total_assets"),
        col("allocation_amount"),
        col("available_amount"),
        col("market_value"),
        col("stock_code"),
        col("stock_name"),
        col("allocation_ratio"),
        col("current_profit"),
        col("profit_rate"),
        col("total_trades"),
        col("win_trades"),
        col("loss_trades"),
        col("win_rate"),
        col("created_time"),
        col("updated_time"),
        col("current_price")
      )
      .orderBy(col("current_profit").desc)

    resultDF
  }

  /**
   * 生成 32 位以内的唯一 ID（去掉 UUID 中的横杠）
   */
  def generateId(): String = {
    UUID.randomUUID().toString.replace("-", "")  // 32 字符
  }

  /**
   * 安全地将任意数值类型转换为 BigDecimal
   */
  def toBigDecimal(value: Any): java.math.BigDecimal = {
    if (value == null) return java.math.BigDecimal.ZERO
    value match {
      case bd: java.math.BigDecimal => bd
      case d: java.lang.Double => new java.math.BigDecimal(java.lang.Double.toString(d))
      case f: java.lang.Float => new java.math.BigDecimal(java.lang.Float.toString(f))
      case l: java.lang.Long => new java.math.BigDecimal(java.lang.Long.toString(l))
      case i: java.lang.Integer => new java.math.BigDecimal(java.lang.Integer.toString(i))
      case s: String =>
        try new java.math.BigDecimal(s.trim)
        catch { case _: Exception => java.math.BigDecimal.ZERO }
      case sc: scala.math.BigDecimal => sc.bigDecimal
      case _ =>
        try new java.math.BigDecimal(value.toString)
        catch { case _: Exception => java.math.BigDecimal.ZERO }
    }
  }

  /**
   * 安全地将任意数值类型转换为 Int
   */
  def toInt(value: Any): Int = {
    if (value == null) return 0
    value match {
      case i: java.lang.Integer => i
      case l: java.lang.Long => l.toInt
      case d: java.lang.Double => d.toInt
      case f: java.lang.Float => f.toInt
      case bd: java.math.BigDecimal => bd.intValue()
      case s: String =>
        try s.trim.toInt
        catch { case _: Exception => 0 }
      case _ =>
        try value.toString.toInt
        catch { case _: Exception => 0 }
    }
  }

  /**
   * 安全地将任意数值类型转换为 Long
   */
  def toLong(value: Any): Long = {
    if (value == null) return 0L
    value match {
      case l: java.lang.Long => l
      case i: java.lang.Integer => i.toLong
      case d: java.lang.Double => d.toLong
      case f: java.lang.Float => f.toLong
      case bd: java.math.BigDecimal => bd.longValue()
      case s: String =>
        try s.trim.toLong
        catch { case _: Exception => 0L }
      case _ =>
        try value.toString.toLong
        catch { case _: Exception => 0L }
    }
  }

  /**
   * 判断两个 BigDecimal 是否有显著差异（差值绝对值 > 0.01）
   */
  def isSignificantlyDifferent(a: java.math.BigDecimal, b: java.math.BigDecimal): Boolean = {
    val diff = a.subtract(b).abs()
    diff.compareTo(new java.math.BigDecimal("0.01")) > 0
  }

  /**
   * 将分析结果写入 PostgreSQL stock_asset_allocation 表
   * 先全表扫描现有数据，只更新有变化的记录
   */
  def saveResultToPG(resultDF: DataFrame, jdbcUrl: String, user: String, password: String): Unit = {
    import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet, Timestamp}
    import java.time.LocalDateTime

    println("正在将结果写入 PostgreSQL stock_asset_allocation 表...")

    val dbUrl = jdbcUrl
    val dbUser = user
    val dbPassword = password

    // 注册 PostgreSQL 驱动
    Class.forName("org.postgresql.Driver")

    var connection: Connection = null

    try {
      connection = DriverManager.getConnection(dbUrl, dbUser, dbPassword)
      connection.setAutoCommit(false)

      // 第一步：全表扫描现有数据，构建 Map<trade_account+stock_code, 现有记录>
      println("正在扫描 stock_asset_allocation 表现有数据...")
      val existingDataMap = scala.collection.mutable.Map[String, ExistingRecord]()

      val stmt = connection.createStatement()
      val rs: ResultSet = stmt.executeQuery(
        "SELECT id, trade_account, stock_code, total_assets, allocation_amount, " +
        "available_amount, market_value, stock_name, allocation_ratio, current_profit, " +
        "profit_rate, total_trades, win_trades, loss_trades, win_rate, current_price " +
        "FROM public.stock_asset_allocation"
      )

      var existingCount = 0
      while (rs.next()) {
        val key = rs.getString("trade_account") + "|" + rs.getString("stock_code")
        existingDataMap.put(key, ExistingRecord(
          id = rs.getString("id"),
          tradeAccount = rs.getString("trade_account"),
          stockCode = rs.getString("stock_code"),
          totalAssets = toBigDecimal(rs.getObject("total_assets")).setScale(2, java.math.RoundingMode.HALF_UP),
          allocationAmount = toBigDecimal(rs.getObject("allocation_amount")).setScale(2, java.math.RoundingMode.HALF_UP),
          availableAmount = toBigDecimal(rs.getObject("available_amount")).setScale(2, java.math.RoundingMode.HALF_UP),
          marketValue = toBigDecimal(rs.getObject("market_value")).setScale(2, java.math.RoundingMode.HALF_UP),
          stockName = Option(rs.getString("stock_name")).getOrElse(""),
          allocationRatio = toBigDecimal(rs.getObject("allocation_ratio")).setScale(2, java.math.RoundingMode.HALF_UP),
          currentProfit = toBigDecimal(rs.getObject("current_profit")).setScale(4, java.math.RoundingMode.HALF_UP),
          profitRate = toBigDecimal(rs.getObject("profit_rate")).setScale(4, java.math.RoundingMode.HALF_UP),
          totalTrades = toInt(rs.getObject("total_trades")),
          winTrades = toInt(rs.getObject("win_trades")),
          lossTrades = toInt(rs.getObject("loss_trades")),
          winRate = toBigDecimal(rs.getObject("win_rate")).setScale(4, java.math.RoundingMode.HALF_UP),
          currentPrice = toBigDecimal(rs.getObject("current_price")).setScale(4, java.math.RoundingMode.HALF_UP)
        ))
        existingCount += 1
      }
      rs.close()
      stmt.close()
      println(s"现有记录: ${existingCount} 条")

      // 第二步：对比计算结果与现有数据，找出需要更新和插入的记录
      val rows = resultDF.collect()
      val totalRows = rows.length
      var updateCount = 0
      var insertCount = 0
      var skipCount = 0

      // 准备更新和插入的 SQL
      val updateSQL = """
        UPDATE public.stock_asset_allocation SET
          total_assets = ?,
          allocation_amount = ?,
          available_amount = ?,
          market_value = ?,
          stock_name = ?,
          allocation_ratio = ?,
          current_profit = ?,
          profit_rate = ?,
          total_trades = ?,
          win_trades = ?,
          loss_trades = ?,
          win_rate = ?,
          current_price = ?,
          updated_time = ?
        WHERE id = ?
      """

      val insertSQL = """
        INSERT INTO public.stock_asset_allocation (
          id, user_id, trade_account, total_assets, allocation_amount,
          available_amount, market_value, stock_code, stock_name,
          allocation_ratio, current_profit, profit_rate, total_trades,
          win_trades, loss_trades, win_rate, created_time, updated_time, current_price
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      """

      var updatePstmt: PreparedStatement = null
      var insertPstmt: PreparedStatement = null

      try {
        updatePstmt = connection.prepareStatement(updateSQL)
        insertPstmt = connection.prepareStatement(insertSQL)

        println(s"开始对比 ${totalRows} 条计算结果...")

        for (row <- rows) {
          val tradeAccount = if (!row.isNullAt(1)) row.getString(1) else ""
          val stockCode = if (!row.isNullAt(6)) row.getString(6) else ""
          val key = tradeAccount + "|" + stockCode

          val newTotalAssets = toBigDecimal(row.get(2)).setScale(2, java.math.RoundingMode.HALF_UP)
          val newAllocationAmount = toBigDecimal(row.get(3)).setScale(2, java.math.RoundingMode.HALF_UP)
          val newAvailableAmount = toBigDecimal(row.get(4)).setScale(2, java.math.RoundingMode.HALF_UP)
          val newMarketValue = toBigDecimal(row.get(5)).setScale(2, java.math.RoundingMode.HALF_UP)
          val newStockName = if (!row.isNullAt(7)) row.getString(7) else ""
          val newAllocationRatio = toBigDecimal(row.get(8)).setScale(2, java.math.RoundingMode.HALF_UP)
          val newCurrentProfit = toBigDecimal(row.get(9)).setScale(4, java.math.RoundingMode.HALF_UP)
          val newProfitRate = toBigDecimal(row.get(10)).setScale(4, java.math.RoundingMode.HALF_UP)
          val newTotalTrades = toInt(row.get(11))
          val newWinTrades = toInt(row.get(12))
          val newLossTrades = toInt(row.get(13))
          val newWinRate = toBigDecimal(row.get(14)).setScale(4, java.math.RoundingMode.HALF_UP)
          val newCurrentPrice = toBigDecimal(row.get(17)).setScale(4, java.math.RoundingMode.HALF_UP)

          existingDataMap.get(key) match {
            case Some(existing) =>
              // 记录存在，对比是否有显著变化（差值绝对值 > 0.0001 才视为变化）
              val hasChanged = (
                isSignificantlyDifferent(newTotalAssets, existing.totalAssets) ||
                isSignificantlyDifferent(newAllocationAmount, existing.allocationAmount) ||
                isSignificantlyDifferent(newAvailableAmount, existing.availableAmount) ||
                isSignificantlyDifferent(newMarketValue, existing.marketValue) ||
                newStockName != existing.stockName ||
                isSignificantlyDifferent(newAllocationRatio, existing.allocationRatio) ||
                isSignificantlyDifferent(newCurrentProfit, existing.currentProfit) ||
                isSignificantlyDifferent(newProfitRate, existing.profitRate) ||
                newTotalTrades != existing.totalTrades ||
                newWinTrades != existing.winTrades ||
                newLossTrades != existing.lossTrades ||
                isSignificantlyDifferent(newWinRate, existing.winRate) ||
                isSignificantlyDifferent(newCurrentPrice, existing.currentPrice)
              )

              if (hasChanged) {
                // 打印差异
                println(s"\n[发现变化] trade_account=${tradeAccount}, stock_code=${stockCode}")
                if (newTotalAssets.compareTo(existing.totalAssets) != 0) {
                  println(s"  - total_assets: ${existing.totalAssets} -> ${newTotalAssets}")
                }
                if (newAllocationAmount.compareTo(existing.allocationAmount) != 0) {
                  println(s"  - allocation_amount: ${existing.allocationAmount} -> ${newAllocationAmount}")
                }
                if (newAvailableAmount.compareTo(existing.availableAmount) != 0) {
                  println(s"  - available_amount: ${existing.availableAmount} -> ${newAvailableAmount}")
                }
                if (newMarketValue.compareTo(existing.marketValue) != 0) {
                  println(s"  - market_value: ${existing.marketValue} -> ${newMarketValue}")
                }
                if (newStockName != existing.stockName) {
                  println(s"  - stock_name: ${existing.stockName} -> ${newStockName}")
                }
                if (newAllocationRatio.compareTo(existing.allocationRatio) != 0) {
                  println(s"  - allocation_ratio: ${existing.allocationRatio} -> ${newAllocationRatio}")
                }
                if (newCurrentProfit.compareTo(existing.currentProfit) != 0) {
                  println(s"  - current_profit: ${existing.currentProfit} -> ${newCurrentProfit}")
                }
                if (newProfitRate.compareTo(existing.profitRate) != 0) {
                  println(s"  - profit_rate: ${existing.profitRate} -> ${newProfitRate}")
                }
                if (newTotalTrades != existing.totalTrades) {
                  println(s"  - total_trades: ${existing.totalTrades} -> ${newTotalTrades}")
                }
                if (newWinTrades != existing.winTrades) {
                  println(s"  - win_trades: ${existing.winTrades} -> ${newWinTrades}")
                }
                if (newLossTrades != existing.lossTrades) {
                  println(s"  - loss_trades: ${existing.lossTrades} -> ${newLossTrades}")
                }
                if (newWinRate.compareTo(existing.winRate) != 0) {
                  println(s"  - win_rate: ${existing.winRate} -> ${newWinRate}")
                }
                if (newCurrentPrice.compareTo(existing.currentPrice) != 0) {
                  println(s"  - current_price: ${existing.currentPrice} -> ${newCurrentPrice}")
                }

                // 有变化，执行更新（确保写入4位小数）
                val now = Timestamp.valueOf(LocalDateTime.now())
                updatePstmt.setBigDecimal(1, newTotalAssets)
                updatePstmt.setBigDecimal(2, newAllocationAmount)
                updatePstmt.setBigDecimal(3, newAvailableAmount)
                updatePstmt.setBigDecimal(4, newMarketValue)
                updatePstmt.setString(5, newStockName)
                updatePstmt.setBigDecimal(6, newAllocationRatio)
                updatePstmt.setBigDecimal(7, newCurrentProfit)
                updatePstmt.setBigDecimal(8, newProfitRate)
                updatePstmt.setInt(9, newTotalTrades)
                updatePstmt.setInt(10, newWinTrades)
                updatePstmt.setInt(11, newLossTrades)
                updatePstmt.setBigDecimal(12, newWinRate)
                updatePstmt.setBigDecimal(13, newCurrentPrice)
                updatePstmt.setTimestamp(14, now)
                updatePstmt.setString(15, existing.id)
                updatePstmt.addBatch()
                updateCount += 1
              } else {
                skipCount += 1
              }

            case None =>
              // 记录不存在，需要插入（确保使用4位小数）
              println(s"\n[新增记录] trade_account=${tradeAccount}, stock_code=${stockCode}")
              println(s"  - total_assets: ${newTotalAssets}")
              println(s"  - allocation_amount: ${newAllocationAmount}")
              println(s"  - available_amount: ${newAvailableAmount}")
              println(s"  - market_value: ${newMarketValue}")
              println(s"  - stock_name: ${newStockName}")
              println(s"  - allocation_ratio: ${newAllocationRatio}")
              println(s"  - current_profit: ${newCurrentProfit}")
              println(s"  - profit_rate: ${newProfitRate}")
              println(s"  - total_trades: ${newTotalTrades}")
              println(s"  - win_trades: ${newWinTrades}")
              println(s"  - loss_trades: ${newLossTrades}")
              println(s"  - win_rate: ${newWinRate}")
              println(s"  - current_price: ${newCurrentPrice}")

              val userId = toLong(row.get(0))
              val now = Timestamp.valueOf(LocalDateTime.now())
              val newId = generateId()

              insertPstmt.setString(1, newId)
              insertPstmt.setLong(2, userId)
              insertPstmt.setString(3, tradeAccount)
              insertPstmt.setBigDecimal(4, newTotalAssets)
              insertPstmt.setBigDecimal(5, newAllocationAmount)
              insertPstmt.setBigDecimal(6, newAvailableAmount)
              insertPstmt.setBigDecimal(7, newMarketValue)
              insertPstmt.setString(8, stockCode)
              insertPstmt.setString(9, newStockName)
              insertPstmt.setBigDecimal(10, newAllocationRatio)
              insertPstmt.setBigDecimal(11, newCurrentProfit)
              insertPstmt.setBigDecimal(12, newProfitRate)
              insertPstmt.setInt(13, newTotalTrades)
              insertPstmt.setInt(14, newWinTrades)
              insertPstmt.setInt(15, newLossTrades)
              insertPstmt.setBigDecimal(16, newWinRate)
              insertPstmt.setTimestamp(17, now)
              insertPstmt.setTimestamp(18, now)
              insertPstmt.setBigDecimal(19, newCurrentPrice)
              insertPstmt.addBatch()
              insertCount += 1
          }

          // 每 1000 条执行一次批量操作
          if ((updateCount + insertCount) % 1000 == 0 && (updateCount + insertCount) > 0) {
            if (updateCount > 0) {
              updatePstmt.executeBatch()
            }
            if (insertCount > 0) {
              insertPstmt.executeBatch()
            }
            connection.commit()
            println(s"已处理 ${updateCount + insertCount} 条变更（更新: ${updateCount}, 新增: ${insertCount}, 跳过: ${skipCount}）...")
          }
        }

        // 执行剩余的批量操作
        if (updateCount > 0) {
          updatePstmt.executeBatch()
        }
        if (insertCount > 0) {
          insertPstmt.executeBatch()
        }
        connection.commit()

        println(s"\n处理完成！")
        println(s"  - 总计算记录: ${totalRows} 条")
        println(s"  - 更新记录: ${updateCount} 条")
        println(s"  - 新增记录: ${insertCount} 条")
        println(s"  - 跳过记录: ${skipCount} 条（数据无变化）")

      } finally {
        if (updatePstmt != null) updatePstmt.close()
        if (insertPstmt != null) insertPstmt.close()
      }

    } catch {
      case e: Exception =>
        println(s"写入数据时发生错误: ${e.getMessage}")
        e.printStackTrace()
        if (connection != null) {
          try {
            connection.rollback()
            println("事务已回滚")
          } catch {
            case ex: Exception => ex.printStackTrace()
          }
        }
        throw e
    } finally {
      if (connection != null) {
        try {
          connection.setAutoCommit(true)
          connection.close()
        } catch {
          case e: Exception => e.printStackTrace()
        }
      }
    }
  }

  /**
   * 现有记录数据结构
   */
  case class ExistingRecord(
    id: String,
    tradeAccount: String,
    stockCode: String,
    totalAssets: java.math.BigDecimal,
    allocationAmount: java.math.BigDecimal,
    availableAmount: java.math.BigDecimal,
    marketValue: java.math.BigDecimal,
    stockName: String,
    allocationRatio: java.math.BigDecimal,
    currentProfit: java.math.BigDecimal,
    profitRate: java.math.BigDecimal,
    totalTrades: Int,
    winTrades: Int,
    lossTrades: Int,
    winRate: java.math.BigDecimal,
    currentPrice: java.math.BigDecimal
  )
}

