package com.penumaai

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.expressions.Window
import java.io.{BufferedInputStream, BufferedOutputStream}
import java.nio.file.{Files, Path, Paths}
import java.time.LocalDate

/**
 * Offline customer-facing stock report generator.
 *
 * Data sources:
 * - public.stock_asset_allocation: asset allocation, holding cost price, current profit.
 * - public.stock_holding: current holding quantity.
 * - public.stock_latest_price: latest market price and price time.
 * - public.trade_record: transaction statistics and unmatched opening trades.
 *
 * Args:
 * 0 outputPath, default output/customer_stock_report
 * 1 writeTarget, default csv. Optional: jdbc
 * 2 profitDate, default today. Format: yyyy-MM-dd
 */
object CustomerStockReportOffline {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("CustomerStockReportOffline")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val jdbcUrl = sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
    val dbUser = sys.env.getOrElse("POSTGRES_USER", "postgres")
    val dbPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "")
    val outputPath = if (args.length > 0) args(0) else "output/customer_stock_report"
    val writeTarget = if (args.length > 1) args(1).toLowerCase else "csv"
    val profitDate = if (args.length > 2) LocalDate.parse(args(2)) else LocalDate.now()

    println(s"Generating customer stock report from $jdbcUrl")
    println(s"Daily snapshot profit date: $profitDate")

    val allocationDF = readPgTable(spark, jdbcUrl, dbUser, dbPassword, "public.stock_asset_allocation")
    val holdingDF = readPgTable(spark, jdbcUrl, dbUser, dbPassword, "public.stock_holding")
    val latestPriceDF = readPgTable(spark, jdbcUrl, dbUser, dbPassword, "public.stock_latest_price")
    val tradeDF = readPgTable(spark, jdbcUrl, dbUser, dbPassword, "public.trade_record")

    val stockReportDF = buildStockReport(allocationDF, holdingDF, latestPriceDF, tradeDF).cache()
    val accountSummaryDF = buildAccountSummary(stockReportDF)
    val dailyStockReportDF = buildDailyStockReport(stockReportDF, tradeDF, profitDate).cache()
    val dailyAccountSummaryDF = buildDailyAccountSummary(dailyStockReportDF)

    println("Account summary:")
    accountSummaryDF.show(50, truncate = false)
    println("Stock detail report:")
    stockReportDF.show(100, truncate = false)
    println("Daily account summary:")
    dailyAccountSummaryDF.show(50, truncate = false)
    println("Daily stock detail report:")
    dailyStockReportDF.show(100, truncate = false)

    writeReport(accountSummaryDF, stockReportDF, dailyAccountSummaryDF, dailyStockReportDF, jdbcUrl, dbUser, dbPassword, outputPath, writeTarget)

    spark.stop()
  }

  def readPgTable(spark: SparkSession, jdbcUrl: String, user: String, password: String, table: String): DataFrame = {
    val df = spark.read
      .format("jdbc")
      .option("url", jdbcUrl)
      .option("dbtable", table)
      .option("user", user)
      .option("password", password)
      .option("driver", "org.postgresql.Driver")
      .option("numPartitions", "1")
      .option("fetchsize", "1000")
      .load()

    println(s"Loaded $table: ${df.count()} rows")
    df
  }

  def buildTradeAgg(tradeDF: DataFrame): DataFrame = {
    val buyCond = col("trade_direction") === "BUY"
    val sellCond = col("trade_direction") === "SELL"
    val unmatchedCond = col("previous_trade_id").isNull
    val tTradeCond = col("trade_type").isin("BUY_SELL", "SELL_BUY")

    tradeDF
      .groupBy(col("trade_account"), col("gpdm").alias("stock_code"))
      .agg(
        sum(when(buyCond, 1).otherwise(0)).alias("buy_count"),
        sum(when(sellCond, 1).otherwise(0)).alias("sell_count"),
        sum(when(buyCond, col("cjl")).otherwise(0)).alias("buy_quantity"),
        sum(when(sellCond, col("cjl")).otherwise(0)).alias("sell_quantity"),
        sum(when(buyCond, col("cjje")).otherwise(0)).alias("buy_amount"),
        sum(when(sellCond, col("cjje")).otherwise(0)).alias("sell_amount"),
        sum(when(tTradeCond, coalesce(col("net_profit"), lit(0))).otherwise(lit(0))).alias("intraday_t_profit"),
        sum(coalesce(col("fee"), lit(0))).alias("total_fee"),
        sum(coalesce(col("commission"), lit(0))).alias("total_commission"),
        max(col("rq")).alias("last_trade_time"),
        sum(when(unmatchedCond, 1).otherwise(0)).alias("unmatched_trade_count"),
        sum(when(unmatchedCond && buyCond, 1).otherwise(0)).alias("unmatched_buy_open_count"),
        sum(when(unmatchedCond && sellCond, 1).otherwise(0)).alias("unmatched_sell_open_count"),
        sum(when(unmatchedCond, col("cjl")).otherwise(0)).alias("unmatched_quantity"),
        sum(when(unmatchedCond, col("cjje")).otherwise(0)).alias("unmatched_amount"),
        min(when(unmatchedCond, col("rq"))).alias("first_unmatched_trade_time"),
        max(when(unmatchedCond, col("rq"))).alias("last_unmatched_trade_time"),
        sum(when(tTradeCond, 1).otherwise(0)).alias("t_trade_count"),
        sum(when(col("net_profit") > 0, 1).otherwise(0)).alias("t_success_count"),
        sum(when(col("net_profit") < 0, 1).otherwise(0)).alias("t_fail_count"),
        avg(col("net_profit")).alias("avg_t_profit"),
        max(col("net_profit")).alias("max_t_profit"),
        min(col("net_profit")).alias("min_t_profit")
      )
      .withColumn("avg_buy_price",
        when(col("buy_quantity") > 0, round(col("buy_amount") / col("buy_quantity"), 4)).otherwise(lit(0.0)))
      .withColumn("avg_sell_price",
        when(col("sell_quantity") > 0, round(col("sell_amount") / col("sell_quantity"), 4)).otherwise(lit(0.0)))
      .withColumn("unmatched_avg_price",
        when(col("unmatched_quantity") > 0, round(col("unmatched_amount") / col("unmatched_quantity"), 4)).otherwise(lit(0.0)))
      .withColumn("total_trade_cost", col("total_fee") + col("total_commission"))
  }

  def buildDailyTradeAgg(tradeDF: DataFrame): DataFrame = {
    val buyCond = col("trade_direction") === "BUY"
    val sellCond = col("trade_direction") === "SELL"
    val tTradeCond = col("trade_type").isin("BUY_SELL", "SELL_BUY")
    val profitDateCol = to_date(col("rq").cast("string"))

    tradeDF
      .withColumn("profit_date", profitDateCol)
      .filter(col("profit_date").isNotNull)
      .groupBy(col("profit_date"), col("trade_account"), col("gpdm").alias("stock_code"))
      .agg(
        count(lit(1)).alias("daily_trade_count"),
        round(sum(coalesce(col("net_profit"), lit(0))), 4).alias("daily_realized_profit"),
        round(sum(when(tTradeCond, coalesce(col("net_profit"), lit(0))).otherwise(lit(0))), 4).alias("daily_intraday_t_profit"),
        sum(when(buyCond, col("cjl")).otherwise(lit(0))).alias("daily_buy_quantity"),
        sum(when(sellCond, col("cjl")).otherwise(lit(0))).alias("daily_sell_quantity"),
        round(sum(when(buyCond, col("cjje")).otherwise(lit(0))), 4).alias("daily_buy_amount"),
        round(sum(when(sellCond, col("cjje")).otherwise(lit(0))), 4).alias("daily_sell_amount"),
        sum(when(col("previous_trade_id").isNull && buyCond, col("cjl")).otherwise(lit(0))).alias("daily_open_buy_quantity"),
        round(sum(when(col("previous_trade_id").isNull && buyCond, col("cjje")).otherwise(lit(0))), 4).alias("daily_open_buy_amount"),
        sum(
          when(buyCond, col("cjl"))
            .when(sellCond, -col("cjl"))
            .otherwise(lit(0))
        ).alias("daily_net_quantity"),
        sum(when(col("previous_trade_id").isNull, 1).otherwise(0)).alias("daily_unmatched_trade_count"),
        sum(when(tTradeCond, 1).otherwise(0)).alias("daily_t_trade_count"),
        sum(when(tTradeCond && col("net_profit") > 0, 1).otherwise(0)).alias("daily_t_success_count"),
        sum(when(tTradeCond && col("net_profit") < 0, 1).otherwise(0)).alias("daily_t_fail_count"),
        round(avg(when(tTradeCond, col("net_profit"))), 4).alias("daily_avg_t_profit"),
        round(max(when(tTradeCond, col("net_profit"))), 4).alias("daily_max_t_profit"),
        round(min(when(tTradeCond, col("net_profit"))), 4).alias("daily_min_t_profit")
      )
  }

  def buildStockReport(
      allocationDF: DataFrame,
      holdingDF: DataFrame,
      latestPriceDF: DataFrame,
      tradeDF: DataFrame): DataFrame = {

    val tradeAggDF = buildTradeAgg(tradeDF)

    val saa = allocationDF.alias("saa")
    val sh = holdingDF.alias("sh")
    val slp = latestPriceDF.alias("slp")
    val ta = tradeAggDF.alias("ta")
    val effectiveLatestPrice = coalesce(col("slp.latest_price"), col("saa.current_price"))
    val effectiveHoldingQuantity = coalesce(col("sh.quantity"), lit(0))
    val effectiveInitCostPrice = coalesce(col("saa.init_price"), col("saa.current_price"), lit(0.0))

    saa
      .join(sh,
        col("saa.trade_account") === col("sh.trade_account") &&
          col("saa.stock_code") === col("sh.stock_code"),
        "left")
      .join(slp, col("saa.stock_code") === col("slp.stock_code"), "left")
      .join(ta,
        col("saa.trade_account") === col("ta.trade_account") &&
          col("saa.stock_code") === col("ta.stock_code"),
        "left")
      .select(
        col("saa.trade_account"),
        col("saa.stock_code"),
        col("saa.stock_name"),
        effectiveHoldingQuantity.alias("holding_quantity"),
        col("saa.current_price").alias("holding_cost_price"),
        effectiveInitCostPrice.alias("init_cost_price"),
        effectiveLatestPrice.alias("latest_price"),
        col("slp.trade_time").alias("latest_price_time"),
        col("saa.total_assets"),
        col("saa.available_amount"),
        col("saa.market_value"),
        col("saa.allocation_amount"),
        col("saa.allocation_ratio"),
        round(effectiveLatestPrice - col("saa.current_price"), 4).alias("latest_vs_current_cost_price_diff"),
        round(col("saa.current_price") - effectiveInitCostPrice, 4).alias("current_vs_init_cost_price_diff"),
        round(effectiveHoldingQuantity * (effectiveLatestPrice - col("saa.current_price")), 4)
          .alias("holding_actual_profit"),
        when(col("saa.current_price") =!= 0,
          round((effectiveLatestPrice - col("saa.current_price")) / col("saa.current_price") * 100, 4)
        ).otherwise(lit(0.0)).alias("holding_actual_profit_rate"),
        round(effectiveHoldingQuantity * (effectiveLatestPrice - effectiveInitCostPrice), 4)
          .alias("init_cost_holding_profit"),
        when(effectiveInitCostPrice =!= 0,
          round((effectiveLatestPrice - effectiveInitCostPrice) / effectiveInitCostPrice * 100, 4)
        ).otherwise(lit(0.0)).alias("init_cost_holding_profit_rate"),
        round(coalesce(col("saa.current_profit"), lit(0.0)), 4).alias("allocation_current_profit"),
        round(coalesce(col("saa.profit_rate"), lit(0.0)), 4).alias("allocation_profit_rate"),
        coalesce(col("saa.total_trades"), lit(0)).alias("total_trades"),
        coalesce(col("saa.win_trades"), lit(0)).alias("win_trades"),
        coalesce(col("saa.loss_trades"), lit(0)).alias("loss_trades"),
        coalesce(col("saa.win_rate"), lit(0.0)).alias("stock_win_rate"),
        coalesce(col("ta.buy_count"), lit(0)).alias("buy_count"),
        coalesce(col("ta.sell_count"), lit(0)).alias("sell_count"),
        coalesce(col("ta.buy_quantity"), lit(0)).alias("buy_quantity"),
        coalesce(col("ta.sell_quantity"), lit(0)).alias("sell_quantity"),
        coalesce(col("ta.buy_amount"), lit(0.0)).alias("buy_amount"),
        coalesce(col("ta.sell_amount"), lit(0.0)).alias("sell_amount"),
        coalesce(col("ta.avg_buy_price"), lit(0.0)).alias("avg_buy_price"),
        coalesce(col("ta.avg_sell_price"), lit(0.0)).alias("avg_sell_price"),
        coalesce(col("ta.intraday_t_profit"), lit(0.0)).alias("intraday_t_profit"),
        coalesce(col("ta.total_fee"), lit(0.0)).alias("total_fee"),
        coalesce(col("ta.total_commission"), lit(0.0)).alias("total_commission"),
        coalesce(col("ta.total_trade_cost"), lit(0.0)).alias("total_trade_cost"),
        col("ta.last_trade_time"),
        coalesce(col("ta.unmatched_trade_count"), lit(0)).alias("unmatched_trade_count"),
        coalesce(col("ta.unmatched_buy_open_count"), lit(0)).alias("unmatched_buy_open_count"),
        coalesce(col("ta.unmatched_sell_open_count"), lit(0)).alias("unmatched_sell_open_count"),
        coalesce(col("ta.unmatched_quantity"), lit(0)).alias("unmatched_quantity"),
        coalesce(col("ta.unmatched_amount"), lit(0.0)).alias("unmatched_amount"),
        coalesce(col("ta.unmatched_avg_price"), lit(0.0)).alias("unmatched_avg_price"),
        col("ta.first_unmatched_trade_time"),
        col("ta.last_unmatched_trade_time"),
        coalesce(col("ta.t_trade_count"), lit(0)).alias("t_trade_count"),
        coalesce(col("ta.t_success_count"), lit(0)).alias("t_success_count"),
        coalesce(col("ta.t_fail_count"), lit(0)).alias("t_fail_count"),
        coalesce(col("ta.avg_t_profit"), lit(0.0)).alias("avg_t_profit"),
        coalesce(col("ta.max_t_profit"), lit(0.0)).alias("max_t_profit"),
        coalesce(col("ta.min_t_profit"), lit(0.0)).alias("min_t_profit"),
        greatest(col("saa.updated_time"), coalesce(col("slp.updated_time"), col("saa.updated_time"))).alias("report_updated_time")
      )
      .orderBy(col("holding_actual_profit").desc, col("market_value").desc)
  }

  def buildAccountSummary(stockReportDF: DataFrame): DataFrame = {
    stockReportDF
      .groupBy(col("trade_account"))
      .agg(
        max(col("total_assets")).alias("total_assets"),
        sum(col("available_amount")).alias("total_available_amount"),
        countDistinct(col("stock_code")).alias("holding_stock_count"),
        sum(col("market_value")).alias("total_market_value"),
        sum(col("allocation_amount")).alias("total_allocation_amount"),
        sum(col("holding_actual_profit")).alias("total_holding_actual_profit"),
        sum(col("init_cost_holding_profit")).alias("total_init_cost_holding_profit"),
        sum(col("intraday_t_profit")).alias("total_intraday_t_profit"),
        sum(col("total_trades")).alias("total_trades"),
        sum(col("total_fee")).alias("total_fee"),
        sum(col("total_commission")).alias("total_commission"),
        sum(col("total_trade_cost")).alias("total_trade_cost"),
        sum(col("unmatched_trade_count")).alias("unmatched_trade_count"),
        max(col("report_updated_time")).alias("report_updated_time")
      )
      .withColumn("account_profit_rate",
        when(col("total_assets") =!= 0,
          round(col("total_holding_actual_profit") / col("total_assets") * 100, 4)
        ).otherwise(lit(0.0)))
      .select(
        col("trade_account"),
        col("total_assets"),
        col("total_available_amount"),
        col("holding_stock_count"),
        col("total_market_value"),
        col("total_allocation_amount"),
        col("total_holding_actual_profit"),
        col("total_init_cost_holding_profit"),
        col("total_intraday_t_profit"),
        col("account_profit_rate"),
        col("total_trades"),
        col("total_fee"),
        col("total_commission"),
        col("total_trade_cost"),
        col("unmatched_trade_count"),
        col("report_updated_time")
      )
  }

  def buildHistoricalDailyStockReport(
      stockReportDF: DataFrame,
      latestPriceDF: DataFrame,
      tradeDF: DataFrame): DataFrame = {

    val dailyTradeAggDF = buildDailyTradeAgg(tradeDF)
    val stockDimDF = stockReportDF
      .select(
        col("trade_account"),
        col("stock_code"),
        col("stock_name"),
        col("report_updated_time")
      )
      .dropDuplicates("trade_account", "stock_code")

    val latestDimDF = latestPriceDF
      .select(
        col("stock_code"),
        col("stock_name").alias("latest_stock_name"),
        col("updated_time").alias("latest_updated_time")
      )

    val tradeWindow = Window.partitionBy("trade_account", "stock_code").orderBy("profit_date")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    dailyTradeAggDF
      .withColumn("cumulative_trade_count", sum(col("daily_trade_count")).over(tradeWindow))
      .withColumn("cumulative_realized_net_profit", round(sum(col("daily_realized_profit")).over(tradeWindow), 4))
      .alias("h")
      .join(stockDimDF.alias("s"), Seq("trade_account", "stock_code"), "left")
      .join(latestDimDF.alias("l"), Seq("stock_code"), "left")
      .withColumn("stock_name", coalesce(col("s.stock_name"), col("l.latest_stock_name"), lit("")))
      .withColumn("report_updated_time",
        greatest(col("s.report_updated_time"), coalesce(col("l.latest_updated_time"), col("s.report_updated_time"))))
      .withColumn("created_at", current_timestamp())
      .select(
        col("profit_date"),
        col("trade_account"),
        col("stock_code"),
        col("stock_name"),
        lit(null).cast("int").alias("holding_quantity"),
        lit(null).cast("decimal(15,2)").alias("holding_cost_price"),
        lit(null).cast("double").alias("init_cost_price"),
        lit(null).cast("decimal(17,4)").alias("latest_price"),
        lit(null).cast("decimal(25,2)").alias("market_value"),
        lit(null).cast("decimal(25,2)").alias("allocation_amount"),
        lit(null).cast("decimal(8,4)").alias("allocation_ratio"),
        lit(null).cast("decimal(38,4)").alias("holding_actual_profit"),
        lit(null).cast("double").alias("holding_actual_profit_rate"),
        lit(null).cast("double").alias("init_cost_holding_profit"),
        lit(null).cast("double").alias("init_cost_holding_profit_rate"),
        col("daily_realized_profit"),
        col("daily_intraday_t_profit"),
        col("daily_unmatched_trade_count").alias("unmatched_trade_count"),
        col("daily_t_trade_count").alias("t_trade_count"),
        col("daily_t_success_count").alias("t_success_count"),
        col("daily_t_fail_count").alias("t_fail_count"),
        coalesce(col("daily_avg_t_profit"), lit(0.0)).alias("avg_t_profit"),
        coalesce(col("daily_max_t_profit"), lit(0.0)).alias("max_t_profit"),
        coalesce(col("daily_min_t_profit"), lit(0.0)).alias("min_t_profit"),
        lit(null).cast("decimal(19,4)").alias("latest_vs_current_cost_price_diff"),
        lit(null).cast("double").alias("current_vs_init_cost_price_diff"),
        col("report_updated_time"),
        col("created_at"),
        col("cumulative_realized_net_profit"),
        col("cumulative_trade_count")
      )
  }

  def buildHistoricalDailyAccountSummary(historicalDailyStockReportDF: DataFrame): DataFrame = {
    val accountWindow = Window.partitionBy("trade_account").orderBy("profit_date")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    historicalDailyStockReportDF
      .groupBy(col("profit_date"), col("trade_account"))
      .agg(
        lit(null).cast("decimal(25,2)").alias("total_assets"),
        lit(null).cast("decimal(25,2)").alias("total_available_amount"),
        lit(null).cast("bigint").alias("holding_stock_count"),
        lit(null).cast("decimal(25,2)").alias("total_market_value"),
        lit(null).cast("decimal(25,2)").alias("total_allocation_amount"),
        lit(null).cast("decimal(38,4)").alias("total_holding_actual_profit"),
        lit(null).cast("decimal(38,4)").alias("total_init_cost_holding_profit"),
        round(sum(col("daily_realized_profit")), 4).alias("daily_realized_profit"),
        round(sum(col("daily_intraday_t_profit")), 4).alias("daily_intraday_t_profit"),
        sum(col("unmatched_trade_count")).cast("bigint").alias("unmatched_trade_count"),
        sum(col("cumulative_trade_count")).cast("bigint").alias("total_trades"),
        max(col("report_updated_time")).alias("report_updated_time"),
        max(col("created_at")).alias("created_at")
      )
      .withColumn("account_profit_rate", lit(null).cast("double"))
      .withColumn(
        "cumulative_realized_net_profit",
        round(sum(col("daily_realized_profit")).over(accountWindow), 4)
      )
      .select(
        col("profit_date"),
        col("trade_account"),
        col("total_assets"),
        col("total_available_amount"),
        col("holding_stock_count"),
        col("total_market_value"),
        col("total_allocation_amount"),
        col("total_holding_actual_profit"),
        col("total_init_cost_holding_profit"),
        col("account_profit_rate"),
        col("daily_realized_profit"),
        col("daily_intraday_t_profit"),
        col("cumulative_realized_net_profit"),
        col("unmatched_trade_count").cast("bigint"),
        col("total_trades").cast("bigint"),
        col("report_updated_time"),
        col("created_at")
      )
  }

  def buildDailyStockReport(stockReportDF: DataFrame, tradeDF: DataFrame, profitDate: LocalDate): DataFrame = {
    val dailyTradeAggDF = buildDailyTradeAgg(tradeDF)
      .filter(col("profit_date") === lit(java.sql.Date.valueOf(profitDate)))
      .alias("dta")
    val sr = stockReportDF.alias("sr")

    sr
      .join(
        dailyTradeAggDF,
        col("sr.trade_account") === col("dta.trade_account") &&
          col("sr.stock_code") === col("dta.stock_code"),
        "left"
      )
      .select(
        lit(java.sql.Date.valueOf(profitDate)).alias("profit_date"),
        col("sr.trade_account"),
        col("sr.stock_code"),
        col("sr.stock_name"),
        col("sr.holding_quantity"),
        col("sr.holding_cost_price"),
        col("sr.init_cost_price"),
        col("sr.latest_price"),
        col("sr.total_assets"),
        col("sr.available_amount"),
        col("sr.market_value"),
        col("sr.allocation_amount"),
        col("sr.allocation_ratio"),
        col("sr.holding_actual_profit"),
        col("sr.holding_actual_profit_rate"),
        col("sr.init_cost_holding_profit"),
        col("sr.init_cost_holding_profit_rate"),
        col("sr.total_trades"),
        round(coalesce(col("dta.daily_intraday_t_profit"), lit(0.0)), 4).alias("daily_intraday_t_profit"),
        col("sr.unmatched_trade_count"),
        coalesce(col("dta.daily_t_trade_count"), lit(0)).alias("t_trade_count"),
        coalesce(col("dta.daily_t_success_count"), lit(0)).alias("t_success_count"),
        coalesce(col("dta.daily_t_fail_count"), lit(0)).alias("t_fail_count"),
        round(coalesce(col("dta.daily_avg_t_profit"), lit(0.0)), 4).alias("avg_t_profit"),
        round(coalesce(col("dta.daily_max_t_profit"), lit(0.0)), 4).alias("max_t_profit"),
        round(coalesce(col("dta.daily_min_t_profit"), lit(0.0)), 4).alias("min_t_profit"),
        col("sr.latest_vs_current_cost_price_diff"),
        col("sr.current_vs_init_cost_price_diff"),
        col("sr.report_updated_time"),
        current_timestamp().alias("created_at")
      )
  }

  def buildDailyAccountSummary(dailyStockReportDF: DataFrame): DataFrame = {
    dailyStockReportDF
      .groupBy(col("profit_date"), col("trade_account"))
      .agg(
        max(col("total_assets")).alias("total_assets"),
        max(col("available_amount")).alias("total_available_amount"),
        countDistinct(col("stock_code")).alias("holding_stock_count"),
        sum(col("market_value")).alias("total_market_value"),
        sum(col("allocation_amount")).alias("total_allocation_amount"),
        sum(col("holding_actual_profit")).alias("total_holding_actual_profit"),
        sum(col("init_cost_holding_profit")).alias("total_init_cost_holding_profit"),
        round(sum(col("daily_intraday_t_profit")), 4).alias("daily_intraday_t_profit"),
        round(sum(col("daily_intraday_t_profit")), 4).alias("cumulative_realized_net_profit"),
        sum(col("unmatched_trade_count")).alias("unmatched_trade_count"),
        sum(col("total_trades")).alias("total_trades"),
        max(col("report_updated_time")).alias("report_updated_time"),
        max(col("created_at")).alias("created_at")
      )
      .withColumn(
        "account_profit_rate",
        when(col("total_assets") =!= 0,
          round(col("total_holding_actual_profit") / col("total_assets") * 100, 4)
        ).otherwise(lit(0.0))
      )
      .select(
        col("profit_date"),
        col("trade_account"),
        col("total_assets"),
        col("total_available_amount"),
        col("holding_stock_count"),
        col("total_market_value"),
        col("total_allocation_amount"),
        col("total_holding_actual_profit"),
        col("total_init_cost_holding_profit"),
        col("account_profit_rate"),
        col("daily_intraday_t_profit"),
        col("cumulative_realized_net_profit"),
        col("unmatched_trade_count"),
        col("total_trades"),
        col("report_updated_time"),
        col("created_at")
      )
  }

  def selectDailyStockReportOutput(dailyStockReportDF: DataFrame): DataFrame = {
    dailyStockReportDF.select(
      col("profit_date"),
      col("trade_account"),
      col("stock_code"),
      col("stock_name"),
      col("holding_quantity"),
      col("holding_cost_price"),
      col("init_cost_price"),
      col("latest_price"),
      col("market_value"),
      col("allocation_amount"),
      col("allocation_ratio"),
      col("holding_actual_profit"),
      col("holding_actual_profit_rate"),
      col("init_cost_holding_profit"),
      col("init_cost_holding_profit_rate"),
      col("daily_intraday_t_profit"),
      col("unmatched_trade_count"),
      col("t_trade_count"),
      col("t_success_count"),
      col("t_fail_count"),
      col("avg_t_profit"),
      col("max_t_profit"),
      col("min_t_profit"),
      col("latest_vs_current_cost_price_diff"),
      col("current_vs_init_cost_price_diff"),
      col("report_updated_time"),
      col("created_at")
    )
  }

  def toChineseStockReportV2(stockReportDF: DataFrame): DataFrame = {
    stockReportDF.select(
      col("trade_account").alias("trade_account"),
      col("stock_code").alias("stock_code"),
      col("stock_name").alias("stock_name"),
      col("holding_quantity").alias("holding_quantity"),
      col("holding_cost_price").alias("holding_cost_price"),
      col("init_cost_price").alias("init_cost_price"),
      col("latest_price").alias("latest_price"),
      col("latest_price_time").alias("latest_price_time"),
      col("total_assets").alias("total_assets"),
      col("available_amount").alias("available_amount"),
      col("market_value").alias("market_value"),
      col("allocation_amount").alias("allocation_amount"),
      col("allocation_ratio").alias("allocation_ratio"),
      col("latest_vs_current_cost_price_diff").alias("latest_vs_current_cost_price_diff"),
      col("current_vs_init_cost_price_diff").alias("current_vs_init_cost_price_diff"),
      col("holding_actual_profit").alias("holding_actual_profit"),
      col("holding_actual_profit_rate").alias("holding_actual_profit_rate"),
      col("init_cost_holding_profit").alias("init_cost_holding_profit"),
      col("init_cost_holding_profit_rate").alias("init_cost_holding_profit_rate"),
      col("allocation_current_profit").alias("allocation_current_profit"),
      col("allocation_profit_rate").alias("allocation_profit_rate"),
      col("total_trades").alias("total_trades"),
      col("win_trades").alias("win_trades"),
      col("loss_trades").alias("loss_trades"),
      col("stock_win_rate").alias("stock_win_rate"),
      col("buy_count").alias("buy_count"),
      col("sell_count").alias("sell_count"),
      col("buy_quantity").alias("buy_quantity"),
      col("sell_quantity").alias("sell_quantity"),
      col("buy_amount").alias("buy_amount"),
      col("sell_amount").alias("sell_amount"),
      col("avg_buy_price").alias("avg_buy_price"),
      col("avg_sell_price").alias("avg_sell_price"),
      col("intraday_t_profit").alias("intraday_t_profit"),
      col("total_fee").alias("total_fee"),
      col("total_commission").alias("total_commission"),
      col("total_trade_cost").alias("total_trade_cost"),
      col("last_trade_time").alias("last_trade_time"),
      col("unmatched_trade_count").alias("unmatched_trade_count"),
      col("unmatched_buy_open_count").alias("unmatched_buy_open_count"),
      col("unmatched_sell_open_count").alias("unmatched_sell_open_count"),
      col("unmatched_quantity").alias("unmatched_quantity"),
      col("unmatched_amount").alias("unmatched_amount"),
      col("unmatched_avg_price").alias("unmatched_avg_price"),
      col("first_unmatched_trade_time").alias("first_unmatched_trade_time"),
      col("last_unmatched_trade_time").alias("last_unmatched_trade_time"),
      col("t_trade_count").alias("t_trade_count"),
      col("intraday_t_profit").alias("t_profit_total"),
      col("t_success_count").alias("t_success_count"),
      col("t_fail_count").alias("t_fail_count"),
      col("avg_t_profit").alias("avg_t_profit"),
      col("max_t_profit").alias("max_t_profit"),
      col("min_t_profit").alias("min_t_profit"),
      col("report_updated_time").alias("report_updated_time")
    )
  }

  def toChineseAccountSummaryV2(accountSummaryDF: DataFrame): DataFrame = {
    accountSummaryDF.select(
      col("trade_account").alias("trade_account"),
      col("total_assets").alias("total_assets"),
      col("total_available_amount").alias("total_available_amount"),
      col("holding_stock_count").alias("holding_stock_count"),
      col("total_market_value").alias("total_market_value"),
      col("total_allocation_amount").alias("total_allocation_amount"),
      col("total_holding_actual_profit").alias("total_holding_actual_profit"),
      col("total_init_cost_holding_profit").alias("total_init_cost_holding_profit"),
      col("total_intraday_t_profit").alias("total_intraday_t_profit"),
      col("account_profit_rate").alias("account_profit_rate"),
      col("total_trades").alias("total_trades"),
      col("total_fee").alias("total_fee"),
      col("total_commission").alias("total_commission"),
      col("total_trade_cost").alias("total_trade_cost"),
      col("unmatched_trade_count").alias("unmatched_trade_count"),
      col("report_updated_time").alias("report_updated_time")
    )
  }

  def writeReport(
      accountSummaryDF: DataFrame,
      stockReportDF: DataFrame,
      dailyAccountSummaryDF: DataFrame,
      dailyStockReportDF: DataFrame,
      jdbcUrl: String,
      user: String,
      password: String,
      outputPath: String,
      writeTarget: String): Unit = {

    val dailyStockOutputDF = selectDailyStockReportOutput(dailyStockReportDF)

    if (writeTarget == "jdbc") {
      writeJdbc(accountSummaryDF, jdbcUrl, user, password, "public.customer_stock_report_summary")
      writeJdbc(stockReportDF, jdbcUrl, user, password, "public.customer_stock_report_detail")
      upsertJdbc(dailyAccountSummaryDF, jdbcUrl, user, password, "public.customer_stock_report_summary_daily", Seq("profit_date", "trade_account"))
      upsertJdbc(dailyStockOutputDF, jdbcUrl, user, password, "public.customer_stock_report_detail_daily", Seq("profit_date", "trade_account", "stock_code"))
    } else {
      val chineseSummaryDF = toChineseAccountSummaryV2(accountSummaryDF)
      val chineseStockDF = toChineseStockReportV2(stockReportDF)
      writeSingleCsvWithBom(chineseSummaryDF, Paths.get(outputPath, "account_summary.csv").toString)
      writePerAccountCsvWithBom(chineseStockDF, "trade_account", outputPath, "stock_detail")
      writeSingleCsvWithBom(dailyAccountSummaryDF, Paths.get(outputPath, "account_summary_daily.csv").toString)
      writePerAccountCsvWithBom(dailyStockOutputDF, "trade_account", outputPath, "stock_detail_daily")

      println(s"CSV report written to files under: $outputPath")
    }
  }

  def writeJdbc(df: DataFrame, jdbcUrl: String, user: String, password: String, table: String): Unit = {
    df.coalesce(1)
      .write
      .format("jdbc")
      .mode(SaveMode.Overwrite)
      .option("url", jdbcUrl)
      .option("dbtable", table)
      .option("user", user)
      .option("password", password)
      .option("driver", "org.postgresql.Driver")
      .option("numPartitions", "1")
      .option("batchsize", "500")
      .option("truncate", "true")
      .save()

    println(s"JDBC report written to: $table")
  }

  def upsertJdbc(df: DataFrame, jdbcUrl: String, user: String, password: String, table: String, keyColumns: Seq[String]): Unit = {
    import java.sql.{Connection, DriverManager}

    val rows = df.collect()
    if (rows.isEmpty) {
      println(s"No rows to upsert into: $table")
      return
    }

    val columns = df.schema.fieldNames
    val nonKeyColumns = columns.filterNot(keyColumns.contains)
    val placeholders = columns.map(_ => "?").mkString(", ")
    val updateClause = nonKeyColumns.map(colName => s"$colName = EXCLUDED.$colName").mkString(", ")
    val sql =
      s"""
         |INSERT INTO $table (${columns.mkString(", ")})
         |VALUES ($placeholders)
         |ON CONFLICT (${keyColumns.mkString(", ")})
         |DO UPDATE SET $updateClause
         |""".stripMargin

    Class.forName("org.postgresql.Driver")
    var connection: Connection = null

    try {
      connection = DriverManager.getConnection(jdbcUrl, user, password)
      connection.setAutoCommit(false)

      ensureDailyTables(connection)

      val pstmt = connection.prepareStatement(sql)
      try {
        rows.foreach { row =>
          columns.indices.foreach { idx =>
            pstmt.setObject(idx + 1, row.get(idx))
          }
          pstmt.addBatch()
        }
        pstmt.executeBatch()
      } finally {
        pstmt.close()
      }

      connection.commit()
      println(s"JDBC upsert written to: $table, rows=${rows.length}")
    } catch {
      case e: Exception =>
        if (connection != null) {
          try connection.rollback()
          catch { case _: Exception => }
        }
        throw e
    } finally {
      if (connection != null) {
        try connection.close()
        catch { case _: Exception => }
      }
    }
  }

  def ensureDailyTables(connection: java.sql.Connection): Unit = {
    val createSummaryDaily =
      """
        |CREATE TABLE IF NOT EXISTS public.customer_stock_report_summary_daily (
        |  profit_date date not null,
        |  trade_account text not null,
        |  total_assets numeric(25,2),
        |  total_available_amount numeric(25,2),
        |  holding_stock_count bigint,
        |  total_market_value numeric(25,2),
        |  total_allocation_amount numeric(25,2),
        |  total_holding_actual_profit numeric(38,4),
        |  total_init_cost_holding_profit numeric(38,4),
        |  account_profit_rate double precision,
        |  daily_intraday_t_profit double precision,
        |  cumulative_realized_net_profit double precision,
        |  unmatched_trade_count bigint,
        |  total_trades bigint,
        |  report_updated_time timestamp(6),
        |  created_at timestamp(6) default now(),
        |  primary key (profit_date, trade_account)
        |)
        |""".stripMargin

    val createDetailDaily =
      """
        |CREATE TABLE IF NOT EXISTS public.customer_stock_report_detail_daily (
        |  profit_date date not null,
        |  trade_account text not null,
        |  stock_code text not null,
        |  stock_name text,
        |  holding_quantity integer,
        |  holding_cost_price numeric(15,2),
        |  init_cost_price double precision,
        |  latest_price numeric(17,4),
        |  market_value numeric(25,2),
        |  allocation_amount numeric(25,2),
        |  allocation_ratio numeric(8,4),
        |  holding_actual_profit numeric(38,4),
        |  holding_actual_profit_rate double precision,
        |  init_cost_holding_profit double precision,
        |  init_cost_holding_profit_rate double precision,
        |  daily_intraday_t_profit double precision,
        |  unmatched_trade_count bigint,
        |  t_trade_count bigint,
        |  t_success_count bigint,
        |  t_fail_count bigint,
        |  avg_t_profit double precision,
        |  max_t_profit double precision,
        |  min_t_profit double precision,
        |  latest_vs_current_cost_price_diff numeric(19,4),
        |  current_vs_init_cost_price_diff double precision,
        |  report_updated_time timestamp(6),
        |  created_at timestamp(6) default now(),
        |  primary key (profit_date, trade_account, stock_code)
        |)
        |""".stripMargin

    val stmt = connection.createStatement()
    try {
      stmt.execute(createSummaryDaily)
      stmt.execute(createDetailDaily)
    } finally {
      stmt.close()
    }
  }

  def writeSingleCsvWithBom(df: DataFrame, finalCsvPath: String): Unit = {
    val finalPath = Paths.get(finalCsvPath)
    val parent = finalPath.getParent
    if (parent != null) {
      Files.createDirectories(parent)
    }

    val tempDir = Paths.get(finalCsvPath + "_spark_tmp")
    deletePathIfExists(tempDir)

    df.coalesce(1)
      .write
      .mode(SaveMode.Overwrite)
      .option("header", "true")
      .option("encoding", "UTF-8")
      .csv(tempDir.toString)

    val partFile = findSinglePartFile(tempDir)
    writeUtf8BomFile(partFile, finalPath)
    deletePathIfExists(tempDir)
  }

  def writePerAccountCsvWithBom(df: DataFrame, accountColumn: String, outputPath: String, filePrefix: String): Unit = {
    val accountRows = df.select(col(accountColumn)).distinct().collect()

    accountRows.foreach { row =>
      val account = Option(row.get(0)).map(_.toString).getOrElse("unknown")
      val sanitizedAccount = sanitizeFileName(account)
      val accountDf = df.filter(col(accountColumn) === lit(account))
      val finalCsvPath = Paths.get(outputPath, s"${filePrefix}_${sanitizedAccount}.csv").toString
      writeSingleCsvWithBom(accountDf, finalCsvPath)
    }
  }

  def sanitizeFileName(name: String): String = {
    name.replaceAll("[\\\\/:*?\"<>|\\s]+", "_")
  }

  def findSinglePartFile(dir: Path): Path = {
    val stream = Files.list(dir)
    try {
      val iterator = stream.iterator()
      var partFile: Path = null
      while (iterator.hasNext) {
        val path = iterator.next()
        val fileName = path.getFileName.toString
        if (fileName.startsWith("part-") && fileName.endsWith(".csv")) {
          partFile = path
        }
      }
      if (partFile == null) {
        throw new IllegalStateException(s"No Spark part csv file found under $dir")
      }
      partFile
    } finally {
      stream.close()
    }
  }

  def writeUtf8BomFile(source: Path, target: Path): Unit = {
    if (Files.exists(target)) {
      Files.delete(target)
    }

    val in = new BufferedInputStream(Files.newInputStream(source))
    val out = new BufferedOutputStream(Files.newOutputStream(target))
    try {
      out.write(Array[Byte](0xEF.toByte, 0xBB.toByte, 0xBF.toByte))
      val buffer = new Array[Byte](8192)
      var len = in.read(buffer)
      while (len != -1) {
        out.write(buffer, 0, len)
        len = in.read(buffer)
      }
      out.flush()
    } finally {
      out.close()
      in.close()
    }
  }

  def deletePathIfExists(path: Path): Unit = {
    if (!Files.exists(path)) {
      return
    }

    if (Files.isDirectory(path)) {
      val walk = Files.walk(path)
      try {
        val paths = walk.sorted(java.util.Comparator.reverseOrder()).iterator()
        while (paths.hasNext) {
          Files.deleteIfExists(paths.next())
        }
      } finally {
        walk.close()
      }
    } else {
      Files.deleteIfExists(path)
    }
  }
}
