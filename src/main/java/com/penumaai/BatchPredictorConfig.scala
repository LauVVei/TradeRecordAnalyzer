package com.penumaai

object BatchPredictorConfig {

  private def getString(key: String, envKey: String, defaultValue: String): String = {
    Option(System.getProperty(key))
      .orElse(Option(System.getenv(envKey)))
      .map(_.trim)
      .filter(_.nonEmpty)
      .getOrElse(defaultValue)
  }

  private def getInt(key: String, envKey: String, defaultValue: Int): Int = {
    Option(System.getProperty(key))
      .orElse(Option(System.getenv(envKey)))
      .flatMap(v => scala.util.Try(v.trim.toInt).toOption)
      .getOrElse(defaultValue)
  }

  private def getDouble(key: String, envKey: String, defaultValue: Double): Double = {
    Option(System.getProperty(key))
      .orElse(Option(System.getenv(envKey)))
      .flatMap(v => scala.util.Try(v.trim.toDouble).toOption)
      .getOrElse(defaultValue)
  }

  def getBuyServiceUrl: String =
    getString("batch.predictor.buy.service.url", "BATCH_PREDICTOR_BUY_SERVICE_URL", "http://118.244.198.5:8000")

  def getSellServiceUrl: String =
    getString("batch.predictor.sell.service.url", "BATCH_PREDICTOR_SELL_SERVICE_URL", "http://118.244.198.5:8000")

  def getBuyProbThreshold: Double =
    getDouble("batch.predictor.buy.prob.threshold", "BATCH_PREDICTOR_BUY_PROB_THRESHOLD", 0.95)

  def getSellProbThreshold: Double =
    getDouble("batch.predictor.sell.prob.threshold", "BATCH_PREDICTOR_SELL_PROB_THRESHOLD", 0.80)

  def getSeqLen: Int =
    getInt("batch.predictor.seq.len", "BATCH_PREDICTOR_SEQ_LEN", 48)

  def getBuyLabelColumn: String =
    getString("batch.predictor.buy.label.column", "BATCH_PREDICTOR_BUY_LABEL_COLUMN", "buy_target_1")

  def getSellLabelColumn: String =
    getString("batch.predictor.sell.label.column", "BATCH_PREDICTOR_SELL_LABEL_COLUMN", "sell_target_1")

  def getDefaultBatchSize: Int =
    getInt("batch.predictor.default.batch.size", "BATCH_PREDICTOR_DEFAULT_BATCH_SIZE", 50)

  def getBuyOutputFile: String =
    getString("batch.predictor.buy.output.file", "BATCH_PREDICTOR_BUY_OUTPUT_FILE", "buy_prediction_result.csv")

  def getSellOutputFile: String =
    getString("batch.predictor.sell.output.file", "BATCH_PREDICTOR_SELL_OUTPUT_FILE", "sell_prediction_result.csv")
}
