# 股票 K 线数据分析 Spark 任务 - 指标计算逻辑文档

## 1. 概述

本文档详细描述了 `StockAnalysisSpark.scala` Spark 任务中所有股票技术指标的计算逻辑。该任务基于 5 分钟 K 线数据，计算多周期（5 分钟、10 分钟、30 分钟、60 分钟、120 分钟、日周期）的技术指标。

**注意**: 代码已修复 StackOverflowError 问题，通过以下方式：
1. 修复了 `calculateConsecutiveLines` 函数的循环逻辑
2. 修复了 `calculateConsecutiveDayLines` 函数的循环逻辑
3. 添加了 `aggregateKlinesToList` 函数来正确生成聚合 K 线列表
4. 修复了 `calculatePeriodMetrics` 调用时传入的参数类型

## 2. 数据输入输出

### 2.1 输入数据格式

**输入文件**: `test.data`

**数据格式**:
```
股票代码 ` 股票名称`[{"day":"时间戳","open":"开盘价","high":"最高价","low":"最低价","close":"收盘价","volume":"成交量"},...]
```

**示例**:
```
000547` 航天发展`[{"day":"2025-09-26 14:20:00","open":"7.600","high":"7.610","low":"7.590","close":"7.600","volume":"93000"},...]
```

### 2.2 输出数据结构

输出结果与 `stock_analysis_result` 表结构完全对应，包含以下字段：
- 基本信息：id, stock_code, stock_name, trade_date, trade_time
- 5 分钟周期指标：p5_*
- 10 分钟周期指标：p10_*
- 30 分钟周期指标：p30_*
- 60 分钟周期指标：p60_*
- 120 分钟周期指标：p120_*
- 日周期指标：pday_*
- 分析指标：buy_target_*, sell_target_*, subsequent_*, *

## 3. 基础指标计算逻辑

### 3.1 K 线聚合（多周期合成）

**目的**: 将 5 分钟 K 线合成为更大周期的 K 线

**算法**:
```scala
def aggregateKlines(klines: List[KLineData], currentIndex: Int, groupSize: Int): KLineData
```

**计算逻辑**:
- **开盘价 (open)**: 组内第一根 K 线的开盘价
- **收盘价 (close)**: 组内最后一根 K 线的收盘价
- **最高价 (high)**: 组内所有 K 线最高价的最大值
- **最低价 (low)**: 组内所有 K 线最低价的最小值
- **成交量 (volume)**: 组内所有 K 线成交量的总和

**周期对应关系**:
| 周期 | groupSize | 说明 |
|------|-----------|------|
| 5 分钟 | 1 | 原始 5 分钟 K 线 |
| 10 分钟 | 2 | 2 根 5 分钟 K 线 |
| 30 分钟 | 6 | 6 根 5 分钟 K 线 |
| 60 分钟 | 12 | 12 根 5 分钟 K 线 |
| 120 分钟 | 24 | 24 根 5 分钟 K 线 |

---

### 3.2 涨跌幅 (change_rate)

**公式**:
```
change_rate = (close - open) / open × 100
```

**说明**:
- 当开盘价为 0 时，返回 0
- 结果保留 4 位小数

**代码实现**:
```scala
val changeRate = if (open.compareTo(BigDecimal.ZERO) != 0) {
  close.subtract(open).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
} else {
  BigDecimal.ZERO
}
```

---

### 3.3 振幅 (amplitude)

**公式**:
```
amplitude = (high - low) / open × 100
```

**说明**:
- 反映当日价格波动范围
- 当开盘价为 0 时，返回 0

**代码实现**:
```scala
val amplitude = if (open.compareTo(BigDecimal.ZERO) != 0) {
  high.subtract(low).divide(open, 4, BigDecimal.ROUND_HALF_UP).multiply(new BigDecimal("100"))
} else {
  BigDecimal.ZERO
}
```

---

### 3.4 上影线 (upper_shadow)

**公式**:
```
upper_shadow = high - max(open, close)
```

**说明**:
- 上影线表示价格冲高后回落的幅度
- 上影线越长，表示上方压力越大

---

### 3.5 下影线 (lower_shadow)

**公式**:
```
lower_shadow = min(open, close) - low
```

**说明**:
- 下影线表示价格下跌后反弹的幅度
- 下影线越长，表示下方支撑越强

---

### 3.6 K 线实体 (body)

**公式**:
```
body = |close - open|
```

**说明**:
- 实体长度表示多空双方博弈的激烈程度
- 实体越长，趋势越明显

---

### 3.7 量比 (volume_ratio)

**公式 (5 分钟周期)**:
```
volume_ratio = current_volume / avg(past_5_volumes)
```

**计算逻辑**:
```scala
def calculateVolumeRatio(klines: List[KLineData], currentIndex: Int): BigDecimal = {
  if (currentIndex < 5) return BigDecimal.ONE
  
  val currentVolume = klines(currentIndex).volume
  val pastVolumes = klines.slice(currentIndex - 5, currentIndex).map(_.volume)
  val avgPastVolume = pastVolumes.sum / 5
  
  if (avgPastVolume == 0) BigDecimal.ONE
  else new BigDecimal(currentVolume.toDouble / avgPastVolume).setScale(2, BigDecimal.ROUND_HALF_UP)
}
```

**公式 (日周期)**:
```
volume_ratio = current_day_volume / avg(past_5_day_volumes)
```

**说明**:
- 量比 > 1: 当前成交量放大
- 量比 < 1: 当前成交量萎缩
- 量比 = 1: 成交量与近期持平

---

## 4. 均线指标计算逻辑

### 4.1 移动平均线 (MA)

**通用公式**:
```
MA(period) = sum(close[0:period]) / period
```

**代码实现 (5 分钟周期)**:
```scala
def calculateMA(klines: List[KLineData], currentIndex: Int, period: Int): BigDecimal = {
  if (currentIndex < period - 1) return BigDecimal.ZERO
  
  val closes = klines.slice(currentIndex - period + 1, currentIndex + 1).map(_.close)
  val sum = closes.reduce(_ add _)
  sum.divide(new BigDecimal(period), 4, BigDecimal.ROUND_HALF_UP)
}
```

**代码实现 (日周期)**:
```scala
def calculateDayMA(dailyGroups: Map[String, List[KLineData]], 
                   tradeDateStr: String, 
                   tradingDays: Seq[String], 
                   period: Int): BigDecimal = {
  val currentDateIndex = tradingDays.indexOf(tradeDateStr)
  if (currentDateIndex < period - 1) return BigDecimal.ZERO
  
  val closes = tradingDays.slice(currentDateIndex - period + 1, currentDateIndex + 1).map { day =>
    dailyGroups(day).last.close
  }
  val sum = closes.reduce(_ add _)
  sum.divide(new BigDecimal(period), 4, BigDecimal.ROUND_HALF_UP)
}
```

**支持的均线周期**:
| 均线 | 周期数 | 5 分钟周期实际时长 | 日周期实际天数 |
|------|--------|-------------------|---------------|
| MA5  | 5      | 25 分钟           | 5 天          |
| MA10 | 10     | 50 分钟           | 10 天         |
| MA20 | 20     | 100 分钟          | 20 天         |
| MA30 | 30     | 150 分钟          | 30 天         |
| MA60 | 60     | 300 分钟          | 60 天         |
| MA120| 120    | 600 分钟          | 120 天        |

---

### 4.2 均线突破判断 (break_*)

**公式**:
```
break = 1,  if close > MA
break = 0,  if close <= MA
```

**代码实现**:
```scala
val break5 = if (close.compareTo(ma5) > 0) 1 else 0
val break10 = if (close.compareTo(ma10) > 0) 1 else 0
val break20 = if (close.compareTo(ma20) > 0) 1 else 0
val break30 = if (close.compareTo(ma30) > 0) 1 else 0
val break60 = if (close.compareTo(ma60) > 0) 1 else 0
val break120 = if (close.compareTo(ma120) > 0) 1 else 0
```

**说明**:
- break = 1: 收盘价站上均线，可能形成支撑
- break = 0: 收盘价在均线下，可能形成压力

---

## 5. 连续形态指标

### 5.1 连续阳线/阴线 (consecutive_yang/consecutive_yin)

**定义**:
- **阳线**: 收盘价 > 开盘价（或前一日收盘价）
- **阴线**: 收盘价 < 开盘价（或前一日收盘价）

**计算逻辑 (5 分钟周期)**:
```scala
def calculateConsecutiveLines(klines: List[KLineData], currentIndex: Int): (Int, Int) = {
  if (currentIndex < 0) return (0, 0)
  
  val currentClose = klines(currentIndex).close
  var yangCount = 0
  var yinCount = 0
  
  var i = currentIndex
  while (i >= 0) {
    val prevClose = if (i > 0) klines(i - 1).close else klines(i).open
    if (currentClose.compareTo(prevClose) > 0) {
      yangCount += 1
      yinCount = 0
    } else if (currentClose.compareTo(prevClose) < 0) {
      yinCount += 1
      yangCount = 0
    }
    i -= 1
  }
  
  (yangCount, yinCount)
}
```

**计算逻辑 (日周期)**:
```scala
def calculateConsecutiveDayLines(...): (Int, Int) = {
  // 遍历历史交易日，比较每日收盘价与开盘价
  // 阳日：close > open，阴日：close < open
}
```

**说明**:
- consecutive_yang: 连续阳线数量，表示上涨趋势的持续性
- consecutive_yin: 连续阴线数量，表示下跌趋势的持续性
- 当趋势反转时，对应计数清零

---

## 6. 高低点判断

### 6.1 低点判断 (has_low_point)

**定义**: 当前最低价低于前后各 2 个周期的最低价

**公式**:
```
has_low_point = 1,  if low < prev_low_1 AND low < prev_low_2 AND low < next_low
has_low_point = 0,  otherwise
```

**代码实现**:
```scala
def checkLowPoint(klines: List[KLineData], currentIndex: Int): (Int, Int) = {
  if (currentIndex < 2) return (0, 0)
  
  val currentLow = klines(currentIndex).low
  
  if (currentIndex >= 2 && currentIndex < klines.size - 1) {
    val prevLow1 = klines(currentIndex - 1).low
    val prevLow2 = klines(currentIndex - 2).low
    val nextLow = klines(currentIndex + 1).low
    
    if (currentLow.compareTo(prevLow1) < 0 && 
        currentLow.compareTo(prevLow2) < 0 && 
        currentLow.compareTo(nextLow) < 0) {
      return (1, 1)
    }
  }
  
  (0, 0)
}
```

**说明**:
- has_low_point = 1: 形成局部低点，可能是买入机会
- consecutive_low_point: 连续低点天数（当前实现为 1 或 0）

---

### 6.2 高点判断 (has_high_point)

**定义**: 当前最高价高于前后各 2 个周期的最高价

**公式**:
```
has_high_point = 1,  if high > prev_high_1 AND high > prev_high_2 AND high > next_high
has_high_point = 0,  otherwise
```

**代码实现**:
```scala
def checkHighPoint(klines: List[KLineData], currentIndex: Int): (Int, Int) = {
  if (currentIndex < 2) return (0, 0)
  
  val currentHigh = klines(currentIndex).high
  
  if (currentIndex >= 2 && currentIndex < klines.size - 1) {
    val prevHigh1 = klines(currentIndex - 1).high
    val prevHigh2 = klines(currentIndex - 2).high
    val nextHigh = klines(currentIndex + 1).high
    
    if (currentHigh.compareTo(prevHigh1) > 0 && 
        currentHigh.compareTo(prevHigh2) > 0 && 
        currentHigh.compareTo(nextHigh) > 0) {
      return (1, 1)
    }
  }
  
  (0, 0)
}
```

**说明**:
- has_high_point = 1: 形成局部高点，可能是卖出机会
- consecutive_high_point: 连续高点天数（当前实现为 1 或 0）

---

## 7. 神奇九转指标

### 7.1 神奇九转 (magic_nine)

**定义**: 神奇九转是一种趋势反转指标，当连续 9 个周期的收盘价都高于/低于 4 个周期前的收盘价时触发信号。

**上涨九转公式**:
```
magic_nine = 9,  if close[i] > close[i-4] for i in [current-8, current]
```

**下跌九转公式**:
```
magic_nine = -9, if close[i] < close[i-4] for i in [current-8, current]
```

**代码实现**:
```scala
def calculateMagicNine(klines: List[KLineData], currentIndex: Int): Int = {
  if (currentIndex < 8) return 0
  
  var count = 0
  
  // 检查上涨九转
  var i = currentIndex
  while (i >= currentIndex - 8) {
    if (i >= 4) {
      val currentClose = klines(i).close
      val prevClose4 = klines(i - 4).close
      if (currentClose.compareTo(prevClose4) > 0) {
        count += 1
      } else {
        count = 0
      }
    } else {
      count = 0
    }
    i -= 1
  }
  
  if (count == 9) return 9
  
  // 检查下跌九转
  count = 0
  i = currentIndex
  while (i >= currentIndex - 8) {
    if (i >= 4) {
      val currentClose = klines(i).close
      val prevClose4 = klines(i - 4).close
      if (currentClose.compareTo(prevClose4) < 0) {
        count += 1
      } else {
        count = 0
      }
    } else {
      count = 0
    }
    i -= 1
  }
  
  if (count == 9) return -9
  
  0
}
```

**说明**:
- magic_nine = 9: 上涨九转完成，可能面临顶部反转
- magic_nine = -9: 下跌九转完成，可能面临底部反转
- magic_nine = 0: 未形成九转信号

---

## 8. 涨跌停判断

### 8.1 涨停 (limit_up) / 跌停 (limit_down)

**公式**:
```
limit_up = 1,   if close >= prev_close × 1.10
limit_down = 1, if close <= prev_close × 0.90
```

**代码实现**:
```scala
val prevClose = if (currentIndex > 0) klines(currentIndex - 1).close else open
val limitUp = if (close.compareTo(prevClose.multiply(new BigDecimal("1.10"))) >= 0) 1 else 0
val limitDown = if (close.compareTo(prevClose.multiply(new BigDecimal("0.90"))) <= 0) 1 else 0
```

**说明**:
- A 股标准涨跌幅限制为 10%
- 创业板/科创板为 20%（可根据需要调整）

---

## 9. 分析指标

### 9.1 买入目标位 (buy_target_*)

**定义**: 后续最高价是否超过当前最高价一定比例

**公式**:
```
buy_target_05 = 1,  if subsequent_high >= current_high × 1.005
buy_target_1  = 1,  if subsequent_high >= current_high × 1.01
buy_target_15 = 1,  if subsequent_high >= current_high × 1.015
```

**代码实现**:
```scala
val buyTarget05 = if (subsequentHigh.compareTo(currentHigh.multiply(new BigDecimal("1.005"))) >= 0) 1 else 0
val buyTarget1 = if (subsequentHigh.compareTo(currentHigh.multiply(new BigDecimal("1.01"))) >= 0) 1 else 0
val buyTarget15 = if (subsequentHigh.compareTo(currentHigh.multiply(new BigDecimal("1.015"))) >= 0) 1 else 0
```

**说明**:
- 用于评估买入后的潜在上涨空间
- 数值越大，上涨空间越大

---

### 9.2 卖出目标位 (sell_target_*)

**定义**: 后续最低价是否低于当前最低价一定比例

**公式**:
```
sell_target_05 = 1,  if subsequent_low <= current_low × 0.995
sell_target_1  = 1,  if subsequent_low <= current_low × 0.99
sell_target_15 = 1,  if subsequent_low <= current_low × 0.985
```

**代码实现**:
```scala
val sellTarget05 = if (subsequentLow.compareTo(currentLow.multiply(new BigDecimal("0.995"))) <= 0) 1 else 0
val sellTarget1 = if (subsequentLow.compareTo(currentLow.multiply(new BigDecimal("0.99"))) <= 0) 1 else 0
val sellTarget15 = if (subsequentLow.compareTo(currentLow.multiply(new BigDecimal("0.985"))) <= 0) 1 else 0
```

**说明**:
- 用于评估卖出后的潜在下跌风险
- 数值越大，下跌风险越大

---

### 9.3 后续最高价/最低价 (subsequent_high/subsequent_low)

**定义**: 从当前时刻到当日收盘的最高价和最低价

**公式**:
```
subsequent_high = max(high[current+1:end])
subsequent_low  = min(low[current+1:end])
```

**代码实现**:
```scala
def calculateTargetsAndSubsequent(currentKline: KLineData, 
                                   allKlines: List[KLineData], 
                                   currentIndex: Int): (...) = {
  val futureKlines = allKlines.slice(currentIndex + 1, allKlines.size)
  
  if (futureKlines.isEmpty) {
    return ((0, 0, 0), (0, 0, 0), currentKline.high, currentKline.low)
  }
  
  val subsequentHigh = futureKlines.map(_.high).max
  val subsequentLow = futureKlines.map(_.low).min
  
  // ... 计算买卖目标位
}
```

**说明**:
- 用于回测和策略评估
- 帮助判断当前时刻的最优买卖决策

---

## 10. 日 K 线计算

### 10.1 日 K 线合成

**目的**: 将当日所有 5 分钟 K 线合成为日 K 线

**公式**:
```
day_open  = first_5min_open
day_close = last_5min_close
day_high  = max(all_5min_highs)
day_low   = min(all_5min_lows)
day_volume = sum(all_5min_volumes)
```

**代码实现**:
```scala
def calculateDayKline(klines: List[KLineData]): KLineData = {
  if (klines.isEmpty) return null
  
  val open = klines.head.open
  val close = klines.last.close
  val high = klines.map(_.high).max
  val low = klines.map(_.low).min
  val volume = klines.map(_.volume).sum
  
  KLineData(klines.head.tradeTime, open, high, low, close, volume)
}
```

---

## 11. 输出 ID 生成规则

### 11.1 主键 ID

**格式**:
```
id = stock_code + "_" + trade_date + "_" + trade_time
```

**示例**:
```
000547_2025-09-26_14:20:00
```

**代码实现**:
```scala
val id = s"${stockCode}_${tradeDateStr}_${timeFormat.format(currentKline.tradeTime)}"
```

---

## 12. 运行方式

### 12.1 本地运行

```bash
spark-submit \
  --class com.penumaai.StockAnalysisSpark \
  --master local[*] \
  target/leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar \
  test.data \
  output/stock_analysis_result
```

### 12.2 集群运行

```bash
spark-submit \
  --class com.penumaai.StockAnalysisSpark \
  --master yarn \
  --deploy-mode cluster \
  --executor-memory 4G \
  --executor-cores 2 \
  target/leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar \
  hdfs:///path/to/test.data \
  hdfs:///path/to/output/stock_analysis_result
```

---

## 13. 性能优化建议

1. **数据分区**: 按股票代码分区，每个股票独立计算
2. **缓存中间结果**: 对按日分组的数据进行缓存
3. **广播变量**: 将交易日历等小数据广播到各节点
4. **Kryo 序列化**: 启用 Kryo 序列化提高性能
5. **自适应查询**: 启用 Spark AQE 优化器

---

## 14. 数据质量检查

### 14.1 数据验证

- 检查 K 线时间戳是否连续
- 检查价格是否为正数
- 检查成交量是否为非负数
- 检查高低开关系：high >= low, high >= open, high >= close, low <= open, low <= close

### 14.2 异常处理

- 解析失败的数据行会被跳过并记录日志
- 除零错误会返回默认值 0
- 空数据会返回空结果列表

---

## 15. 扩展建议

1. **更多技术指标**: MACD, KDJ, RSI, BOLL 等
2. **实时计算**: 与 Flink 集成实现实时指标计算
3. **机器学习**: 基于历史数据训练预测模型
4. **回测框架**: 基于计算结果进行策略回测
5. **可视化**: 生成 K 线图和技术指标图表

---

## 16. 附录：完整指标列表

| 指标类别 | 指标名称 | 字段前缀 | 说明 |
|---------|---------|---------|------|
| 基础 K 线 | 开盘价 | p*_open | 周期开盘价 |
| 基础 K 线 | 收盘价 | p*_close | 周期收盘价 |
| 基础 K 线 | 最高价 | p*_high | 周期最高价 |
| 基础 K 线 | 最低价 | p*_low | 周期最低价 |
| 基础 K 线 | 涨跌幅 | p*_change_rate | (收盘 - 开盘)/开盘×100 |
| 基础 K 线 | 成交量 | p*_volume | 周期成交量 |
| 基础 K 线 | 量比 | p*_volume_ratio | 当前量/过去 5 周期均量 |
| 基础 K 线 | 振幅 | p*_amplitude | (最高 - 最低)/开盘×100 |
| K 线形态 | 上影线 | p*_upper_shadow | 最高 -max(开盘，收盘) |
| K 线形态 | 下影线 | p*_lower_shadow | min(开盘，收盘)-最低 |
| K 线形态 | K 线实体 | p*_body | \|收盘 - 开盘 \| |
| K 线形态 | 连续阳线 | p*_consecutive_yang | 连续阳线数量 |
| K 线形态 | 连续阴线 | p*_consecutive_yin | 连续阴线数量 |
| 均线指标 | 5 日均线 | p*_ma5 | 5 周期收盘均价 |
| 均线指标 | 10 日均线 | p*_ma10 | 10 周期收盘均价 |
| 均线指标 | 20 日均线 | p*_ma20 | 20 周期收盘均价 |
| 均线指标 | 30 日均线 | p*_ma30 | 30 周期收盘均价 |
| 均线指标 | 60 日均线 | p*_ma60 | 60 周期收盘均价 |
| 均线指标 | 120 日均线 | p*_ma120 | 120 周期收盘均价 |
| 突破判断 | 突破 5 日线 | p*_break5 | 收盘>MA5 为 1 |
| 突破判断 | 突破 10 日线 | p*_break10 | 收盘>MA10 为 1 |
| 突破判断 | 突破 20 日线 | p*_break20 | 收盘>MA20 为 1 |
| 突破判断 | 突破 30 日线 | p*_break30 | 收盘>MA30 为 1 |
| 突破判断 | 突破 60 日线 | p*_break60 | 收盘>MA60 为 1 |
| 突破判断 | 突破 120 日线 | p*_break120 | 收盘>MA120 为 1 |
| 高低点 | 出现低点 | p*_has_low_point | 局部低点为 1 |
| 高低点 | 连续低点 | p*_consecutive_low_point | 连续低点数量 |
| 高低点 | 出现高点 | p*_has_high_point | 局部高点为 1 |
| 高低点 | 连续高点 | p*_consecutive_high_point | 连续高点数量 |
| 神奇指标 | 神奇九转 | p*_magic_nine | 9/-9/0 |
| 涨跌停 | 涨停 | p*_limit_up | 涨停为 1 |
| 涨跌停 | 跌停 | p*_limit_down | 跌停为 1 |
| 分析指标 | 买入 0.5% | buy_target_05 | 后续涨超 0.5% 为 1 |
| 分析指标 | 买入 1% | buy_target_1 | 后续涨超 1% 为 1 |
| 分析指标 | 买入 1.5% | buy_target_15 | 后续涨超 1.5% 为 1 |
| 分析指标 | 卖出 0.5% | sell_target_05 | 后续跌超 0.5% 为 1 |
| 分析指标 | 卖出 1% | sell_target_1 | 后续跌超 1% 为 1 |
| 分析指标 | 卖出 1.5% | sell_target_15 | 后续跌超 1.5% 为 1 |
| 分析指标 | 后续最高 | subsequent_high | 后续最高价 |
| 分析指标 | 后续最低 | subsequent_low | 后续最低价 |

*注：p* 表示周期前缀，包括 p5, p10, p30, p60, p120, pday
