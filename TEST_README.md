# 股票分析指标测试程序使用说明

## 概述

`StockAnalysisSparkTest.scala` 是一个用于验证 `StockAnalysisSpark.scala` 生成的所有指标值是否正确的 Spark 测试程序。

## 功能特点

- ✅ 验证所有周期指标 (p5/p10/p30/p60/p120/pday)
- ✅ 验证所有买卖目标位指标 (buy_target/sell_target)
- ✅ 逐条记录对比计算值与结果值
- ✅ 生成详细的测试报告
- ✅ 输出失败详情到 CSV 文件
- ✅ 按指标统计失败率

## 编译

```bash
# 使用 Maven 编译
mvn clean package

# 或使用 sbt 编译
sbt compile
```

## 运行方式

### 方式一：直接运行

```bash
# 基本用法
StockAnalysisSparkTest <输入文件> <结果文件路径>

# 示例
StockAnalysisSparkTest test.data output/stock_analysis_result
```

### 方式二：使用 spark-submit

```bash
spark-submit \
  --class com.penumaai.StockAnalysisSparkTest \
  --master local[*] \
  target/stock-analysis-1.0-SNAPSHOT.jar \
  test.data \
  output/stock_analysis_result
```

### 方式三：在 IDE 中运行

在 IntelliJ IDEA 中：
1. 右键点击 `StockAnalysisSparkTest.scala`
2. 选择 "Run 'StockAnalysisSparkTest'"
3. 在运行配置中添加程序参数：`test.data output/stock_analysis_result`

## 测试流程

### 步骤 1: 运行主程序生成结果

```bash
# 先运行 StockAnalysisSpark 生成结果
StockAnalysisSpark test.data output/stock_analysis_result
```

### 步骤 2: 运行测试程序验证结果

```bash
# 运行测试程序验证指标
StockAnalysisSparkTest test.data output/stock_analysis_result
```

## 输出说明

### 控制台输出

```
================================================================================
股票分析指标验证测试程序
================================================================================
输入文件：test.data
结果文件：output/stock_analysis_result
================================================================================

[步骤 1] 读取原始数据...
成功读取 61 只股票数据

[步骤 2] 读取结果文件...
成功读取 307979 条结果记录

[步骤 3] 执行指标验证测试...
================================================================================

测试股票：002769 (通宇通讯)
K 线数量：5049

  测试日期 [1/10]: 2025-11-25
    测试结果：通过=480, 失败=0
  测试日期 [2/10]: 2025-11-26
    测试结果：通过=480, 失败=0
  ...

================================================================================
测试报告
================================================================================
总测试数：150000
通过测试：149998
失败测试：2
通过率：99.9987%

--------------------------------------------------------------------------------
失败的测试详情 (前 50 条):
--------------------------------------------------------------------------------
  股票：002769, 日期：2025-11-25 09:35:00
  指标：p5_ma30
  期望值：10.5234
  实际值：10.5235
  错误：期望值=10.5234, 实际值=10.5235

...

失败详情已保存到：output/stock_analysis_result_test_failed.csv

--------------------------------------------------------------------------------
各指标测试结果统计:
--------------------------------------------------------------------------------
指标名                                总数     通过     失败      通过率
--------------------------------------------------------------------------------
p5_ma30                               5000     4999        1     99.98%
p5_ma60                               5000     4999        1     99.98%
...

================================================================================
✗ 发现 2 个指标计算错误，请检查失败详情。
================================================================================
```

### 失败详情文件

`output/stock_analysis_result_test_failed.csv` 包含所有失败的测试详情：

```csv
stockCode,tradeDate,tradeTime,indicatorName,expectedValue,actualValue,errorMessage
002769,2025-11-25,09:35:00,p5_ma30,10.5234,10.5235，期望值=10.5234, 实际值=10.5235
```

## 验证的指标列表

### 5 分钟周期指标 (p5_*)
- 基础指标：open, close, high, low, volume
- 衍生指标：change_rate, amplitude, upper_shadow, lower_shadow, body
- 量比指标：volume_ratio
- K 线形态：consecutive_yang, consecutive_yin
- 均线指标：ma5, ma10, ma20, ma30, ma60, ma120
- 突破判断：break5, break10, break20
- 高低点：has_low_point, has_high_point
- 神奇九转：magic_nine
- 涨跌停：limit_up, limit_down

### 10 分钟周期指标 (p10_*)
同上（通过 2 根 5 分钟 K 线聚合）

### 30 分钟周期指标 (p30_*)
同上（通过 6 根 5 分钟 K 线聚合）

### 日周期指标 (pday_*)
- 基础指标：open, close, high, low, volume

### 买卖目标位
- buy_target_05, buy_target_1, buy_target_15
- sell_target_05, sell_target_1, sell_target_15

## 容差设置

由于浮点数精度问题，部分指标比较时使用了容差：

| 指标类型 | 容差 |
|---------|------|
| 涨跌幅/振幅 | 0.01 |
| 均线指标 | 0.01 |
| 其他 BigDecimal | 精确匹配 |
| Int/Long | 精确匹配 |

## 常见问题

### Q1: 为什么有些指标会有微小差异？
A: 由于 BigDecimal 的四舍五入和计算顺序不同，可能导致小数点后 4 位的微小差异。这是正常现象，测试程序已设置容差。

### Q2: 如何查看某个指标的详细计算过程？
A: 在测试代码中找到对应的验证方法（如 `verifyPeriodIndicators`），查看计算逻辑。

### Q3: 测试通过率低怎么办？
A: 
1. 查看失败详情文件 `output/stock_analysis_result_test_failed.csv`
2. 分析失败集中的指标类型
3. 对比 `StockAnalysisSpark.scala` 和 `StockAnalysisSparkTest.scala` 中的计算逻辑
4. 检查是否有边界条件处理不一致

### Q4: 如何添加新的指标验证？
A: 在 `verifyPeriodIndicators` 方法中添加新的 `compareValue` 调用：

```scala
// 示例：添加新指标验证
results += compareValue(
  stockCode, tradeDateStr, tradeTimeStr,
  "新指标名", 期望值计算方法, 
  getXXXValue(resultRow, "新指标名")
)
```

## 性能优化建议

对于大数据量测试：

1. **增加 Spark 并行度**
   ```bash
   spark-submit \
     --conf spark.default.parallelism=8 \
     --conf spark.sql.shuffle.partitions=200 \
     ...
   ```

2. **减少验证的指标数量**
   修改 `verifyDailyIndicators` 方法，只验证关心的指标

3. **抽样测试**
   只测试部分日期或部分股票

## 文件结构

```
src/main/java/com/penumaai/
├── StockAnalysisSpark.scala          # 主程序（被测试）
├── StockAnalysisSparkTest.scala      # 测试程序
└── ...

output/
├── stock_analysis_result/            # 主程序输出结果
└── stock_analysis_result_test_failed.csv  # 测试失败详情
```

## 相关文档

- [STOCK_INDICATORS_DOCUMENTATION.md](./STOCK_INDICATORS_DOCUMENTATION.md) - 指标计算逻辑文档
- [StockAnalysisSpark.scala](./src/main/java/com/penumaai/StockAnalysisSpark.scala) - 主程序源码
- [StockAnalysisSparkTest.scala](./src/main/java/com/penumaai/StockAnalysisSparkTest.scala) - 测试程序源码
