# Falcon TST 数据处理程序

## 概述

本程序将股票分析数据转换为适合 **Falcon TST (Time Series Transformer)** 模型训练的格式。

## 输出数据格式

### 输出字段说明

| 字段名 | 类型 | 说明 |
|--------|------|------|
| stock_code | String | 股票代码 |
| stock_name | String | 股票名称 |
| trade_date | String | 交易日期 |
| trade_time | String | 交易时间 |
| timestamp | Timestamp | 统一时间戳 |
| features | Array[String] | 归一化特征序列 (JSON 数组，包含 lookback 步) |
| features_original | Array[String] | 原始特征序列 (JSON 数组) |
| targets | Array[Double] | 目标值向量 [buy_05, buy_1, buy_15, sell_05, sell_1, sell_15] |
| buy_target_05 | Double | 买入后当日涨幅是否超过 0.5% (1=是，0=否) |
| buy_target_1 | Double | 买入后当日涨幅是否超过 1% (1=是，0=否) |
| buy_target_15 | Double | 买入后当日涨幅是否超过 1.5% (1=是，0=否) |
| sell_target_05 | Double | 卖出后当日跌幅是否超过 0.5% (1=是，0=否) |
| sell_target_1 | Double | 卖出后当日跌幅是否超过 1% (1=是，0=否) |
| sell_target_15 | Double | 卖出后当日跌幅是否超过 1.5% (1=是，0=否) |

### 特征列表 (70 维) - 针对日内交易优化

**设计原则：** 优先短周期指标，捕捉即时买卖点，降低交易成本

**p5 5 分钟周期 - 核心特征 (37 个)**
- 用于捕捉即时买卖信号，最敏感的短周期指标
- K 线：open, close, high, low, change_rate, volume, volume_ratio, amplitude, upper_shadow, lower_shadow, body
- 形态：consecutive_yang, consecutive_yin, has_low_point, has_high_point, magic_nine, limit_up, limit_down
- 均线：ma5, ma10, ma20, ma30, ma60, ma120
- 突破：break5, break10, break20, break30, break60, break120

**p10 10 分钟周期 - 短期趋势确认 (15 个)**
- 用于确认短期趋势方向，避免假突破
- K 线：open, close, high, low, change_rate, volume, volume_ratio, amplitude, body
- 均线：ma5, ma10, ma20
- 突破：break5, break10, break20

**p30 30 分钟周期 - 中期趋势参考 (10 个)**
- 用于判断中期趋势，避免逆势交易
- K 线：open, close, high, low, change_rate, volume, volume_ratio
- 均线：ma5, ma10, ma20

**pday 日线 - 大趋势背景 (8 个)**
- 用于判断当日大趋势方向，少量使用避免滞后
- K 线：open, close, high, low, change_rate, volume
- 均线：ma5, ma20

## 使用方法

### 方式一：使用 PowerShell 脚本 (推荐)

```powershell
# 基本用法 (使用默认参数)
.\run_falcon_data_proc.ps1

# 指定输入输出路径和 lookback 步数
.\run_falcon_data_proc.ps1 `
    ".\stock_analysis_result.csv" `
    ".\output\falcon_tst_data" `
    "20"
```

### 方式二：使用 spark-submit 直接运行

```bash
# 先构建项目
mvn clean package -DskipTests

# 运行数据处理
spark-submit \
    --class com.penumaai.StockIndexFalconDataProc \
    --master local[*] \
    --driver-memory 4g \
    --executor-memory 2g \
    target/leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar \
    data/stock_analysis_result.csv \
    output/falcon_tst_training_data \
    20
```

### 参数说明

| 参数 | 默认值 | 说明 |
|------|--------|------|
| input_path | stock_analysis_result.csv | 输入 CSV 文件路径 |
| output_path | output/falcon_tst_training_data | 输出目录路径 |
| lookback_steps | 20 | 历史时间步数 (lookback window 大小) |

## Falcon TST 模型输入格式

处理后的数据可以直接用于 Falcon TST 模型训练，数据格式如下:

```json
{
    "stock_code": "300251",
    "timestamp": "2025-10-23 15:00:00",
    "features": [
        {"p5_open": 0.12, "p5_close": 0.15, ...},
        {"p5_open": 0.11, "p5_close": 0.14, ...},
        ...
    ],
    "targets": [0.05, 0.12, 0.18, -0.03, -0.08, -0.15],
    "buy_target_05": 0.05,
    "buy_target_1": 0.12,
    "buy_target_15": 0.18,
    "sell_target_05": -0.03,
    "sell_target_1": -0.08,
    "sell_target_15": -0.15
}
```

## 数据处理流程

```
1. 数据清洗
   ├── 过滤空值
   ├── 过滤无效目标值
   └── 转换时间格式

2. 特征归一化
   ├── 计算全局统计信息 (min/max)
   └── Min-Max 归一化

3. 时间窗口处理
   ├── 按股票分组
   ├── 按时间排序
   └── 创建 lookback window

4. 输出格式化
   ├── 创建特征序列
   ├── 创建目标向量
   └── 输出 CSV/Parquet
```

## 输出示例

```
+----------+----------+------------+------------+-------------------+--------------------+--------------------+
|stock_code|stock_name|trade_date  |trade_time  |timestamp          |features            |targets             |
+----------+----------+------------+------------+-------------------+--------------------+--------------------+
|300251    |光线传媒   |23/10/2025  |15:00:00    |2025-10-23 15:00:00|[{"p5_open":0.12...}|[0.05, 0.12, ...] |
+----------+----------+------------+------------+-------------------+--------------------+--------------------+
```

## 依赖

- Spark 3.5.7
- Scala 2.12.18
- JDK 8+

## 注意事项

1. **内存配置**: 处理大数据集时，请根据需要调整 `--driver-memory` 和 `--executor-memory`
2. **Lookback Window**: 较大的 lookback_steps 会消耗更多内存，但能提供更长的历史上下文
3. **数据质量**: 确保输入数据中的目标值字段有效，否则会被过滤掉
4. **时间格式**: 输入数据的时间格式应为 `dd/MM/yyyy HH:mm:ss`
