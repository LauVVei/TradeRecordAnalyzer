# 股票分析指标计算逻辑文档

## 概述

本文档描述了 `StockAnalysisSpark.scala` 中所有股票技术指标的计算逻辑。

## 支持的周期

| 周期代码 | 周期名称 | K 线聚合方式 |
|---------|---------|-------------|
| `p5` | 5 分钟 | 原始 5 分钟 K 线 |
| `p10` | 10 分钟 | 2 根 5 分钟 K 线聚合 |
| `p30` | 30 分钟 | 6 根 5 分钟 K 线聚合 |
| `p60` | 60 分钟 | 12 根 5 分钟 K 线聚合 |
| `p120` | 120 分钟 | 24 根 5 分钟 K 线聚合 |
| `pday` | 日周期 | 当日所有 5 分钟 K 线聚合 |

---

## 一、基础 K 线指标

### 1.1 开盘价 (`{period}_open`)
- **计算公式**: 周期内第一根 K 线的开盘价
- **数据类型**: BigDecimal

### 1.2 收盘价 (`{period}_close`)
- **计算公式**: 周期内最后一根 K 线的收盘价
- **数据类型**: BigDecimal

### 1.3 最高价 (`{period}_high`)
- **计算公式**: 周期内所有 K 线最高价的最大值
- **公式**: `max(high)`
- **数据类型**: BigDecimal

### 1.4 最低价 (`{period}_low`)
- **计算公式**: 周期内所有 K 线最低价的最小值
- **公式**: `min(low)`
- **数据类型**: BigDecimal

### 1.5 成交量 (`{period}_volume`)
- **计算公式**: 周期内所有 K 线成交量的总和
- **公式**: `sum(volume)`
- **数据类型**: Long

---

## 二、衍生 K 线指标

### 2.1 涨跌幅 (`{period}_change_rate`)
- **含义**: 当前周期收盘价相对开盘价的涨跌幅百分比
- **计算公式**: 
  ```
  change_rate = (close - open) / open × 100
  ```
- **数据类型**: BigDecimal
- **单位**: 百分比 (%)

### 2.2 振幅 (`{period}_amplitude`)
- **含义**: 当前周期最高价与最低价的波动幅度百分比
- **计算公式**: 
  ```
  amplitude = (high - low) / open × 100
  ```
- **数据类型**: BigDecimal
- **单位**: 百分比 (%)

### 2.3 上影线 (`{period}_upper_shadow`)
- **含义**: 最高价与实体顶部的距离
- **计算公式**: 
  ```
  upper_shadow = high - max(open, close)
  ```
- **数据类型**: BigDecimal

### 2.4 下影线 (`{period}_lower_shadow`)
- **含义**: 最低价与实体底部的距离
- **计算公式**: 
  ```
  lower_shadow = min(open, close) - low
  ```
- **数据类型**: BigDecimal

### 2.5 实体 (`{period}_body`)
- **含义**: 开盘价与收盘价之间的绝对差值
- **计算公式**: 
  ```
  body = |close - open|
  ```
- **数据类型**: BigDecimal

### 2.6 量比 (`{period}_volume_ratio`)
- **含义**: 当前成交量与过去 5 个周期平均成交量的比值
- **计算公式**: 
  ```
  volume_ratio = current_volume / avg(past_5_volumes)
  ```
- **数据类型**: Int
- **说明**: 若当前索引 < 5，返回 1

### 2.7 连续阳线 (`{period}_consecutive_yang`)
- **含义**: 从当前 K 线向前连续收盘价上涨的 K 线数量
- **阳线定义**: `close > prev_close`
- **计算逻辑**: 从当前 K 线向前统计连续阳线的数量，遇到阴线则停止
- **数据类型**: Int

### 2.8 连续阴线 (`{period}_consecutive_yin`)
- **含义**: 从当前 K 线向前连续收盘价下跌的 K 线数量
- **阴线定义**: `close < prev_close`
- **计算逻辑**: 从当前 K 线向前统计连续阴线的数量，遇到阳线则停止
- **数据类型**: Int

### 2.9 涨停 (`{period}_limit_up`)
- **含义**: 当前 K 线是否达到涨停（涨幅≥10%）
- **计算公式**: 
  ```
  limit_up = 1, if close >= prev_close × 1.10
  limit_up = 0, otherwise
  ```
- **数据类型**: Int (0 或 1)

### 2.10 跌停 (`{period}_limit_down`)
- **含义**: 当前 K 线是否达到跌停（跌幅≥10%）
- **计算公式**: 
  ```
  limit_down = 1, if close <= prev_close × 0.90
  limit_down = 0, otherwise
  ```
- **数据类型**: Int (0 或 1)

---

## 三、均线指标

### 3.1 移动平均线 (`{period}_ma{N}`)
- **含义**: 过去 N 个周期收盘价的简单移动平均
- **支持周期**: ma5, ma10, ma20, ma30, ma60, ma120
- **计算公式**: 
  ```
  ma_N = sum(close[N]) / N
  ```
- **数据类型**: BigDecimal
- **精度**: 保留 4 位小数

### 3.2 突破判断 (`{period}_break{N}`)
- **含义**: 当前收盘价是否突破 N 周期均线
- **支持周期**: break5, break10, break20, break30, break60, break120
- **计算公式**: 
  ```
  break_N = 1, if close > ma_N
  break_N = 0, otherwise
  ```
- **数据类型**: Int (0 或 1)

---

## 四、高低点指标

### 4.1 出现低点 (`{period}_has_low_point`)
- **含义**: 当前 K 线是否为局部低点（前后各 2 根 K 线中的最低点）
- **判断条件**: 
  ```
  low < low[-1] AND low < low[-2] AND low < low[+1]
  ```
- **数据类型**: Int (1=是低点，0=不是)

### 4.2 连续低点 (`{period}_consecutive_low_point`)
- **含义**: 连续出现低点的次数
- **当前实现**: 与 `has_low_point` 相同，检测到低点时返回 1
- **数据类型**: Int

### 4.3 出现高点 (`{period}_has_high_point`)
- **含义**: 当前 K 线是否为局部高点（前后各 2 根 K 线中的最高点）
- **判断条件**: 
  ```
  high > high[-1] AND high > high[-2] AND high > high[+1]
  ```
- **数据类型**: Int (1=是高点，0=不是)

### 4.4 连续高点 (`{period}_consecutive_high_point`)
- **含义**: 连续出现高点的次数
- **当前实现**: 与 `has_high_point` 相同，检测到高点时返回 1
- **数据类型**: Int

---

## 五、神奇九转指标

### 5.1 神奇九转 (`{period}_magic_nine`)
- **含义**: 九转序列指标，用于判断趋势衰竭
- **数据结构**: Int，取值范围 [-9, 0, 9]

#### 计算逻辑

**上升九转 (返回 9)**:
```
条件：连续 9 个周期，每个周期的收盘价都高于 4 个周期前的收盘价
即：close[i] > close[i-4] 对于 i = current 到 current-8
```

**下降九转 (返回 -9)**:
```
条件：连续 9 个周期，每个周期的收盘价都低于 4 个周期前的收盘价
即：close[i] < close[i-4] 对于 i = current 到 current-8
```

**不满足条件**: 返回 0

- **数据类型**: Int
  - `9`: 上升九转完成
  - `-9`: 下降九转完成
  - `0`: 未形成九转

---

## 六、买卖目标位指标

### 6.1 买入目标位 (`buy_target_{N}`)
- **含义**: 未来 K 线最高价是否达到当前最高价的 N% 涨幅
- **支持周期**: buy_target_05 (0.5%), buy_target_1 (1%), buy_target_15 (1.5%)

#### 计算公式
```
buy_target_05 = 1, if subsequent_high >= current_high × 1.005
buy_target_05 = 0, otherwise

buy_target_1  = 1, if subsequent_high >= current_high × 1.01
buy_target_1  = 0, otherwise

buy_target_15 = 1, if subsequent_high >= current_high × 1.015
buy_target_15 = 0, otherwise
```

- **数据类型**: Int (0 或 1)
- **subsequent_high**: 当前 K 线之后所有 K 线的最高价

### 6.2 卖出目标位 (`sell_target_{N}`)
- **含义**: 未来 K 线最低价是否达到当前最低价的 N% 跌幅
- **支持周期**: sell_target_05 (0.5%), sell_target_1 (1%), sell_target_15 (1.5%)

#### 计算公式
```
sell_target_05 = 1, if subsequent_low <= current_low × 0.995
sell_target_05 = 0, otherwise

sell_target_1  = 1, if subsequent_low <= current_low × 0.99
sell_target_1  = 0, otherwise

sell_target_15 = 1, if subsequent_low <= current_low × 0.985
sell_target_15 = 0, otherwise
```

- **数据类型**: Int (0 或 1)
- **subsequent_low**: 当前 K 线之后所有 K 线的最低价

---

## 七、后续价格指标

### 7.1 后续最高价 (`subsequent_high`)
- **含义**: 当前 K 线之后所有 K 线的最高价
- **计算公式**: `max(future_klines.high)`
- **数据类型**: BigDecimal

### 7.2 后续最低价 (`subsequent_low`)
- **含义**: 当前 K 线之后所有 K 线的最低价
- **计算公式**: `min(future_klines.low)`
- **数据类型**: BigDecimal

---

## 八、指标字段命名规则

### 8.1 周期前缀
```
{period}_{indicator_name}
```

| 前缀 | 周期 |
|------|------|
| `p5_` | 5 分钟 |
| `p10_` | 10 分钟 |
| `p30_` | 30 分钟 |
| `p60_` | 60 分钟 |
| `p120_` | 120 分钟 |
| `pday_` | 日周期 |

### 8.2 完整字段列表

每个周期都包含以下指标（共 32 个）:
```
{prefix}_open, {prefix}_close, {prefix}_high, {prefix}_low
{prefix}_change_rate, {prefix}_volume, {prefix}_volume_ratio, {prefix}_amplitude
{prefix}_upper_shadow, {prefix}_lower_shadow, {prefix}_body
{prefix}_consecutive_yang, {prefix}_consecutive_yin
{prefix}_ma5, {prefix}_break5
{prefix}_ma10, {prefix}_break10
{prefix}_ma20, {prefix}_break20
{prefix}_ma30, {prefix}_break30
{prefix}_ma60, {prefix}_break60
{prefix}_ma120, {prefix}_break120
{prefix}_has_low_point, {prefix}_consecutive_low_point
{prefix}_has_high_point, {prefix}_consecutive_high_point
{prefix}_magic_nine
{prefix}_limit_up, {prefix}_limit_down
```

### 8.3 买卖目标位字段 (6 个)
```
buy_target_05, buy_target_1, buy_target_15
sell_target_05, sell_target_1, sell_target_15
```

### 8.4 后续价格字段 (2 个)
```
subsequent_high, subsequent_low
```

---

## 九、总指标数量统计

| 类别 | 数量 | 说明 |
|------|------|------|
| 周期指标 | 192 | 6 个周期 × 32 个指标 |
| 买卖目标位 | 6 | 3 个买入 + 3 个卖出 |
| 后续价格 | 2 | 后续最高/最低价 |
| **总计** | **200** | 所有输出指标 |

---

## 十、数据精度说明

| 指标类型 | 精度 |
|---------|------|
| 价格类 (open/close/high/low) | 原始精度 (BigDecimal) |
| 涨跌幅/振幅 | 4 位小数 (BigDecimal) |
| 均线 | 4 位小数 (BigDecimal) |
| 成交量 | Long (整数) |
| 量比 | Int (整数) |
| 布尔判断 (break/limit/has_point) | Int (0 或 1) |
| 计数类 (consecutive/magic_nine) | Int |
| 买卖目标位 | Int (0 或 1) |

---

## 十一、特殊处理说明

### 11.1 数据不足时的处理
- **均线计算**: 当历史数据不足 N 个周期时，返回 0
- **高低点判断**: 当索引 < 2 或 >= size-1 时，返回 (0, 0)
- **神奇九转**: 当索引 < 8 时，返回 0
- **量比**: 当索引 < 5 时，返回 1

### 11.2 除零保护
- **涨跌幅**: 当 open = 0 时，返回 0
- **振幅**: 当 open = 0 时，返回 0
- **量比**: 当平均成交量 = 0 时，返回 1

### 11.3 日周期特殊处理
- **成交量比**: 日周期的 volume_ratio 固定为 1
- **均线计算**: 使用交易日序列而非 K 线索引

---

## 十二、示例数据

### 12.1 单条记录示例
```
id: 000001_2024-01-01_09:35:00
stockCode: 000001
stockName: 平安银行
tradeDate: 2024-01-01
tradeTime: 09:35:00

--- 5 分钟指标 ---
p5_open: 10.50
p5_close: 10.55
p5_high: 10.58
p5_low: 10.48
p5_change_rate: 0.4762
p5_volume: 1000000
p5_volume_ratio: 1.2
p5_amplitude: 0.9524
p5_upper_shadow: 0.03
p5_lower_shadow: 0.02
p5_body: 0.05
p5_consecutive_yang: 3
p5_consecutive_yin: 0
p5_ma5: 10.52
p5_break5: 1
...

--- 买卖目标位 ---
buy_target_05: 1
buy_target_1: 0
buy_target_15: 0
sell_target_05: 0
sell_target_1: 0
sell_target_15: 0
```

---

## 十三、配置文件说明

### 13.1 输出字段配置 (`output_fields.conf`)
```
# 股票分析输出字段配置
# 每行一个字段名，# 开头的为注释

# 5 分钟周期
p5_open
p5_close
p5_high
p5_low
p5_change_rate
...

# 买卖目标位
buy_target_05
buy_target_1
sell_target_05
sell_target_1
```

### 13.2 标签列配置
```
# 配置实际标签列名，用于模型训练
label_column=buy_target_1
```

---

## 附录：指标计算公式速查表

| 指标 | 公式 |
|------|------|
| 涨跌幅 | `(close - open) / open × 100` |
| 振幅 | `(high - low) / open × 100` |
| 上影线 | `high - max(open, close)` |
| 下影线 | `min(open, close) - low` |
| 实体 | `\|close - open\|` |
| 量比 | `current_volume / avg(past_5_volumes)` |
| MA_N | `sum(close[N]) / N` |
| 突破 N | `close > ma_N ? 1 : 0` |
| 涨停 | `close >= prev_close × 1.10 ? 1 : 0` |
| 跌停 | `close <= prev_close × 0.90 ? 1 : 0` |
| 买入目标 N% | `subsequent_high >= current_high × (1+N%) ? 1 : 0` |
| 卖出目标 N% | `subsequent_low <= current_low × (1-N%) ? 1 : 0` |
