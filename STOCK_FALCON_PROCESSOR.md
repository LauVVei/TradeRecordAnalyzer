# 股票指数数据处理 - Falcon TST 模型训练数据生成

## 已创建文件

### 1. 主程序
- **`src/main/java/com/penumaai/StockIndexFalconDataProc.scala`** - Spark 数据处理主程序

### 2. 运行脚本
- **`run_falcon_data_proc.bat`** - Windows 批处理版本
- **`run_falcon_data_proc.ps1`** - Windows PowerShell 版本

### 3. 文档
- **`FALCON_DATA_PROC_README.md`** - 详细使用说明文档

---

## 快速开始

### 方式 1: 使用批处理脚本

```batch
cd D:\windows\java\intellij20250103\project\lenganOffline

REM 使用默认参数运行
run_falcon_data_proc.bat

REM 或指定参数
run_falcon_data_proc.bat stock_analysis_result.csv output/falcon_data 20
```

### 方式 2: 使用 PowerShell 脚本

```powershell
cd D:\windows\java\intellij20250103\project\lenganOffline

# 使用默认参数运行
.\run_falcon_data_proc.ps1

# 或指定参数
.\run_falcon_data_proc.ps1 stock_analysis_result.csv output/falcon_data 20
```

### 方式 3: 使用 spark-submit 直接运行

```batch
spark-submit ^
    --class com.penumaai.StockIndexFalconDataProc ^
    --master local[*] ^
    --driver-memory 4g ^
    --executor-memory 2g ^
    target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar ^
    stock_analysis_result.csv ^
    output\falcon_tst_training_data ^
    20
```

---

## 输出数据说明

### 6 个预测目标值

| 字段名 | 说明 | 类型 |
|--------|------|------|
| `buy_target_05` | 买入后当日内涨幅是否超过 0.5% | 二分类 (0/1) |
| `buy_target_1` | 买入后当日内涨幅是否超过 1% | 二分类 (0/1) |
| `buy_target_15` | 买入后当日内涨幅是否超过 1.5% | 二分类 (0/1) |
| `sell_target_05` | 卖出后当日内跌幅是否超过 0.5% | 二分类 (0/1) |
| `sell_target_1` | 卖出后当日内跌幅是否超过 1% | 二分类 (0/1) |
| `sell_target_15` | 卖出后当日内跌幅是否超过 1.5% | 二分类 (0/1) |

**说明：**
- `1` 表示超过指定阈值
- `0` 表示未超过指定阈值

### 特征向量 (70 维) - 针对日内交易优化

**设计原则：** 优先短周期指标，捕捉即时买卖点，降低交易成本

程序从原始数据中提取以下特征并进行归一化处理：

| 周期 | 特征数 | 用途 |
|------|--------|------|
| **p5 (5 分钟)** | 37 | 核心周期，捕捉即时买卖点 |
| **p10 (10 分钟)** | 15 | 短期趋势确认，避免假突破 |
| **p30 (30 分钟)** | 10 | 中期趋势参考，避免逆势交易 |
| **pday (日线)** | 8 | 大趋势背景，少量使用避免滞后 |
| **总计** | **70** | |

### 输出格式示例

```csv
stock_code,stock_name,trade_date,trade_time,timestamp,features,targets,buy_target_05,buy_target_1,buy_target_15,sell_target_05,sell_target_1,sell_target_15
300251，光线传媒，23/10/2025,15:00:00,2025-10-23 15:00:00,"[{""p5_open"":0.12,...},{""p5_open"":0.11,...},...]","[0.05,0.12,0.18,-0.03,-0.08,-0.15]",0.05,0.12,0.18,-0.03,-0.08,-0.15
```

其中 `features` 字段是一个 JSON 数组，包含 lookback window 大小的历史特征序列。

---

## Falcon TST 模型训练数据格式

处理后的数据符合 Falcon TST (Time Series Transformer) 模型的输入要求：

- **输入序列**: `features` - 形状为 `(lookback_steps, num_features)` 的时间序列
- **输出目标**: `targets` - 形状为 `(6,)` 的向量，包含 6 个预测值

### 适用于以下预测任务：

1. **买入机会检测** (涨幅超过 0.5%/1%/1.5%)
2. **卖出机会检测** (跌幅超过 0.5%/1%/1.5%)
3. **多阈值分类预测** (3 个级别的涨跌概率)

---

## 配置参数

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `input_path` | `stock_analysis_result.csv` | 输入 CSV 文件路径 |
| `output_path` | `output/falcon_tst_training_data` | 输出目录 |
| `lookback_steps` | `20` | 历史时间步数 (lookback window 大小) |
| `driver_memory` | `4g` | Spark Driver 内存 |
| `executor_memory` | `2g` | Spark Executor 内存 |

---

## 依赖环境

- **JDK**: 8+
- **Spark**: 3.5.7
- **Scala**: 2.12.18
- **Maven**: 用于构建项目 (如需要重新编译)

---

## 构建项目 (如需要)

```batch
mvn clean package -DskipTests
```

构建后的 JAR 文件位于：
- `target\leiganOffline-1.0-SNAPSHOT.jar` - 不含依赖
- `target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar` - 包含所有依赖

---

## 输出示例

运行成功后，输出目录将包含：

```
output/falcon_tst_training_data/
├── part-00000-xxxxx.csv
├── part-00001-xxxxx.csv
└── _SUCCESS
```

可以使用以下方式查看结果：

```batch
# 查看前 10 行
head -10 output\falcon_tst_training_data\part-*.csv
```

---

## 故障排除

### 1. Spark 未找到
确保已安装 Apache Spark 并配置 `SPARK_HOME` 和 `PATH`：
```batch
set SPARK_HOME=C:\path\to\spark
set PATH=%SPARK_HOME%\bin;%PATH%
```

### 2. 内存不足
增加 Driver 和 Executor 内存：
```batch
--driver-memory 8g --executor-memory 4g
```

### 3. 数据过滤过多
检查输入数据中的目标值字段是否有效，空值会被过滤。
