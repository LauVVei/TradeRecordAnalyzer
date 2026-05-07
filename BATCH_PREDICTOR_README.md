# 鹰序大模型 (Falcon TST) 批量预测工具

## 概述

`StockBatchPredictor` 是一个批量预测工具，用于遍历指定目录下的所有 CSV 文件，按 `gpdm`（股票代码）分组后进行批量预测。

## 功能特点

- **自动发现 CSV 文件**：递归遍历指定目录下的所有 CSV 文件
- **按股票代码分组**：根据 `gpdm` 字段将数据按股票分组
- **批量预测**：对每只股票的数据进行批量预测
- **结果导出**：将预测结果保存到 CSV 文件中
- **统计汇总**：提供处理文件的统计信息

## 编译项目

```bash
# PowerShell (设置 UTF-8 编码)
$env:JAVA_HOME='D:\windows\java\jdk\jdk-17.0.2'
$env:JAVA_TOOL_OPTIONS='-Dfile.encoding=UTF-8'
$env:_JAVA_OPTIONS='-Dfile.encoding=UTF-8'
& 'D:\windows\java\intellij20250103\program\plugins\maven\lib\maven3\bin\mvn.cmd' compile
```

## 使用方法

### 方式 1：使用批处理脚本

```bat
run_batch_predict.bat [CSV 目录] [每批数量] [输出文件]
```

**示例：**
```bat
REM 使用默认配置（当前目录，每批 120 条）
run_batch_predict.bat

REM 指定目录和批量大小
run_batch_predict.bat D:\stock_data 50

REM 完整参数
run_batch_predict.bat D:\stock_data 30 output.csv
```

### 方式 2：使用 Maven 命令

```bash
mvn exec:java -Dexec.mainClass="com.penumaai.StockBatchPredictor" \
    -Dexec.args="D:\stock_data 120 output.csv"
```

### 方式 3：在 IDE 中运行

在 IntelliJ IDEA 中配置运行参数：
- **主类**：`com.penumaai.StockBatchPredictor`
- **程序参数**：`D:\stock_data 120 output.csv`

## 参数说明

| 参数 | 默认值 | 说明 |
|------|--------|------|
| CSV 目录 | `.` | 包含 CSV 文件的目录（递归搜索） |
| 每批数量 | `120` | 每只股票的预测样本数量 |
| 输出文件 | `batch_prediction_result.csv` | 预测结果输出文件路径 |

## CSV 文件格式要求

输入文件应为 CSV 格式，包含以下字段：

- **必需字段**（支持多种列名）：
  - **股票代码**：`gpdm`、`stock_code`、`stockCode`、`code`、`证券代码 `、` 股票代码` 等
  - **时间戳**：`timestamp`、`trade_date`、`trade_time`、`datetime`、`date` 等（程序会自动检测和组合）

- **特征字段**（90 个）：
  - p5 系列：`p5_open`, `p5_close`, `p5_high`, `p5_low`, `p5_change_rate` 等
  - p10 系列：`p10_open`, `p10_close`, ...
  - p30 系列：`p30_open`, `p30_close`, ...
  - p60 系列：`p60_open`, `p60_close`, ...
  - p120 系列：`p120_open`, `p120_close`, ...
  - pday 系列：`pday_open`, `pday_close`, ...

（完整的 90 个特征列名请参考 `StockBatchPredictor.java` 中的 `FEATURE_COLUMNS` 数组）

## 输出文件格式

输出 CSV 文件包含以下字段：

| 字段名 | 说明 |
|--------|------|
| file_name | 源文件名 |
| gpdm | 股票代码 |
| trade_date | 交易日期 |
| trade_time | 交易时间 |
| timestamp | 完整时间戳 |
| prediction | 预测结果（1=买入，0=持有） |
| probability | 买入概率 |
| signal | 信号（BUY/HOLD） |

## 运行条件

1. **确保预测服务已启动**：`http://211.154.161.188:8000`
2. **检查服务健康状态**：访问 `/health` 端点应返回 `{"model_loaded": true}`

## 处理流程

```
1. 检查服务状态
   ↓
2. 查找目录下所有 CSV 文件
   ↓
3. 初始化输出文件
   ↓
4. 遍历每个文件
   ├── 读取 CSV 数据
   ├── 按 gpdm 分组
   └── 对每组数据
       ├── 检查数据量（需要至少 48 条）
       ├── 构建样本
       ├── 发送预测请求
       └── 保存结果
   ↓
5. 输出汇总统计
```

## 示例输出

```
============================================================
鹰序大模型 (Falcon TST) 批量预测
============================================================
配置:
  CSV 目录：.
  每批数量：120
  输出文件：batch_prediction_result.csv
============================================================

[步骤 1] 检查服务状态...
✓ 服务正常

[步骤 2] 查找 CSV 文件...
找到 5 个 CSV 文件

[步骤 3] 开始批量处理...
============================================================

处理文件 [1/5]: stock_data_2024.csv
  读取到 5000 行数据，共 50 只股票
  ✓ 000001: 预测 120 条，买入 45 条 (37.50%)
  ✓ 000002: 预测 120 条，买入 38 条 (31.67%)
  ...

============================================================
批量处理完成！
============================================================
汇总统计:
  处理文件数：5/5
  处理股票数：250
  总预测数：30000
  买入信号：10500
  买入比例：35.00%
  结果已保存到：batch_prediction_result.csv
============================================================
```

## 注意事项

1. **数据量要求**：每只股票至少需要 48 条历史数据才能进行预测
2. **编码问题**：Windows 系统请确保设置 `JAVA_TOOL_OPTIONS=-Dfile.encoding=UTF-8`
3. **文件排除**：自动排除包含 `prediction_result` 的文件，避免重复处理
4. **未知 gpdm**：`gpdm` 为空或无法识别的数据将被跳过

## 故障排除

### 问题 1：服务不可用
```
✗ 服务不可用，请确保 server.py 已启动
```
**解决**：确保 Falcon 预测服务已启动并可访问

### 问题 2：编码错误
```
java.nio.charset.MalformedInputException: Input length = 1
```
**解决**：设置环境变量 `JAVA_TOOL_OPTIONS=-Dfile.encoding=UTF-8`

### 问题 3：数据不足
```
跳过 XXXXXX: 数据不足 48 条 (实际：30)
```
**解决**：确保 CSV 文件中每只股票有足够的历史数据

## 相关文件

- `StockBatchPredictor.java` - 批量预测主程序
- `StockModelPredictor.java` - 单次预测核心类
- `run_batch_predict.bat` - Windows 批处理启动脚本
