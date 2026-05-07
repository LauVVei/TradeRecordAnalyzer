# 完整修复说明

## 已修复的问题

### 1. AMBIGUOUS_REFERENCE 错误
**问题：** `features` 列引用歧义
**修复：** 使用临时列名 `features_list`，然后删除原始列后重命名

### 2. 时间格式解析错误
**问题：** 无法解析 `22/1/2026`（单数字月份）
**修复：** 
- 设置 `spark.sql.legacy.timeParserPolicy=LEGACY`
- 使用 `unix_timestamp` + `from_unixtime` 解析

### 3. CSV 不支持 ARRAY 类型
**问题：** CSV 数据源不支持 `ARRAY<STRING>` 类型
**修复：** 使用 `to_json()` 将数组转换为 JSON 字符串

---

## 最终代码逻辑

### extractAndNormalizeFeatures
```scala
// 创建 STRING 类型的 JSON 特征列
.withColumn("features_original", to_json(originalFeatureStruct))  // STRING
.withColumn("features", to_json(normalizedFeatureStruct))         // STRING
```

### createLookbackWindow
```scala
// 收集 STRING 特征到数组中
.withColumn("features_list", collect_list(col("features")).over(windowSpec))  // ARRAY<STRING>
.withColumn("features_original_list", collect_list(col("features_original")).over(windowSpec))  // ARRAY<STRING>
// ...
.drop("features", "features_original", "target_history")
.withColumnRenamed("features_list", "features")              // ARRAY<STRING>
.withColumnRenamed("features_original_list", "features_original")  // ARRAY<STRING>
```

### processData（输出前）
```scala
// 将 ARRAY<STRING> 转换为 JSON STRING
.withColumn("features", to_json(col("features")))           // STRING (JSON 数组)
.withColumn("features_original", to_json(col("features_original")))  // STRING (JSON 数组)
.withColumn("targets", to_json(col("targets")))             // STRING (JSON 数组)
```

---

## 最终输出 Schema

```
root
 |-- stock_code: string
 |-- stock_name: string
 |-- trade_date: string
 |-- trade_time: string
 |-- timestamp: timestamp
 |-- features: string           <-- JSON 字符串："[{...},{...},...]"
 |-- features_original: string  <-- JSON 字符串："[{...},{...},...]"
 |-- targets: string            <-- JSON 字符串："[0,1,0,0,0,1]"
 |-- buy_target_05: double
 |-- buy_target_1: double
 |-- buy_target_15: double
 |-- sell_target_05: double
 |-- sell_target_1: double
 |-- sell_target_15: double
```

---

## 输出示例

```csv
stock_code,stock_name,trade_date,trade_time,timestamp,features,features_original,targets,buy_target_05,buy_target_1,buy_target_15,sell_target_05,sell_target_1,sell_target_15
300251，光线传媒，23/10/2025,15:00:00,2025-10-23 15:00:00,"[{""p5_open"":0.52,...},...]","[{""p5_open"":16.4,...},...]","[0,1,0,0,0,1]",0,1,0,0,0,1
```

---

## 重新编译运行

### 方式 1：IntelliJ IDEA（推荐）
```
1. File → Invalidate Caches → Invalidate and Restart
2. Build → Rebuild Project
3. Run → StockIndexFalconDataProc
```

### 方式 2：Maven（如果可用）
```batch
cd D:\windows\java\intellij20250103\project\lenganOffline
mvn clean package -DskipTests

spark-submit ^
    --class com.penumaai.StockIndexFalconDataProc ^
    --master local[*] ^
    --driver-memory 4g ^
    --conf "spark.sql.legacy.timeParserPolicy=LEGACY" ^
    target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar ^
    stock_analysis_result.csv ^
    output\falcon_tst_data ^
    20
```

### 方式 3：使用批处理脚本
```batch
run_falcon_data_proc.bat stock_analysis_result.csv output\falcon_tst_data 20
```

---

## 验证输出

运行成功后，检查输出文件：

```powershell
# 查看生成的文件
Get-ChildItem output\falcon_tst_training_data\*.csv

# 查看前几行数据
Get-Content output\falcon_tst_training_data\part-*.csv | Select-Object -First 3
```

预期输出：
```
stock_code,stock_name,trade_date,trade_time,timestamp,features,features_original,targets,...
300251，光线传媒，23/10/2025,15:00:00,2025-10-23 15:00:00,"[{""p5_open"":0.523,...},...]","[{""p5_open"":16.4,...},...]","[0,1,0,0,0,1]",0,1,0,0,0,1
```

---

## 在 Python 中读取

```python
import pandas as pd
import json

# 读取 CSV
df = pd.read_csv("output/falcon_tst_training_data/part-*.csv")

# 解析 JSON 字符串
df['features'] = df['features'].apply(json.loads)
df['features_original'] = df['features_original'].apply(json.loads)
df['targets'] = df['targets'].apply(json.loads)

# 查看数据结构
print(df['features'].iloc[0])  # list of dicts (20 个时间步)
print(df['targets'].iloc[0])   # list of floats [0,1,0,0,0,1]
```
