# 修复说明 - 时间格式解析错误

## 问题原因

数据中的日期格式为 `dd/M/yyyy`（如 `22/1/2026`），月份没有前导零。Spark 3.0+ 使用新的时间解析器，默认无法解析这种格式。

错误信息：
```
Fail to parse '22/1/2026' in the new parser.
```

## 修复方案

### 1. 设置 LEGACY 时间解析策略

在 SparkSession 创建时添加配置：

```scala
val spark = SparkSession.builder()
  .config("spark.sql.legacy.timeParserPolicy", "LEGACY")  // 兼容旧版时间格式
  .config("spark.sql.shuffle.partitions", "4")  // 本地运行优化
  .config("spark.default.parallelism", "4")
  .getOrCreate()
```

### 2. 修改时间格式解析

**修改前：**
```scala
.to_date(col("trade_date"), "dd/MM/yyyy")  // 严格要求两位月份
```

**修改后：**
```scala
from_unixtime(unix_timestamp(col("trade_date"), "dd/M/yyyy"))  // 兼容单数字月份
```

`dd/M/yyyy` 格式可以解析：
- `22/1/2026`  ✓
- `22/01/2026` ✓
- `3/10/2025`  ✓
- `03/10/2025` ✓

### 3. 更新运行脚本

在 `run_falcon_data_proc.bat` 中添加 Spark 配置：

```batch
--conf "spark.sql.legacy.timeParserPolicy=LEGACY"
--conf "spark.sql.shuffle.partitions=4"
--conf "spark.default.parallelism=4"
```

---

## 修改的文件

1. **StockIndexFalconDataProc.scala**
   - `main` 方法：添加 Spark 配置
   - `cleanData` 方法：修改时间解析逻辑

2. **run_falcon_data_proc.bat**
   - 添加 `spark.sql.legacy.timeParserPolicy=LEGACY` 配置

---

## 重新运行

```batch
run_falcon_data_proc.bat stock_analysis_result.csv output\falcon_tst_data 20
```

---

## 其他可能的时间格式问题

如果数据中还有其他时间格式问题，可以尝试：

### 方案 A：使用 CORRECTED 模式（将无效日期设为 null）
```scala
.config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
```

### 方案 B：使用多种格式尝试解析
```scala
.when(col("trade_date").rlike("^\\d{2}/\\d/"), 
  from_unixtime(unix_timestamp(col("trade_date"), "dd/M/yyyy")))
.otherwise(
  from_unixtime(unix_timestamp(col("trade_date"), "dd/MM/yyyy")))
```

### 方案 C：手动解析（最灵活）
```scala
val parts = split(col("trade_date"), "/")
val day = parts.getItem(0)
val month = parts.getItem(1)
val year = parts.getItem(2)
to_timestamp(concat_ws("-", year, lpad(month, 2, "0"), lpad(day, 2, "0")))
```

当前使用方案 A（LEGACY 模式）已足够解决问题。
