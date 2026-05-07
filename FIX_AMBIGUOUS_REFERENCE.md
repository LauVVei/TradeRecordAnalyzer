# 修复说明 - AMBIGUOUS_REFERENCE 错误

## 问题原因

在 `processData` 方法的 `select` 语句中，`features` 列存在歧义引用，因为：

1. `createLookbackWindow` 方法返回的 DataFrame 中包含：
   - `features` (原始单步特征 JSON)
   - `features_original` (原始单步特征 JSON)
   - `features_list` (重命名后的历史特征序列) ← 这也叫 `features`

2. 当执行 `.select(col("features"), ...)` 时，Spark 无法确定引用哪个 `features` 列

## 修复方案

### 修改前（有问题的代码）
```scala
val resultDf = df
  .withColumn("feature_history", collect_list(col("features")).over(windowSpec))
  .withColumn("feature_history_orig", collect_list(col("features_original")).over(windowSpec))
  ...
  .withColumnRenamed("feature_history", "features")  // 重命名后与原有列同名
  .withColumnRenamed("feature_history_orig", "features_original")
```

### 修改后（修复后的代码）
```scala
val resultDf = df
  .withColumn("features_list", collect_list(col("features")).over(windowSpec))
  .withColumn("features_original_list", collect_list(col("features_original")).over(windowSpec))
  ...
  .drop("features", "features_original", "target_history")  // 先删除原始列
  .withColumnRenamed("features_list", "features")  // 再重命名
  .withColumnRenamed("features_original_list", "features_original")
```

## 修复要点

1. **使用临时列名**：`features_list` 和 `features_original_list` 作为临时列名
2. **先删除后重命名**：先 `drop` 原始列，再 `withColumnRenamed` 重命名
3. **清理临时列**：删除 `target_history` 临时列

## 修改的文件

- `src/main/java/com/penumaai/StockIndexFalconDataProc.scala`
  - `createLookbackWindow` 方法（第 293-328 行）
  - `processData` 方法（第 106-137 行）- 添加了 `features_original` 列的选择

## 重新编译运行

### 方式 1：IntelliJ IDEA
```
1. 打开项目
2. Build → Rebuild Project
3. Run → StockIndexFalconDataProc
```

### 方式 2：Maven 命令行
```batch
cd D:\windows\java\intellij20250103\project\lenganOffline
mvn clean package -DskipTests

# 运行
spark-submit ^
    --class com.penumaai.StockIndexFalconDataProc ^
    --master local[*] ^
    --driver-memory 4g ^
    target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar ^
    stock_analysis_result.csv ^
    output\falcon_tst_data ^
    20
```

### 方式 3：使用批处理脚本
```batch
run_falcon_data_proc.bat stock_analysis_result.csv output\falcon_tst_data 20
```

## 预期输出

运行成功后，输出目录应包含：

```
output/falcon_tst_training_data/
├── part-00000-xxxxx.csv
├── part-00001-xxxxx.csv
└── _SUCCESS
```

数据格式：
```csv
stock_code,stock_name,trade_date,trade_time,timestamp,features,features_original,targets,buy_target_05,...
300251，光线传媒，23/10/2025,15:00:00,2025-10-23 15:00:00,"[{...},...]","[{...},...]","[0,1,0,0,0,1]",0,1,0,0,0,1
```

其中：
- `features`: 20 步归一化特征序列
- `features_original`: 20 步原始特征序列
- `targets`: 6 个二分类标签
