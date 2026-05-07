# 修复说明 - CSV 不支持 ARRAY 类型

## 问题原因

Spark CSV 数据源不支持 `ARRAY<STRING>` 类型的列。错误信息：

```
The CSV datasource doesn't support the column `features` of the type "ARRAY<STRING>".
```

在 `createLookbackWindow` 方法中，`features` 和 `features_original` 列的类型是 `ARRAY<STRING>`（特征序列数组），`targets` 是 `ARRAY<DOUBLE>`（目标值数组）。

## 修复方案

使用 `to_json()` 函数将数组转换为 JSON 字符串格式。

### 修改前

```scala
.withColumn("targets", array(...))
.select(
  col("features"),         // ARRAY<STRING> - 不支持
  col("features_original"), // ARRAY<STRING> - 不支持
  col("targets")           // ARRAY<DOUBLE> - 不支持
)
```

### 修改后

```scala
.withColumn("targets", array(...))
// 将数组转换为 JSON 字符串以支持 CSV 输出
.withColumn("features", to_json(col("features")))
.withColumn("features_original", to_json(col("features_original")))
.withColumn("targets", to_json(col("targets")))
.select(
  col("features"),         // STRING (JSON) - 支持
  col("features_original"), // STRING (JSON) - 支持
  col("targets")           // STRING (JSON) - 支持
)
```

## 输出数据格式

修复后的 CSV 输出格式：

```csv
stock_code,stock_name,trade_date,trade_time,timestamp,features,features_original,targets,buy_target_05,...
300251，光线传媒，23/10/2025,15:00:00,2025-10-23 15:00:00,"[{""p5_open"":0.52,...},...]","[{""p5_open"":16.4,...},...]","[0,1,0,0,0,1]",0,1,0,0,0,1
```

其中：
- `features`: JSON 字符串数组，包含 20 个时间步的归一化特征
- `features_original`: JSON 字符串数组，包含 20 个时间步的原始特征
- `targets`: JSON 字符串数组，包含 6 个二分类标签 `[buy_05, buy_1, buy_15, sell_05, sell_1, sell_15]`

## 在 Python 中读取

在 Python/Pandas 中读取时，可以使用 `json.loads()` 解析这些 JSON 字符串：

```python
import pandas as pd
import json

df = pd.read_csv("output/falcon_tst_training_data/part-00000-*.csv")

# 解析 features 列
df['features'] = df['features'].apply(json.loads)
df['targets'] = df['targets'].apply(json.loads)

# 访问第一个样本的特征序列
first_sample_features = df.iloc[0]['features']  # list of dicts
first_sample_targets = df.iloc[0]['targets']    # list of floats
```

## 在 PyTorch DataLoader 中使用

```python
import torch
from torch.utils.data import Dataset, DataLoader
import json

class FalconDataset(Dataset):
    def __init__(self, csv_path):
        self.df = pd.read_csv(csv_path)
        
    def __getitem__(self, idx):
        row = self.df.iloc[idx]
        
        # 解析 JSON 字符串
        features = json.loads(row['features'])
        targets = json.loads(row['targets'])
        
        # 转换为 Tensor
        x = torch.tensor(features, dtype=torch.float32)  # (20, 70)
        y = torch.tensor(targets, dtype=torch.float32)   # (6,)
        
        return x, y
    
    def __len__(self):
        return len(self.df)

# 创建 DataLoader
dataset = FalconDataset("output/falcon_tst_training_data/part-*.csv")
dataloader = DataLoader(dataset, batch_size=32, shuffle=True)
```

## 修改的文件

- `StockIndexFalconDataProc.scala` - `processData` 方法

## 重新运行

```batch
run_falcon_data_proc.bat stock_analysis_result.csv output\falcon_tst_data 20
```
