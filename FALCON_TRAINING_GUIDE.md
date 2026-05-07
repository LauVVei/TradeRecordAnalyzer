# 鹰序 (Falcon TST) 模型训练完整指南

## 目录结构

```
falcon_training/
├── data/
│   └── falcon_tst_training_data/    # Spark 处理后的输出数据
├── models/                           # 保存训练好的模型
├── src/
│   ├── dataset.py                    # 数据加载器
│   ├── model.py                      # Falcon TST 模型定义
│   ├── train.py                      # 训练脚本
│   ├── predict.py                    # 预测脚本
│   └── utils.py                      # 工具函数
├── config.py                         # 配置文件
└── requirements.txt                  # Python 依赖
```

---

## 1. 安装依赖

```bash
pip install torch>=2.0.0
pip install pandas numpy scikit-learn
pip install matplotlib seaborn
pip install tqdm
```

---

## 2. 数据加载器 (dataset.py)

```python
import pandas as pd
import json
import torch
from torch.utils.data import Dataset, DataLoader
import numpy as np
from typing import Tuple, Dict, List


class FalconStockDataset(Dataset):
    """
    鹰序股票预测数据集
    
    输入：历史特征序列 (lookback_steps, num_features)
    输出：6 个二分类标签 [buy_05, buy_1, buy_15, sell_05, sell_1, sell_15]
    """
    
    def __init__(self, csv_path: str, lookback_steps: int = 20):
        """
        Args:
            csv_path: CSV 文件路径 (支持通配符)
            lookback_steps: 历史时间步数
        """
        # 读取 CSV
        self.df = pd.read_csv(csv_path)
        self.lookback_steps = lookback_steps
        
        # 解析 JSON 列
        self.df['features'] = self.df['features'].apply(json.loads)
        self.df['targets'] = self.df['targets'].apply(json.loads)
        
        print(f"数据集大小：{len(self.df)} 样本")
        print(f"特征维度：{len(self.df['features'].iloc[0])} x {len(self.df['features'].iloc[0][0])}")
        print(f"目标维度：{len(self.df['targets'].iloc[0])}")
    
    def __len__(self) -> int:
        return len(self.df)
    
    def __getitem__(self, idx: int) -> Tuple[torch.Tensor, torch.Tensor, Dict]:
        row = self.df.iloc[idx]
        
        # 获取特征序列 (lookback_steps, num_features)
        features = np.array(row['features'], dtype=np.float32)
        
        # 获取目标值 (6,)
        targets = np.array(row['targets'], dtype=np.float32)
        
        # 元数据
        meta = {
            'stock_code': row['stock_code'],
            'timestamp': row['timestamp'],
            'trade_date': row['trade_date'],
            'trade_time': row['trade_time']
        }
        
        return (
            torch.tensor(features, dtype=torch.float32),
            torch.tensor(targets, dtype=torch.float32),
            meta
        )


class FalconStockDatasetOriginal(Dataset):
    """
    使用原始特征（未归一化）的数据集
    """
    
    def __init__(self, csv_path: str, use_original: bool = False):
        self.df = pd.read_csv(csv_path)
        self.use_original = use_original
        
        # 解析 JSON 列
        feature_col = 'features_original' if use_original else 'features'
        self.df['features_parsed'] = self.df[feature_col].apply(json.loads)
        self.df['targets'] = self.df['targets'].apply(json.loads)
    
    def __len__(self) -> int:
        return len(self.df)
    
    def __getitem__(self, idx: int) -> Tuple[torch.Tensor, torch.Tensor, Dict]:
        row = self.df.iloc[idx]
        
        features = np.array(row['features_parsed'], dtype=np.float32)
        targets = np.array(row['targets'], dtype=np.float32)
        
        meta = {
            'stock_code': row['stock_code'],
            'timestamp': row['timestamp']
        }
        
        return (
            torch.tensor(features, dtype=torch.float32),
            torch.tensor(targets, dtype=torch.float32),
            meta
        )


def create_dataloaders(
    data_path: str,
    batch_size: int = 32,
    train_ratio: float = 0.8,
    val_ratio: float = 0.1,
    num_workers: int = 4
) -> Tuple[DataLoader, DataLoader, DataLoader]:
    """
    创建训练、验证、测试数据加载器
    
    Args:
        data_path: CSV 文件路径
        batch_size: 批次大小
        train_ratio: 训练集比例
        val_ratio: 验证集比例
        num_workers: 数据加载 worker 数
    
    Returns:
        train_loader, val_loader, test_loader
    """
    # 创建完整数据集
    dataset = FalconStockDataset(data_path)
    
    # 计算划分大小
    total_size = len(dataset)
    train_size = int(total_size * train_ratio)
    val_size = int(total_size * val_ratio)
    test_size = total_size - train_size - val_size
    
    # 随机划分
    train_dataset, val_dataset, test_dataset = torch.utils.data.random_split(
        dataset,
        [train_size, val_size, test_size],
        generator=torch.Generator().manual_seed(42)
    )
    
    # 创建数据加载器
    train_loader = DataLoader(
        train_dataset,
        batch_size=batch_size,
        shuffle=True,
        num_workers=num_workers,
        pin_memory=True
    )
    
    val_loader = DataLoader(
        val_dataset,
        batch_size=batch_size,
        shuffle=False,
        num_workers=num_workers,
        pin_memory=True
    )
    
    test_loader = DataLoader(
        test_dataset,
        batch_size=batch_size,
        shuffle=False,
        num_workers=num_workers,
        pin_memory=True
    )
    
    print(f"\n数据划分:")
    print(f"  训练集：{train_size} 样本 ({train_ratio*100:.0f}%)")
    print(f"  验证集：{val_size} 样本 ({val_ratio*100:.0f}%)")
    print(f"  测试集：{test_size} 样本 ({(1-train_ratio-val_ratio)*100:.0f}%)")
    
    return train_loader, val_loader, test_loader
```

---

## 3. Falcon TST 模型定义 (model.py)

```python
import torch
import torch.nn as nn
import torch.nn.functional as F
import math
from typing import Optional


class PositionalEncoding(nn.Module):
    """位置编码"""
    
    def __init__(self, d_model: int, max_len: int = 5000, dropout: float = 0.1):
        super().__init__()
        self.dropout = nn.Dropout(p=dropout)
        
        position = torch.arange(max_len).unsqueeze(1)
        div_term = torch.exp(torch.arange(0, d_model, 2) * (-math.log(10000.0) / d_model))
        pe = torch.zeros(max_len, 1, d_model)
        pe[:, 0, 0::2] = torch.sin(position * div_term)
        pe[:, 0, 1::2] = torch.cos(position * div_term)
        self.register_buffer('pe', pe)
    
    def forward(self, x: torch.Tensor) -> torch.Tensor:
        """
        Args:
            x: Tensor, shape [seq_len, batch_size, embedding_dim]
        """
        x = x + self.pe[:x.size(0)]
        return self.dropout(x)


class FalconTST(nn.Module):
    """
    鹰序时间序列 Transformer 模型
    
    用于股票日内交易的多标签二分类预测
    """
    
    def __init__(
        self,
        num_features: int = 70,
        d_model: int = 128,
        nhead: int = 8,
        num_layers: int = 4,
        dim_feedforward: int = 512,
        dropout: float = 0.1,
        max_len: int = 100,
        num_targets: int = 6
    ):
        """
        Args:
            num_features: 输入特征维度
            d_model: Transformer 隐藏层维度
            nhead: 注意力头数
            num_layers: Transformer 层数
            dim_feedforward: 前馈网络维度
            dropout: Dropout 比例
            max_len: 最大序列长度
            num_targets: 输出目标数量 (6 个二分类标签)
        """
        super().__init__()
        
        self.num_features = num_features
        self.d_model = d_model
        
        # 输入嵌入层
        self.input_embedding = nn.Linear(num_features, d_model)
        
        # 位置编码
        self.pos_encoder = PositionalEncoding(d_model, max_len, dropout)
        
        # Transformer Encoder
        encoder_layer = nn.TransformerEncoderLayer(
            d_model=d_model,
            nhead=nhead,
            dim_feedforward=dim_feedforward,
            dropout=dropout,
            activation='gelu',
            batch_first=True
        )
        self.transformer_encoder = nn.TransformerEncoder(encoder_layer, num_layers)
        
        # 全局平均池化 + 输出层
        self.global_pool = nn.AdaptiveAvgPool1d(1)
        self.output_layer = nn.Sequential(
            nn.Linear(d_model, d_model // 2),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(d_model // 2, num_targets)
        )
        
        # 初始化权重
        self._init_weights()
    
    def _init_weights(self):
        for p in self.parameters():
            if p.dim() > 1:
                nn.init.xavier_uniform_(p)
    
    def forward(
        self,
        x: torch.Tensor,
        src_mask: Optional[torch.Tensor] = None
    ) -> torch.Tensor:
        """
        Args:
            x: 输入特征序列 [batch_size, seq_len, num_features]
            src_mask: 注意力掩码 [seq_len, seq_len]
        
        Returns:
            输出 logits [batch_size, num_targets]
        """
        # 输入嵌入
        x = self.input_embedding(x)  # [batch, seq, d_model]
        
        # 位置编码 (需要转换维度)
        x = x.permute(1, 0, 2)  # [seq, batch, d_model]
        x = self.pos_encoder(x)
        x = x.permute(1, 0, 2)  # [batch, seq, d_model]
        
        # Transformer 编码
        x = self.transformer_encoder(x, src_mask)  # [batch, seq, d_model]
        
        # 全局平均池化
        x = x.permute(0, 2, 1)  # [batch, d_model, seq]
        x = self.global_pool(x)  # [batch, d_model, 1]
        x = x.squeeze(-1)  # [batch, d_model]
        
        # 输出层
        logits = self.output_layer(x)  # [batch, num_targets]
        
        return logits


class FalconTSTMultiTask(nn.Module):
    """
    多任务版本的 Falcon TST
    为每个预测目标使用独立的输出头
    """
    
    def __init__(
        self,
        num_features: int = 70,
        d_model: int = 128,
        nhead: int = 8,
        num_layers: int = 4,
        dim_feedforward: int = 512,
        dropout: float = 0.1,
        max_len: int = 100
    ):
        super().__init__()
        
        # 共享的 Transformer 编码器
        self.shared_encoder = FalconTST(
            num_features=num_features,
            d_model=d_model,
            nhead=nhead,
            num_layers=num_layers,
            dim_feedforward=dim_feedforward,
            dropout=dropout,
            max_len=max_len,
            num_targets=1  # 单个输出
        )
        
        # 6 个独立的输出头
        self.target_heads = nn.ModuleList([
            nn.Linear(d_model // 2, 1) for _ in range(6)
        ])
        
        # 修改共享编码器的输出层
        self.shared_encoder.output_layer = nn.Sequential(
            nn.Linear(d_model, d_model // 2),
            nn.ReLU(),
            nn.Dropout(dropout)
        )
    
    def forward(self, x: torch.Tensor) -> List[torch.Tensor]:
        # 获取共享特征
        features = self.shared_encoder(x)  # [batch, d_model//2]
        
        # 通过各个输出头
        outputs = [head(features) for head in self.target_heads]
        
        return outputs
```

---

## 4. 训练脚本 (train.py)

```python
import torch
import torch.nn as nn
import torch.optim as optim
from torch.utils.data import DataLoader
import numpy as np
from tqdm import tqdm
import os
from datetime import datetime
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score
import json

from dataset import FalconStockDataset, create_dataloaders
from model import FalconTST
from config import Config


class Trainer:
    """训练器"""
    
    def __init__(self, config: Config):
        self.config = config
        self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        
        # 创建数据加载器
        self.train_loader, self.val_loader, self.test_loader = create_dataloaders(
            config.data_path,
            batch_size=config.batch_size,
            train_ratio=0.8,
            val_ratio=0.1
        )
        
        # 获取特征维度
        sample_features, _, _ = next(iter(self.train_loader))
        num_features = sample_features.shape[-1]
        
        # 创建模型
        self.model = FalconTST(
            num_features=num_features,
            d_model=config.d_model,
            nhead=config.nhead,
            num_layers=config.num_layers,
            dim_feedforward=config.dim_feedforward,
            dropout=config.dropout
        ).to(self.device)
        
        # 损失函数 (多标签二分类使用 BCEWithLogitsLoss)
        self.criterion = nn.BCEWithLogitsLoss()
        
        # 优化器
        self.optimizer = optim.AdamW(
            self.model.parameters(),
            lr=config.learning_rate,
            weight_decay=config.weight_decay
        )
        
        # 学习率调度器
        self.scheduler = optim.lr_scheduler.CosineAnnealingLR(
            self.optimizer,
            T_max=config.num_epochs,
            eta_min=1e-6
        )
        
        # 训练历史
        self.history = {
            'train_loss': [],
            'val_loss': [],
            'train_auc': [],
            'val_auc': []
        }
        
        # 最佳模型
        self.best_val_loss = float('inf')
        self.best_val_auc = 0
    
    def train_epoch(self) -> float:
        """训练一个 epoch"""
        self.model.train()
        total_loss = 0
        all_preds = []
        all_targets = []
        
        pbar = tqdm(self.train_loader, desc='Training')
        for batch_idx, (features, targets, meta) in enumerate(pbar):
            features = features.to(self.device)
            targets = targets.to(self.device)
            
            # 前向传播
            self.optimizer.zero_grad()
            outputs = self.model(features)
            
            # 计算损失
            loss = self.criterion(outputs, targets)
            
            # 反向传播
            loss.backward()
            
            # 梯度裁剪
            torch.nn.utils.clip_grad_norm_(self.model.parameters(), max_norm=1.0)
            
            self.optimizer.step()
            
            total_loss += loss.item()
            all_preds.append(torch.sigmoid(outputs).detach().cpu().numpy())
            all_targets.append(targets.detach().cpu().numpy())
            
            pbar.set_postfix({'loss': f'{loss.item():.4f}'})
        
        # 计算平均损失和 AUC
        avg_loss = total_loss / len(self.train_loader)
        all_preds = np.vstack(all_preds)
        all_targets = np.vstack(all_targets)
        
        # 多标签 AUC
        try:
            auc = roc_auc_score(all_targets, all_preds, average='macro')
        except:
            auc = 0.5
        
        return avg_loss, auc
    
    def validate(self) -> tuple:
        """验证"""
        self.model.eval()
        total_loss = 0
        all_preds = []
        all_targets = []
        
        with torch.no_grad():
            pbar = tqdm(self.val_loader, desc='Validating')
            for features, targets, meta in pbar:
                features = features.to(self.device)
                targets = targets.to(self.device)
                
                outputs = self.model(features)
                loss = self.criterion(outputs, targets)
                
                total_loss += loss.item()
                all_preds.append(torch.sigmoid(outputs).cpu().numpy())
                all_targets.append(targets.cpu().numpy())
                
                pbar.set_postfix({'val_loss': f'{loss.item():.4f}'})
        
        avg_loss = total_loss / len(self.val_loader)
        all_preds = np.vstack(all_preds)
        all_targets = np.vstack(all_targets)
        
        try:
            auc = roc_auc_score(all_targets, all_preds, average='macro')
        except:
            auc = 0.5
        
        return avg_loss, auc
    
    def train(self):
        """完整训练流程"""
        print(f"开始训练 - 设备：{self.device}")
        print(f"模型参数：{sum(p.numel() for p in self.model.parameters()):,}")
        
        for epoch in range(self.config.num_epochs):
            print(f"\n{'='*50}")
            print(f'Epoch {epoch+1}/{self.config.num_epochs}')
            print(f'{'='*50}')
            
            # 训练
            train_loss, train_auc = self.train_epoch()
            self.history['train_loss'].append(train_loss)
            self.history['train_auc'].append(train_auc)
            
            # 验证
            val_loss, val_auc = self.validate()
            self.history['val_loss'].append(val_loss)
            self.history['val_auc'].append(val_auc)
            
            # 更新学习率
            self.scheduler.step()
            
            # 打印结果
            print(f'\n训练损失：{train_loss:.4f}, 训练 AUC: {train_auc:.4f}')
            print(f'验证损失：{val_loss:.4f}, 验证 AUC: {val_auc:.4f}')
            print(f'学习率：{self.scheduler.get_last_lr()[0]:.6f}')
            
            # 保存最佳模型
            if val_loss < self.best_val_loss:
                self.best_val_loss = val_loss
                self.best_val_auc = val_auc
                self.save_model('best_model.pth')
                print(f'✓ 保存最佳模型 (val_loss: {val_loss:.4f})')
        
        print(f"\n{'='*50}")
        print(f'训练完成!')
        print(f'最佳验证损失：{self.best_val_loss:.4f}')
        print(f'最佳验证 AUC: {self.best_val_auc:.4f}')
        print(f'{'='*50}')
        
        # 保存训练历史
        self.save_history()
        
        # 在测试集上评估
        self.evaluate()
    
    def evaluate(self):
        """测试集评估"""
        print(f"\n{'='*50}")
        print('在测试集上评估...')
        print(f'{'='*50}')
        
        self.model.eval()
        all_preds = []
        all_targets = []
        
        with torch.no_grad():
            for features, targets, meta in tqdm(self.test_loader, desc='Testing'):
                features = features.to(self.device)
                outputs = self.model(features)
                
                all_preds.append(torch.sigmoid(outputs).cpu().numpy())
                all_targets.append(targets.numpy())
        
        all_preds = np.vstack(all_preds)
        all_targets = np.vstack(all_targets)
        
        # 计算每个目标的指标
        target_names = ['buy_05', 'buy_1', 'buy_15', 'sell_05', 'sell_1', 'sell_15']
        
        print('\n各目标评估结果:')
        for i, name in enumerate(target_names):
            preds_binary = (all_preds[:, i] > 0.5).astype(int)
            targets_binary = all_targets[:, i].astype(int)
            
            try:
                auc = roc_auc_score(targets_binary, all_preds[:, i])
                accuracy = (preds_binary == targets_binary).mean()
                print(f'  {name}: AUC={auc:.4f}, Accuracy={accuracy:.4f}')
            except:
                pass
        
        # 总体 AUC
        try:
            macro_auc = roc_auc_score(all_targets, all_preds, average='macro')
            print(f'\n宏观平均 AUC: {macro_auc:.4f}')
        except:
            pass
        
        # 保存预测结果
        results = {
            'predictions': all_preds.tolist(),
            'targets': all_targets.tolist(),
            'target_names': target_names
        }
        
        os.makedirs('results', exist_ok=True)
        with open('results/test_predictions.json', 'w') as f:
            json.dump(results, f, indent=2)
        
        print(f'预测结果已保存到 results/test_predictions.json')
    
    def save_model(self, path: str):
        """保存模型"""
        os.makedirs('models', exist_ok=True)
        torch.save({
            'model_state_dict': self.model.state_dict(),
            'optimizer_state_dict': self.optimizer.state_dict(),
            'config': vars(self.config),
        }, f'models/{path}')
        print(f'模型已保存到 models/{path}')
    
    def save_history(self):
        """保存训练历史"""
        with open('models/training_history.json', 'w') as f:
            json.dump(self.history, f, indent=2)


def main():
    # 加载配置
    config = Config()
    
    # 创建训练器
    trainer = Trainer(config)
    
    # 开始训练
    trainer.train()


if __name__ == '__main__':
    main()
```

---

## 5. 配置文件 (config.py)

```python
from dataclasses import dataclass


@dataclass
class Config:
    """训练配置"""
    
    # 数据路径
    data_path: str = 'data/falcon_tst_training_data/part-*.csv'
    
    # 模型参数
    num_features: int = 70          # 特征维度
    d_model: int = 128              # Transformer 隐藏层维度
    nhead: int = 8                  # 注意力头数
    num_layers: int = 4             # Transformer 层数
    dim_feedforward: int = 512      # 前馈网络维度
    dropout: float = 0.1            # Dropout 比例
    
    # 训练参数
    batch_size: int = 32            # 批次大小
    num_epochs: int = 100           # 训练轮数
    learning_rate: float = 1e-4     # 学习率
    weight_decay: float = 1e-5      # 权重衰减
    
    # 其他
    num_workers: int = 4            # 数据加载 worker 数
    seed: int = 42                  # 随机种子
```

---

## 6. 预测脚本 (predict.py)

```python
import torch
import pandas as pd
import json
import numpy as np
from model import FalconTST
from dataset import FalconStockDataset


class Predictor:
    """预测器"""
    
    def __init__(self, model_path: str, device: str = 'cuda'):
        self.device = torch.device(device if torch.cuda.is_available() else 'cpu')
        
        # 加载模型
        checkpoint = torch.load(model_path, map_location=self.device)
        self.config = checkpoint['config']
        
        self.model = FalconTST(
            num_features=self.config['num_features'],
            d_model=self.config['d_model'],
            nhead=self.config['nhead'],
            num_layers=self.config['num_layers'],
            dim_feedforward=self.config['dim_feedforward'],
            dropout=self.config['dropout']
        ).to(self.device)
        
        self.model.load_state_dict(checkpoint['model_state_dict'])
        self.model.eval()
        
        print(f"模型已加载：{model_path}")
        print(f"设备：{self.device}")
    
    def predict(self, features: np.ndarray) -> np.ndarray:
        """
        预测单个样本
        
        Args:
            features: 特征序列 [seq_len, num_features]
        
        Returns:
            预测概率 [6]
        """
        with torch.no_grad():
            x = torch.tensor(features, dtype=torch.float32).unsqueeze(0).to(self.device)
            outputs = self.model(x)
            probs = torch.sigmoid(outputs).cpu().numpy()[0]
        return probs
    
    def predict_batch(self, features_list: list) -> np.ndarray:
        """
        批量预测
        
        Args:
            features_list: 特征序列列表
        
        Returns:
            预测概率 [batch_size, 6]
        """
        self.model.eval()
        all_probs = []
        
        with torch.no_grad():
            for features in features_list:
                x = torch.tensor(features, dtype=torch.float32).unsqueeze(0).to(self.device)
                outputs = self.model(x)
                probs = torch.sigmoid(outputs).cpu().numpy()[0]
                all_probs.append(probs)
        
        return np.array(all_probs)
    
    def predict_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        对 DataFrame 进行预测
        
        Args:
            df: 包含 features 列的 DataFrame
        
        Returns:
            原始 DataFrame + 预测结果列
        """
        df = df.copy()
        
        # 解析 features
        df['features_parsed'] = df['features'].apply(json.loads)
        df['features_array'] = df['features_parsed'].apply(lambda x: np.array(x, dtype=np.float32))
        
        # 批量预测
        features_list = df['features_array'].tolist()
        probs = self.predict_batch(features_list)
        
        # 添加预测列
        target_names = ['buy_05_prob', 'buy_1_prob', 'buy_15_prob', 
                       'sell_05_prob', 'sell_1_prob', 'sell_15_prob']
        
        for i, name in enumerate(target_names):
            df[name] = probs[:, i]
        
        # 添加二分类预测
        for i, name in enumerate(target_names):
            df[name.replace('_prob', '_pred')] = (probs[:, i] > 0.5).astype(int)
        
        return df


def main():
    # 创建预测器
    predictor = Predictor('models/best_model.pth')
    
    # 加载测试数据
    df = pd.read_csv('data/falcon_tst_training_data/part-00000-*.csv')
    
    # 预测
    result_df = predictor.predict_dataframe(df.head(100))
    
    # 显示结果
    print(result_df[['stock_code', 'timestamp', 'buy_05_prob', 'buy_05_pred', 
                     'sell_05_prob', 'sell_05_pred']].head(10))


if __name__ == '__main__':
    main()
```

---

## 7. 运行训练

```bash
# 1. 准备数据
mkdir -p data
cp -r ../output/falcon_tst_training_data data/

# 2. 安装依赖
pip install torch pandas numpy scikit-learn tqdm

# 3. 开始训练
python src/train.py

# 4. 查看结果
# 模型保存在 models/
# 预测结果保存在 results/
```

---

## 8. 训练输出示例

```
==================================================
Epoch 1/100
==================================================
Training: 100%|████████| 100/100 [00:45<00:00,  2.20it/s, loss=0.6523]
Validating: 100%|████████| 13/13 [00:05<00:00,  2.31it/s, val_loss=0.6234]

训练损失：0.6523, 训练 AUC: 0.5234
验证损失：0.6234, 验证 AUC: 0.5456
学习率：0.000100
✓ 保存最佳模型 (val_loss: 0.6234)

...

==================================================
训练完成!
最佳验证损失：0.5823
最佳验证 AUC: 0.6234
==================================================

各目标评估结果:
  buy_05: AUC=0.6523, Accuracy=0.6234
  buy_1: AUC=0.6312, Accuracy=0.6123
  buy_15: AUC=0.6145, Accuracy=0.5934
  sell_05: AUC=0.6434, Accuracy=0.6156
  sell_1: AUC=0.6256, Accuracy=0.6045
  sell_15: AUC=0.6089, Accuracy=0.5867

宏观平均 AUC: 0.6293
```

---

## 9. 使用训练好的模型进行预测

```python
from predict import Predictor

# 加载模型
predictor = Predictor('models/best_model.pth')

# 准备特征数据 (20 步 x 70 维)
import numpy as np
features = np.random.randn(20, 70).astype(np.float32)

# 预测
probs = predictor.predict(features)

print("预测概率:")
print(f"  买入 0.5%: {probs[0]:.4f}")
print(f"  买入 1%:   {probs[1]:.4f}")
print(f"  买入 1.5%: {probs[2]:.4f}")
print(f"  卖出 0.5%: {probs[3]:.4f}")
print(f"  卖出 1%:   {probs[4]:.4f}")
print(f"  卖出 1.5%: {probs[5]:.4f}")

# 交易决策
if probs[0] > 0.7:
    print("→ 建议买入 (涨幅>0.5% 概率高)")
elif probs[3] > 0.7:
    print("→ 建议卖出 (跌幅>0.5% 概率高)")
```

---

## 10. 模型优化建议

### 超参数调优
```python
# config.py 中调整
d_model = 256           # 增大模型容量
num_layers = 6          # 增加层数
dropout = 0.2           # 防止过拟合
learning_rate = 5e-5    # 降低学习率
batch_size = 64         # 增大批次
```

### 数据增强
```python
# 添加噪声
features += np.random.randn(*features.shape) * 0.01

# 时间扭曲
# 随机缩放时间序列
```

### 集成学习
```python
# 训练多个模型并取平均
models = [load_model(f'models/model_{i}.pth') for i in range(5)]
predictions = [model(x) for model in models]
final_pred = torch.mean(torch.stack(predictions), dim=0)
```

---

## 常见问题

### Q: CUDA out of memory
**A:** 减小 `batch_size` 或使用梯度累积

### Q: 训练不收敛
**A:** 检查学习率是否过高，尝试降低到 1e-5

### Q: 过拟合
**A:** 增加 `dropout`，使用早停法，增加数据量

### Q: 预测结果不准确
**A:** 检查数据预处理是否一致，考虑使用更多训练数据
