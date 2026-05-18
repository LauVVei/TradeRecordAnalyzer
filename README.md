# TradeRecordAnalyzer

TradeRecordAnalyzer 是一个基于 Scala、Spark 和 Maven 的离线交易记录分析项目。它从 PostgreSQL 读取交易、持仓、资产配置和行情数据，计算账户收益、股票收益、技术指标、采样特征和批量预测结果，并可将部分分析结果写回数据库或发布到 MQTT。

## 功能

- 读取 PostgreSQL 中的交易记录、持仓和行情数据。
- 计算账户维度和股票维度的收益分析结果。
- 支持日、周、月睡眠监测数据分析样例。
- 支持股票指标计算、批量预测和 Falcon 训练数据处理。
- 输出 CSV/SQL 结果，或写入 PostgreSQL 结果表。
- 可通过 MQTT 发布部分分析结果。

## 技术栈

- Scala 2.12
- Apache Spark 3.5
- Maven
- PostgreSQL
- Eclipse Paho MQTT Client

## 目录结构

```text
src/main/java/com/penumaai/  Scala 分析任务源码
*.sql                         表结构和结果 SQL
run_*.bat / run_*.sh          常用运行脚本
*_README.md                   子模块说明文档
pom.xml                       Maven 构建配置
```

## 安全配置

仓库不保存真实数据库密码、MQTT 密码、线上数据库地址或线上 Broker 地址。运行前请通过环境变量传入：

```bash
export POSTGRES_JDBC_URL=jdbc:postgresql://localhost:5432/saylove02
export POSTGRES_USER=postgres
export POSTGRES_PASSWORD=your_database_password
export MQTT_BROKER=tcp://localhost:1883
export MQTT_USERNAME=your_mqtt_username
export MQTT_PASSWORD=your_mqtt_password
```

Windows PowerShell 示例：

```powershell
$env:POSTGRES_JDBC_URL="jdbc:postgresql://localhost:5432/saylove02"
$env:POSTGRES_USER="postgres"
$env:POSTGRES_PASSWORD="your_database_password"
$env:MQTT_BROKER="tcp://localhost:1883"
$env:MQTT_USERNAME="your_mqtt_username"
$env:MQTT_PASSWORD="your_mqtt_password"
```

## 构建

```bash
mvn clean package -DskipTests
```

## 运行示例

交易记录分析：

```bash
spark-submit \
  --class com.penumaai.TradeRecordAnalyzer \
  target/leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar \
  "$POSTGRES_JDBC_URL" "$POSTGRES_USER" "$POSTGRES_PASSWORD"
```

Windows 批处理脚本：

```bat
run_trade_record_analyzer.bat
run_stock_analysis.bat
run_batch_predict.bat
```

## 部署方式

1. 准备 JDK 8 或兼容运行时、Maven、Spark 3.5 和 PostgreSQL。
2. 使用 `create_week_table.sql`、`create_month_table.sql` 等 SQL 初始化需要的结果表。
3. 通过环境变量配置数据库和 MQTT 连接信息。
4. 使用 `mvn clean package -DskipTests` 构建依赖包。
5. 使用 `spark-submit` 或仓库内脚本提交任务。
6. 输出目录、日志和本地 Maven 缓存不应提交到公开仓库。
