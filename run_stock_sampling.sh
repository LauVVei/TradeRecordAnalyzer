#!/usr/bin/env bash

# 股票分析数据采样工具
# 用法：./run_stock_sampling.sh [input_csv] [config_file] [output_dir] [format] [date_range]

set -e

INPUT_CSV="${1:-stock_analysis_result.csv}"
CONFIG_FILE="${2:-output_fields.conf}"
OUTPUT_DIR="${3:-stock_analysis_sample_output}"
OUTPUT_FORMAT="${4:-csv}"
DATE_RANGE="${5:-}"

echo "========================================"
echo "股票分析数据采样工具"
echo "========================================"
echo

# 显示帮助信息
if [ "$INPUT_CSV" == "-h" ] || [ "$INPUT_CSV" == "--help" ]; then
    echo "用法：./run_stock_sampling.sh [input_csv] [config_file] [output_dir] [format] [date_range]"
    echo
    echo "参数说明:"
    echo "  input_csv    - 输入 CSV 文件路径或目录 (默认：stock_analysis_result.csv)"
    echo "  config_file  - 字段配置文件路径 (默认：output_fields.conf)"
    echo "  output_dir   - 输出目录 (默认：stock_analysis_sample_output)"
    echo "  format       - 输出格式：csv/parquet (默认：csv)"
    echo "  date_range   - 日期范围过滤 (格式：YYYY-MM-DD 或 YYYY-MM-DD~YYYY-MM-DD)"
    echo
    echo "示例:"
    echo "  ./run_stock_sampling.sh"
    echo "  ./run_stock_sampling.sh data.csv fields.conf output csv"
    echo "  ./run_stock_sampling.sh data.csv fields.conf output csv 2025-10-22"
    echo "  ./run_stock_sampling.sh data.csv fields.conf output csv 2025-10-22~2025-10-23"
    echo "  ./run_stock_sampling.sh /path/to/csv_dir fields.conf output csv"
fi

# 检查输入文件是否存在
if [ ! -f "$INPUT_CSV" ] && [ ! -d "$INPUT_CSV" ]; then
    echo "错误：输入文件 $INPUT_CSV 不存在"
    exit 1
fi

# 检查配置文件是否存在
if [ ! -f "$CONFIG_FILE" ]; then
    echo "警告：配置文件 $CONFIG_FILE 不存在，将输出所有字段"
fi

echo "输入文件：$INPUT_CSV"
echo "配置文件：$CONFIG_FILE"
echo "输出目录：$OUTPUT_DIR"
echo "输出格式：$OUTPUT_FORMAT"
if [ -n "$DATE_RANGE" ]; then
    echo "日期范围：$DATE_RANGE"
fi
echo

# 运行 Spark 任务
spark-submit \
    --class com.penumaai.StockAnalysisSampling \
    --master local[*] \
    --name StockAnalysisSampling \
    target/leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar \
    "$INPUT_CSV" \
    "$CONFIG_FILE" \
    "$OUTPUT_DIR" \
    "$OUTPUT_FORMAT" \
    "$DATE_RANGE"

echo
echo "处理完成!"
