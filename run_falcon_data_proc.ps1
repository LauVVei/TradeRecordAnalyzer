# 运行 Falcon TST 数据处理程序的 PowerShell 脚本
# 用法：.\run_falcon_data_proc.ps1 [输入路径] [输出路径] [lookback_steps]

$PROJECT_ROOT = Split-Path -Parent $MyInvocation.MyCommand.Path
$INPUT_PATH = if ($args[0]) { $args[0] } else { "$PROJECT_ROOT\stock_analysis_result.csv" }
$OUTPUT_PATH = if ($args[1]) { $args[1] } else { "$PROJECT_ROOT\output\falcon_tst_training_data" }
$LOOKBACK_STEPS = if ($args[2]) { $args[2] } else { "20" }

Write-Host "========================================" -ForegroundColor Cyan
Write-Host "Falcon TST 数据处理程序" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "输入文件：$INPUT_PATH" -ForegroundColor Yellow
Write-Host "输出目录：$OUTPUT_PATH" -ForegroundColor Yellow
Write-Host "Lookback Steps: $LOOKBACK_STEPS" -ForegroundColor Yellow
Write-Host ""

# 检查输入文件是否存在
if (-not (Test-Path $INPUT_PATH)) {
    Write-Host "错误：输入文件不存在 - $INPUT_PATH" -ForegroundColor Red
    exit 1
}

# 设置 Spark 提交参数
$SPARK_SUBMIT = "spark-submit"

# 如果是开发环境，使用 local 模式
$Arguments = @(
    "--class", "com.penumaai.StockIndexFalconDataProc",
    "--master", "local[*]",
    "--driver-memory", "4g",
    "--executor-memory", "2g",
    "--conf", "spark.sql.shuffle.partitions=4",
    "--conf", "spark.default.parallelism=4"
)

# 构建 JAR 路径
$JAR_NAME = "leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar"
$JAR_PATH = "$PROJECT_ROOT\target\$JAR_NAME"

# 检查 JAR 是否存在，如果不存在则先打包
if (-not (Test-Path $JAR_PATH)) {
    Write-Host "JAR 文件不存在，正在构建项目..." -ForegroundColor Yellow
    
    # 使用 Maven 打包
    $MVN = "mvn"
    $MvnArgs = @("clean", "package", "-DskipTests")
    
    Write-Host "执行：$MVN $($MvnArgs -join ' ')" -ForegroundColor Gray
    & $MVN $MvnArgs
    
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Maven 构建失败!" -ForegroundColor Red
        exit 1
    }
    
    Write-Host "构建完成!" -ForegroundColor Green
}

# 添加 JAR 和类参数
$Arguments += "--jars", "$PROJECT_ROOT\target\leiganOffline-1.0-SNAPSHOT.jar"
$Arguments += "-cp", "$JAR_PATH"
$Arguments += "com.penumaai.StockIndexFalconDataProc"
$Arguments += $INPUT_PATH
$Arguments += $OUTPUT_PATH
$Arguments += $LOOKBACK_STEPS

Write-Host ""
Write-Host "开始运行 Spark 任务..." -ForegroundColor Green
Write-Host ""

# 运行 spark-submit
& $SPARK_SUBMIT $Arguments

if ($LASTEXITCODE -eq 0) {
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Green
    Write-Host "数据处理完成!" -ForegroundColor Green
    Write-Host "========================================" -ForegroundColor Green
    Write-Host ""
    Write-Host "输出文件位置：$OUTPUT_PATH" -ForegroundColor Cyan
    
    # 显示输出文件信息
    if (Test-Path $OUTPUT_PATH) {
        $files = Get-ChildItem -Path $OUTPUT_PATH -Filter "*.csv"
        Write-Host "生成的文件:" -ForegroundColor Cyan
        foreach ($file in $files) {
            $size = [math]::Round($file.Length / 1MB, 2)
            Write-Host "  - $($file.Name) (${size} MB)" -ForegroundColor Gray
        }
    }
} else {
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Red
    Write-Host "任务执行失败!" -ForegroundColor Red
    Write-Host "========================================" -ForegroundColor Red
    exit 1
}
