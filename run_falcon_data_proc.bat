@echo off
setlocal enabledelayedexpansion

set "PROJECT_ROOT=%~dp0"
set "INPUT_PATH=%~1"
set "OUTPUT_PATH=%~2"
set "LOOKBACK_STEPS=%~3"
set "PROJECT_HADOOP_HOME=%PROJECT_ROOT%tools\hadoop"
set "SPARK_MODULE_OPTS=--add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED"

if not defined HADOOP_HOME (
    if exist "%PROJECT_HADOOP_HOME%\bin\winutils.exe" (
        set "HADOOP_HOME=%PROJECT_HADOOP_HOME%"
    )
)

if "%INPUT_PATH%"=="" set "INPUT_PATH=%PROJECT_ROOT%stock_analysis_result.csv"
if "%OUTPUT_PATH%"=="" set "OUTPUT_PATH=%PROJECT_ROOT%output\falcon_tst_training_data"
if "%LOOKBACK_STEPS%"=="" set "LOOKBACK_STEPS=20"

set "JAR_PATH=%PROJECT_ROOT%target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar"

if not exist "%INPUT_PATH%" exit /b 1
if not exist "%JAR_PATH%" exit /b 1

where spark-submit >nul 2>nul
if %ERRORLEVEL% neq 0 exit /b 1

if not defined HADOOP_HOME (
    echo Missing HADOOP_HOME on Windows
    echo Put winutils.exe at:
    echo   %PROJECT_HADOOP_HOME%\bin\winutils.exe
    echo or set HADOOP_HOME to a Hadoop directory with bin\winutils.exe
    exit /b 1
)

if not exist "%HADOOP_HOME%\bin\winutils.exe" (
    echo Missing file: %HADOOP_HOME%\bin\winutils.exe
    exit /b 1
)

spark-submit ^
    --class com.penumaai.StockIndexFalconDataProc ^
    --master local[*] ^
    --driver-memory 4g ^
    --executor-memory 2g ^
    --conf "spark.driver.extraJavaOptions=%SPARK_MODULE_OPTS%" ^
    --conf "spark.executor.extraJavaOptions=%SPARK_MODULE_OPTS%" ^
    --conf "spark.sql.legacy.timeParserPolicy=LEGACY" ^
    --conf "spark.sql.shuffle.partitions=4" ^
    --conf "spark.default.parallelism=4" ^
    "%JAR_PATH%" ^
    "%INPUT_PATH%" ^
    "%OUTPUT_PATH%" ^
    "%LOOKBACK_STEPS%"

endlocal
