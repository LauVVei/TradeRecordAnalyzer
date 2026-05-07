@echo off
setlocal

set "INPUT_PATH=test.data"
set "OUTPUT_PATH=output/stock_analysis_result"
set "CONFIG_PATH=output_fields.conf"
set "PROJECT_HADOOP_HOME=%~dp0tools\hadoop"
set "SPARK_MODULE_OPTS=--add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED"

if not defined HADOOP_HOME (
    if exist "%PROJECT_HADOOP_HOME%\bin\winutils.exe" (
        set "HADOOP_HOME=%PROJECT_HADOOP_HOME%"
    )
)

if "%~1"=="" (
    set "USE_CONFIG=%CONFIG_PATH%"
) else if "%~1"=="none" (
    set "USE_CONFIG="
) else (
    set "USE_CONFIG=%~1"
)

echo ========================================
echo StockAnalysisSpark job
echo ========================================
echo Input Path  : %INPUT_PATH%
echo Output Path : %OUTPUT_PATH%
if defined USE_CONFIG (
    echo Config File : %USE_CONFIG%
) else (
    echo Config File : none
)
if defined HADOOP_HOME echo HADOOP_HOME : %HADOOP_HOME%
echo ========================================

where mvn >nul 2>&1
if %ERRORLEVEL% EQU 0 (
    call mvn clean package -DskipTests
    if %ERRORLEVEL% NEQ 0 exit /b 1
)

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

if defined USE_CONFIG (
    set "RUN_CMD=spark-submit --class com.penumaai.StockAnalysisSpark --master local[*] --conf ""spark.driver.extraJavaOptions=%SPARK_MODULE_OPTS%"" --conf ""spark.executor.extraJavaOptions=%SPARK_MODULE_OPTS%"" target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar %INPUT_PATH% %OUTPUT_PATH% %USE_CONFIG%"
) else (
    set "RUN_CMD=spark-submit --class com.penumaai.StockAnalysisSpark --master local[*] --conf ""spark.driver.extraJavaOptions=%SPARK_MODULE_OPTS%"" --conf ""spark.executor.extraJavaOptions=%SPARK_MODULE_OPTS%"" target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar %INPUT_PATH% %OUTPUT_PATH%"
)

%RUN_CMD%

pause
