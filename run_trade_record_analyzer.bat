@echo off
chcp 65001 > nul
setlocal

set "PROJECT_ROOT=%~dp0"
set "JAR_PATH=%PROJECT_ROOT%target\leiganOffline-1.0-SNAPSHOT-jar-with-dependencies.jar"
set "PROJECT_HADOOP_HOME=%PROJECT_ROOT%tools\hadoop"

set "JDBC_URL=%~1"
set "DB_USER=%~2"
set "DB_PASSWORD=%~3"

if "%JDBC_URL%"=="" set "JDBC_URL=jdbc:postgresql://api.pneumaai.cn:5432/saylove02"
if "%DB_USER%"=="" set "DB_USER=postgres"
if "%DB_PASSWORD%"=="" set "DB_PASSWORD=SaySouler@3.1415"

set "SPARK_MODULE_OPTS=--add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED"

if not defined HADOOP_HOME (
    if exist "%PROJECT_HADOOP_HOME%\bin\winutils.exe" (
        set "HADOOP_HOME=%PROJECT_HADOOP_HOME%"
    )
)

echo ========================================
echo TradeRecordAnalyzer Spark job
echo ========================================
echo JDBC URL   : %JDBC_URL%
echo DB User    : %DB_USER%
if defined HADOOP_HOME echo HADOOP_HOME : %HADOOP_HOME%
echo.

if not exist "%JAR_PATH%" (
    echo Missing jar: %JAR_PATH%
    echo Run: mvn clean package -DskipTests
    exit /b 1
)

where spark-submit >nul 2>nul
if %ERRORLEVEL% neq 0 (
    echo spark-submit was not found in PATH
    exit /b 1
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

spark-submit ^
    --class com.penumaai.TradeRecordAnalyzer ^
    --master local[*] ^
    --driver-memory 4g ^
    --executor-memory 2g ^
    --conf "spark.driver.extraJavaOptions=%SPARK_MODULE_OPTS%" ^
    --conf "spark.executor.extraJavaOptions=%SPARK_MODULE_OPTS%" ^
    "%JAR_PATH%" ^
    "%JDBC_URL%" ^
    "%DB_USER%" ^
    "%DB_PASSWORD%"

endlocal
