@echo off
chcp 65001 > nul
setlocal enabledelayedexpansion

REM 设置 Java 编码环境变量（必须在启动前设置）
set JAVA_TOOL_OPTIONS=-Dfile.encoding=UTF-8
set _JAVA_OPTIONS=-Dfile.encoding=UTF-8

REM 设置 JAVA_HOME
set JAVA_HOME=D:\windows\java\jdk\jdk-17.0.2

REM 项目目录
set PROJECT_DIR=%~dp0

echo ============================================================
echo 鹰序大模型 (Falcon TST) 批量预测启动脚本
echo ============================================================
echo.

REM 解析参数
set CSV_DIR=%~1
set BATCH_SIZE=%~2
set OUTPUT_PATH=%~3

if "%CSV_DIR%"=="" set CSV_DIR=.
if "%BATCH_SIZE%"=="" set BATCH_SIZE=0
if "%OUTPUT_PATH%"=="" set OUTPUT_PATH=batch_prediction_result.csv

echo 配置:
echo   CSV 目录：%CSV_DIR%
echo   每批数量：%BATCH_SIZE% (0=不限制)
echo   输出文件：%OUTPUT_PATH%
echo ============================================================
echo.

REM 构建 classpath
set CLASSPATH=%PROJECT_DIR%target\classes

REM 添加依赖 jar 包
for %%i in ("%PROJECT_DIR%target\dependency\*.jar") do (
    set CLASSPATH=!CLASSPATH!;%%i
)

REM 使用 Java 直接运行（避免 Maven 编码问题）
"%JAVA_HOME%\bin\java.exe" ^
    -Dfile.encoding=UTF-8 ^
    -cp "%CLASSPATH%" ^
    com.penumaai.StockBatchPredictor ^
    "%CSV_DIR%" "%BATCH_SIZE%" "%OUTPUT_PATH%"

echo.
echo 处理完成！
pause
