@echo off
chcp 65001 >nul
setlocal

REM 设置 Java 和 Maven 的编码
set JAVA_TOOL_OPTIONS=-Dfile.encoding=UTF-8 -Dsun.jnu.encoding=UTF-8
set MAVEN_OPTS=-Dfile.encoding=UTF-8 -Dsun.jnu.encoding=UTF-8

echo ========================================
echo Building with UTF-8 encoding...
echo ========================================
echo.

REM 使用完整路径调用 Maven（如果在 PATH 中）
mvn clean compile -Dfile.encoding=UTF-8 -Dsun.jnu.encoding=UTF-8

if %ERRORLEVEL% EQU 0 (
    echo.
    echo ========================================
    echo Build completed successfully!
    echo ========================================
) else (
    echo.
    echo ========================================
    echo Build failed with error code: %ERRORLEVEL%
    echo ========================================
)

endlocal
