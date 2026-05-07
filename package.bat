@echo off
chcp 65001 >nul
set JAVA_TOOL_OPTIONS=-Dfile.encoding=UTF-8
set MAVEN_OPTS=-Dfile.encoding=UTF-8 -Dsun.jnu.encoding=UTF-8

echo ========================================
echo Building and packaging with UTF-8 encoding...
echo ========================================

mvn clean package -Dfile.encoding=UTF-8 -Dsun.jnu.encoding=UTF-8

if %ERRORLEVEL% EQU 0 (
    echo.
    echo Package completed successfully!
) else (
    echo.
    echo Package failed with error code: %ERRORLEVEL%
)
