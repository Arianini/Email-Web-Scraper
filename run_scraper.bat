@echo off
setlocal enabledelayedexpansion

REM Revised run_scraper.bat with enhanced error handling and debugging

echo ========================================
echo   DISTRIBUTED EMAIL WEB SCRAPER
echo   DLSU STDISCM Project - REVISED
echo ========================================
echo.

REM Check if Docker is running
echo [INFO] Checking Docker status...
docker version >nul 2>&1
if !errorlevel! neq 0 (
    echo [ERROR] Docker is not running!
    echo Please start Docker Desktop and try again.
    echo.
    pause
    exit /b 1
)
echo [OK] Docker is running.
echo.

REM Default values
set DEFAULT_URL=https://www.dlsu.edu.ph
set DEFAULT_TIME=3
set DEFAULT_NODES=3

REM Get user input with validation
echo Enter scraping parameters (press Enter for defaults):
echo.

:get_url
set /p URL="Website URL [!DEFAULT_URL!]: "
if "!URL!"=="" set URL=!DEFAULT_URL!

:get_time
set /p TIME="Scraping time in minutes [!DEFAULT_TIME!]: "
if "!TIME!"=="" set TIME=!DEFAULT_TIME!
if !TIME! lss 1 (
    echo [WARNING] Time must be at least 1 minute. Using default.
    set TIME=!DEFAULT_TIME!
)

:get_nodes
set /p NODES="Number of worker nodes [!DEFAULT_NODES!]: "
if "!NODES!"=="" set NODES=!DEFAULT_NODES!
if !NODES! lss 1 (
    echo [WARNING] Must have at least 1 worker. Using default.
    set NODES=!DEFAULT_NODES!
)
if !NODES! gtr 3 (
    echo [WARNING] Maximum 3 workers supported. Using 3.
    set NODES=3
)

echo.
echo ========================================
echo Configuration Summary:
echo   Target URL: !URL!
echo   Duration: !TIME! minute(s)
echo   Workers: !NODES! node(s)
echo   Expected Runtime: ~!TIME! minutes
echo ========================================
echo.

set /p CONFIRM="Start scraping with these settings? (Y/N): "
if /i "!CONFIRM!" neq "Y" (
    echo [INFO] Operation cancelled by user.
    pause
    exit /b 0
)

REM Create and clean output directory
echo [INFO] Preparing output directory...
if exist output rmdir /s /q output 2>nul
mkdir output 2>nul

REM Stop any existing containers
echo [INFO] Cleaning up existing containers...
docker-compose down --remove-orphans >nul 2>&1

REM Build containers
echo [INFO] Building Docker containers...
echo This may take a few minutes for the first run...
docker-compose build --no-cache
if !errorlevel! neq 0 (
    echo [ERROR] Failed to build Docker containers!
    echo Check Docker Desktop and try again.
    pause
    exit /b 1
)
echo [OK] Containers built successfully.
echo.

REM Create docker-compose override file
echo [INFO] Creating configuration...
(
echo services:
echo   master:
echo     command: python master_node.py --url "!URL!" --time !TIME! --nodes !NODES!
) > docker-compose.override.yml

echo [INFO] Starting distributed scraping session...
echo.
echo ==========================================
echo  SCRAPING IN PROGRESS - DO NOT CLOSE
echo ==========================================
echo.
echo Target: !URL!
echo Duration: !TIME! minute(s)
echo Workers: !NODES!
echo.
echo The scraper will automatically stop after !TIME! minute(s).
echo Watch the logs below for progress updates...
echo.

REM Start appropriate containers based on worker count
if "!NODES!"=="1" (
    echo [INFO] Starting with 1 worker...
    docker-compose up --abort-on-container-exit master worker1
) else if "!NODES!"=="2" (
    echo [INFO] Starting with 2 workers...
    docker-compose up --abort-on-container-exit master worker1 worker2
) else (
    echo [INFO] Starting with 3 workers...
    docker-compose up --abort-on-container-exit master worker1 worker2 worker3
)

set DOCKER_EXIT_CODE=!errorlevel!

REM Clean up override file
if exist docker-compose.override.yml del docker-compose.override.yml

echo.
echo ==========================================
echo  SCRAPING SESSION COMPLETED
echo ==========================================
echo.

REM Check if scraping was successful
if !DOCKER_EXIT_CODE! neq 0 (
    echo [WARNING] Containers exited with errors.
    echo.
    echo Checking logs for issues...
    echo.
    echo === MASTER NODE LOGS ===
    docker logs scraper-master --tail 20
    echo.
    echo === WORKER NODE LOGS ===
    docker logs scraper-worker1 --tail 10
    echo.
)

REM Copy output files from master container
echo [INFO] Retrieving results from containers...
docker cp scraper-master:/app/output/. ./output/ 2>nul

REM Display results
echo [INFO] Checking results...
set FOUND_FILES=0

for %%f in (output\*.csv) do (
    if exist "%%f" (
        set FOUND_FILES=1
        echo [OK] Email CSV file: %%~nxf
    )
)

for %%f in (output\*.txt) do (
    if exist "%%f" (
        set FOUND_FILES=1
        echo [OK] Statistics file: %%~nxf
    )
)

if !FOUND_FILES! equ 1 (
    echo.
    echo ==========================================
    echo  RESULTS SUMMARY
    echo ==========================================
    
    REM Find and display the latest statistics file
    for /f "delims=" %%f in ('dir /b /od output\statistics_*.txt 2^>nul') do set LATEST_STATS=%%f
    
    if defined LATEST_STATS (
        echo.
        type "output\!LATEST_STATS!"
        echo.
    )
    
    REM Count emails in CSV
    for /f "delims=" %%f in ('dir /b /od output\emails_*.csv 2^>nul') do set LATEST_CSV=%%f
    if defined LATEST_CSV (
        for /f %%i in ('find /c /v "" ^< "output\!LATEST_CSV!"') do (
            set /a EMAIL_COUNT=%%i-1
            if !EMAIL_COUNT! gtr 0 (
                echo [SUCCESS] Found !EMAIL_COUNT! unique email addresses!
            )
        )
    )
    
    echo.
    echo Files saved in the 'output' folder:
    dir /b output\*.*
    echo.
    echo [SUCCESS] Scraping completed successfully!
    
) else (
    echo.
    echo [ERROR] No output files were generated!
    echo.
    echo Possible issues:
    echo   - No emails found on the website
    echo   - Network connectivity problems
    echo   - Website blocking the scraper
    echo   - Docker container issues
    echo.
    echo Check the container logs above for more details.
    echo.
    echo To debug, try running with a shorter time (1-2 minutes) first.
)

REM Clean up containers
echo [INFO] Cleaning up containers...
docker-compose down --remove-orphans >nul 2>&1

echo.
echo ==========================================
echo Session completed. Press any key to exit.
echo ==========================================
pause