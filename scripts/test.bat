@echo off

set CONNECTIONS=%1
set DURATION=%2

if "%CONNECTIONS%"=="" set CONNECTIONS=20
if "%DURATION%"=="" set DURATION=30

echo connections=%CONNECTIONS%
echo duration=%DURATION%

autocannon -c %CONNECTIONS% -d %DURATION% -m POST http://localhost:3000/products/stock-in ^
  -H "Content-Type: application/json" ^
  -b "{\"sku\":\"SKU-LOAD-001\",\"name\":\"Load Test Product\",\"quantity\":1,\"notifyEmails\":[\"test@example.com\"]}"