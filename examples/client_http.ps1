$ErrorActionPreference = 'Stop'

Write-Host 'Creating topic test'
Invoke-RestMethod -Method POST -Uri http://localhost:8080/topics -ContentType 'application/json' -Body (@{ name = 'test' } | ConvertTo-Json)

Write-Host 'Producing hello'
Invoke-RestMethod -Method POST -Uri http://localhost:8080/produce -ContentType 'application/json' -Body (@{ topic = 'test'; message = 'hello' } | ConvertTo-Json)

Write-Host 'Consuming from offset 0'
Invoke-RestMethod -Method GET -Uri 'http://localhost:8080/consume?topic=test&offset=0&max=10' | ConvertTo-Json -Compress


