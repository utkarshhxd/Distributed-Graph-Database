$ErrorActionPreference = "Stop"

Write-Host "Starting Distributed Graph Database Local Cluster..."

# Create data directories
New-Item -ItemType Directory -Force -Path "data/shard1" | Out-Null
New-Item -ItemType Directory -Force -Path "data/shard2" | Out-Null
New-Item -ItemType Directory -Force -Path "data/shard3" | Out-Null

# Build binaries
Write-Host "Building binaries..."
go build -o shard_server.exe ./cmd/shard_server
go build -o router.exe ./cmd/router

# Start Shard Servers
Write-Host "Starting Shard 1 on :50051 (Leader)"
Start-Process -FilePath "./shard_server.exe" -ArgumentList "-port=50051", "-db=./data/shard1", "-shard=shard1", "-role=LEADER", "-peers=localhost:50052,localhost:50053" -NoNewWindow
Start-Sleep -Seconds 1

Write-Host "Starting Shard 2 on :50052 (Follower)"
Start-Process -FilePath "./shard_server.exe" -ArgumentList "-port=50052", "-db=./data/shard2", "-shard=shard2", "-role=FOLLOWER", "-peers=localhost:50051,localhost:50053" -NoNewWindow

Write-Host "Starting Shard 3 on :50053 (Follower)"
Start-Process -FilePath "./shard_server.exe" -ArgumentList "-port=50053", "-db=./data/shard3", "-shard=shard3", "-role=FOLLOWER", "-peers=localhost:50051,localhost:50052" -NoNewWindow
Start-Sleep -Seconds 2

# Start Router
Write-Host "Starting Query Router on :8080"
Start-Process -FilePath "./router.exe" -ArgumentList "-port=8080", "-shards=localhost:50051,localhost:50052,localhost:50053" -NoNewWindow
Start-Sleep -Seconds 1

Write-Host "Cluster Started! Press Enter to exit and kill processes..."
Read-Host

# Cleanup
Get-Process shard_server -ErrorAction SilentlyContinue | Stop-Process
Get-Process router -ErrorAction SilentlyContinue | Stop-Process
Write-Host "Cluster Stopped."
