Write-Host "==========================================" -ForegroundColor Cyan
Write-Host "  Crypto Market Monitor - Real-Time App" -ForegroundColor Cyan
Write-Host "==========================================" -ForegroundColor Cyan

Set-Location $PSScriptRoot

Write-Host "`n[1/6] Verification de Docker..."
try {
    docker --version | Out-Null
} catch {
    Write-Host "ERREUR: Docker n'est pas installe ou pas lance." -ForegroundColor Red
    Read-Host "Appuie sur Entree pour quitter"
    exit
}

Write-Host "`n[2/6] Lancement de Kafka + MongoDB..."
docker compose up -d

Write-Host "`n[3/6] Installation des dependances Python..."
python -m pip install -r requirements.txt

Write-Host "`n[4/6] Lancement des services Python..."
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot'; python producer_binance.py"
Start-Sleep -Seconds 2

Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot'; python producer_coinbase.py"
Start-Sleep -Seconds 2

Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot'; python consumer_analytics.py"
Start-Sleep -Seconds 2

Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot'; python -m uvicorn api:app --reload"
Start-Sleep -Seconds 4

Write-Host "`n[5/6] Ouverture du dashboard..."
Start-Process "$PSScriptRoot\frontend\index.html"

Write-Host "`n[6/6] Projet lance avec succes." -ForegroundColor Green
Write-Host "Dashboard: frontend/index.html"
Write-Host "API:       http://localhost:8000/stats"
Write-Host "Health:    http://localhost:8000/health"

Write-Host "`nPour arreter Docker apres la demo:"
Write-Host "docker compose down" -ForegroundColor Yellow

Read-Host "`nAppuie sur Entree pour fermer ce launcher"
