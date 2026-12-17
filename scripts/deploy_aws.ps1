param(
  [string]$StackName = "winterguard-aws",
  [string]$Region = "ap-south-1"
)

$ErrorActionPreference = "Stop"

foreach ($tool in @("aws", "sam")) {
  if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) {
    throw "Required CLI '$tool' is not installed on PATH. See docs/AWS_DEPLOY_GUIDE.md for zero-install AWS CloudShell instructions."
  }
}

Write-Host "Building AWS SAM package..."
sam build --template-file infra/template.yaml
if ($LASTEXITCODE -ne 0) { throw "sam build failed" }

Write-Host "Deploying stack '$StackName' in $Region..."
sam deploy `
  --stack-name $StackName `
  --region $Region `
  --capabilities CAPABILITY_IAM `
  --resolve-s3 `
  --no-confirm-changeset
if ($LASTEXITCODE -ne 0) { throw "sam deploy failed" }

$apiUrl = aws cloudformation describe-stacks `
  --stack-name $StackName `
  --region $Region `
  --query "Stacks[0].Outputs[?OutputKey=='ApiEndpoint'].OutputValue" `
  --output text

Write-Host "Live API Endpoint: $apiUrl"
if ($apiUrl) {
  $body = @{
    ward_id = "ward-anand-vihar"
    ward_name = "Anand Vihar"
    district = "East Delhi"
    aqi = 472
    pm25 = 339.8
    temp_c = 2.1
    temp_departure_c = -6.8
    wind_kmh = 3.1
    vulnerable_count = 1450
    grid_load_pct = 92.4
  } | ConvertTo-Json
  $resp = Invoke-RestMethod -Uri "$($apiUrl.TrimEnd('/'))/api/telemetry" -Method Post -ContentType "application/json" -Headers @{ "Idempotency-Key" = "smoke-deploy-001" } -Body $body
  Write-Host "Live Smoke Check OK -> incident_id=$($resp.incident_id) grap_stage=$($resp.grap_stage)"
}
