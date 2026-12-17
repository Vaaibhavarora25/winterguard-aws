# Deploying WinterGuard AWS (Zero-Install CloudShell or Local SAM CLI)

Local Windows machines without `aws` or `sam` CLI installed can deploy the entire SAM stack in ~5 minutes using **AWS CloudShell** directly in your browser (or locally once `aws` + `sam` CLI are installed).

## Option A: Zero-Install Browser Deployment via AWS CloudShell

1. Sign in to AWS Console (`ap-south-1` Mumbai recommended) and open **AWS CloudShell** (both `git` and `sam` are preinstalled).
2. Clone and deploy:
   ```bash
   git clone https://github.com/Vaaibhavarora25/winterguard-aws.git
   cd winterguard-aws
   sam build --template-file infra/template.yaml
   sam deploy --stack-name winterguard-aws --region ap-south-1 --capabilities CAPABILITY_IAM --resolve-s3 --guided
   ```
3. Copy the printed `ApiEndpoint` CloudFormation output URL and run a live telemetry smoke test:
   ```bash
   curl -X POST "<ApiEndpoint>/api/telemetry" \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: cloud-smoke-1" \
     -d '{"ward_id":"ward-anand-vihar","ward_name":"Anand Vihar","district":"East Delhi","aqi":472,"pm25":339.8,"temp_c":2.1,"temp_departure_c":-6.8,"vulnerable_count":1450,"grid_load_pct":92.4}'
   ```

## Option B: Local PowerShell Deployment

```powershell
.\scripts\deploy_aws.ps1 -StackName winterguard-aws -Region ap-south-1
```

## Live AWS Verification Proof to Capture for Judges

1. Open the deployed `<ApiEndpoint>` or DynamoDB `WinterGuardStateTable` in AWS Console showing committed `IDEM#...` and `SHELTER#...` items.
2. Run `AWS_MODE=live` locally or via SAM against the deployed DynamoDB table to record the 100-worker shelter allocation check with zero over-allocations.
