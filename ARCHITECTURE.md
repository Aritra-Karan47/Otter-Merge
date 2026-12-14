# Otter-Merge Architecture

```mermaid
flowchart TD
    Push["git push / PR merge to main"] --> GHA["GitHub Actions (.github/workflows/deploy-lambda.yml)"]
    GHA --> Build["sam build (Python 3.11 + requirements.txt)"]
    Build --> Deploy["sam deploy (template.yaml + GitHub Secrets)"]
    Deploy --> CFN["AWS CloudFormation (otter-merge-stack)"]

    CFN --> APIGW["API Gateway (HttpApi)"]
    CFN --> WebLambda["OtterMergeFunction (lambda_handler.http_handler)"]
    CFN --> CleanupLambda["OtterCleanupFunction (lambda_handler.cleanup_handler)"]
    CFN --> EB["EventBridge Schedule (rate 1 day)"]
    CFN --> CW["CloudWatch Alarm (Otter5xxAlarm)"]

    APIGW --> WebLambda
    EB --> CleanupLambda
    WebLambda --> FlaskApp["app.py (Flask + apig-wsgi)"]
    CleanupLambda --> CleanupFn["app.run_cleanup()"]
    FlaskApp --> NeonPG["Neon Postgres (DATABASE_URL)"]
    FlaskApp --> NeonS3["Neon S3 (S3_BUCKET / S3_ENDPOINT_URL)"]
    FlaskApp --> Layerbase["Layerbase Redis (LAYERBASE_URL)"]
```

## Components

- **`.github/workflows/deploy-lambda.yml`**: Builds and deploys the SAM stack on pushes to `main` or manual dispatch.
- **`template.yaml`**: AWS SAM / CloudFormation blueprint defining `OtterMergeFunction`, `OtterCleanupFunction`, `HttpApi`, the daily EventBridge schedule, and `Otter5xxAlarm`.
- **`lambda_handler.py`**: Entrypoints `http_handler` (`apig_wsgi`) for API Gateway requests and `cleanup_handler` for scheduled S3/Postgres cleanup.
- **`app.py`**: Stateless Flask application using Neon Postgres (`DATABASE_URL`), Neon S3 (`S3_*`), and Layerbase Redis (`LAYERBASE_URL`).
