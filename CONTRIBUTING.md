# Contributing

## Branching

- Create a short-lived branch from `main`
- Use a descriptive feature name
- Open a pull request for review
- Keep changes focused on one Jira task

## Before a pull request

Run local syntax validation for changed Python files:

```powershell
python -m py_compile notebooks/01_bronze_ingestion.py notebooks/02_silver_transformation.py notebooks/03_gold_aggregation.py tests/data_quality_checks.py
```

Validate the Job JSON:

```powershell
Get-Content -Raw databricks-job.json | ConvertFrom-Json | Out-Null
```

## Secrets

Never commit passwords, personal access tokens, API keys, or storage
credentials.
