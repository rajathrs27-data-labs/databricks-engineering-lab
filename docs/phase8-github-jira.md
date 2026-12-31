# Phase 8: GitHub and Jira Collaboration

## GitHub workflow

Use short-lived feature branches and pull requests.

Example branches:

```text
main
feature/bronze-ingestion
feature/silver-transformation
feature/gold-aggregation
feature/data-quality
feature/job-orchestration
feature/documentation
```

## Create a feature branch

```powershell
git switch main
git pull origin main
git switch -c feature/bronze-ingestion
```

Commit work in focused changes:

```powershell
git add notebooks/01_bronze_ingestion.py docs/phase3-bronze.md
git commit -m "Add Bronze ingestion notebook"
git push -u origin feature/bronze-ingestion
```

Open a pull request to `main`. A reviewer should check:

- No credentials or secrets
- Example values are clearly marked
- Notebook parameters are configurable
- No DBFS root or `/mnt/` paths
- Documentation matches implementation
- Python syntax and JSON configuration validate

## Repository protection

For a shared repository, configure `main` with:

- Pull request required
- At least one review
- No direct pushes
- Status checks required
- Up-to-date branch required

## Databricks Git integration

1. Open **Workspace**.
2. Add a Git Folder.
3. Use the GitHub repository URL.
4. Use a personal access token or Databricks Git credential if required.
5. Switch the Git Folder to a feature branch.
6. Import or sync the `.py` notebooks.
7. Return to `main` after merging the pull request.

Do not store credentials in the repository or notebook source.

## Jira workflow

Use the task breakdown in [Jira Tasks](jira-tasks.md).

Suggested states:

```text
Backlog
Ready
In Progress
In Review
Done
```

## Suggested ownership

| Developer | Responsibility |
|---|---|
| Developer A | Setup, Bronze, GitHub integration |
| Developer B | Silver, Gold, and SQL |
| Both | Data quality, orchestration, testing, documentation |

Assignments are flexible; every pull request should receive review.

## Pull request checklist

- [ ] Acceptance criteria are satisfied
- [ ] Example and actual workspace values are separate
- [ ] No credentials or secrets
- [ ] Bronze/Silver/Gold behavior is documented
- [ ] Invalid records are handled explicitly
- [ ] SQL and PySpark outputs agree
- [ ] Python syntax is validated
- [ ] Databricks execution results are not fabricated
