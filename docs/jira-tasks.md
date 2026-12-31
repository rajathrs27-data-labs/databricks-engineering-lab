# Jira Task Breakdown

The IDs below are suggested for backlog planning.

## Environment setup

### SALES-1: Create Unity Catalog resources

- **Description:** Create or confirm the catalog, schema, and raw-data Volume.
- **Acceptance criteria:** The administrator and project users can locate the
  example resource paths and access the Volume.
- **Priority:** Highest
- **Dependencies:** Workspace access
- **Complexity:** Small

### SALES-2: Configure Databricks development cluster

- **Description:** Configure a Unity-Catalog-compatible cluster or SQL
  warehouse for project development.
- **Acceptance criteria:** A notebook can access Unity Catalog and run Spark
  successfully.
- **Priority:** High
- **Dependencies:** SALES-1
- **Complexity:** Small

## Data ingestion

### SALES-3: Prepare and upload sample CSV

- **Description:** Generate and upload approximately 100 realistic sales
  transactions to the Unity Catalog Volume.
- **Acceptance criteria:** The CSV exists at the configured Volume path and
  contains all required columns.
- **Priority:** High
- **Dependencies:** SALES-1
- **Complexity:** Small

### SALES-4: Build Bronze ingestion notebook

- **Description:** Read the CSV with an explicit schema and write it to a
  Bronze Delta table.
- **Acceptance criteria:** Raw values are preserved, metadata is added, record
  counts are logged, and ingestion is repeatable.
- **Priority:** High
- **Dependencies:** SALES-2, SALES-3
- **Complexity:** Medium

## Data transformation

### SALES-5: Build Silver transformation notebook

- **Description:** Clean, deduplicate, validate, and transform Bronze records.
- **Acceptance criteria:** Invalid records are quarantined and valid records are
  written to Silver.
- **Priority:** High
- **Dependencies:** SALES-4
- **Complexity:** Medium

## Business analytics

### SALES-6: Build Gold aggregation notebook

- **Description:** Create region, category, monthly, top-product, and summary
  analytics.
- **Acceptance criteria:** Required Gold Delta tables exist and SQL and PySpark
  outputs agree.
- **Priority:** High
- **Dependencies:** SALES-5
- **Complexity:** Medium

## Data validation

### SALES-7: Implement data-quality checks

- **Description:** Validate source existence, required fields, business keys,
  values, dates, revenue, and layer counts.
- **Acceptance criteria:** Failures produce clear messages and cannot silently
  pass.
- **Priority:** High
- **Dependencies:** SALES-4, SALES-5
- **Complexity:** Medium

## Pipeline orchestration

### SALES-8: Configure the Databricks Job

- **Description:** Create three dependent tasks for Bronze, Silver, and Gold.
- **Acceptance criteria:** The Bronze task completes before Silver and Silver
  completes before Gold.
- **Priority:** High
- **Dependencies:** SALES-4, SALES-5, SALES-6
- **Complexity:** Medium

## Documentation and testing

### SALES-9: Complete project documentation

- **Description:** Document setup, execution, troubleshooting, and repository
  collaboration.
- **Acceptance criteria:** A new developer can execute the project from the
  README and setup guide.
- **Priority:** Medium
- **Dependencies:** SALES-1 through SALES-8
- **Complexity:** Medium
