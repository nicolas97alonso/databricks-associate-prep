---
tags: [databricks, overview, cicd]
---

# §5 CI/CD

> [!summary] TL;DR
> **10% of the exam (≈ 5 of 45 questions).** Moving code from dev to prod: branches and commits in Git folders, unit and integration tests, and Declarative Automation Bundles deployed per environment with the Databricks CLI.

## [[05-cicd/01-git-and-environments|Software engineering, environments and Git]]
- **CI** = merge often + automated tests. **Continuous delivery** = automatic to staging, manual to prod. **Continuous deployment** = automatic all the way to prod.
- The same code runs in every environment; only configuration (e.g. the target catalog) changes. Isolate environments with one **workspace** or one **catalog** per environment.
- **Git folders** (formerly Repos): clone, branch, commit and push, pull, visual diff in the UI. Pull requests are opened in the Git provider. Auth = GitHub App or PAT.
- Notebook version history = one notebook, no branching, no CI/CD. Git folders = the whole project.

## [[05-cicd/02-testing|Modular code and testing]]
- Put logic in small functions in a module (`src/`), imported by both the pipeline and the tests.
- Testing pyramid: **unit** (base: fast, cheap) → **integration** → **system** (top).
- Unit test: input from `spark.createDataFrame` → call the function → `assertDataFrameEqual` (`assertSchemaEqual` for the schema only), from `pyspark.testing.utils`. pytest runs functions named `test_*`.
- Integration test, method 1: test materialized views with expectations inside the pipeline, dev and stage only, results in the event log.
- Integration test, method 2: a job that runs unit tests first (a failure stops the job before the pipeline) → the pipeline without expectations → notebook tasks that validate the output.
- Expectation syntax: [[03-transformation/04-data-quality-expectations|§3 Data quality with expectations]].

## [[05-cicd/03-bundles-dabs|Deploying assets and bundles (DABs)]]
- Deployment tools: REST API (most flexible) · CLI (wraps the REST API, for scripts) · SDK (most developer-friendly).
- **Bundle** = YAML in `databricks.yml` (the `bundle` key is required) describing jobs, pipelines and code.
- CLI order: **`validate` → `deploy` → `run`**. There is no `bundle verify`.
- `targets` override top-level settings. One target is `default: true`. Deploy to another with `deploy -t <target>`.
- Variables: declared under `variables`, used as `${var.<name>}`, overridden per target or with `--var="name=value"`. Secret in CI → env var **`BUNDLE_VAR_<name>`**.
- `run_as` = the identity jobs run as (a user or a service principal).
- Databricks Connect: PySpark runs on the cluster, plain Python runs on your machine.
