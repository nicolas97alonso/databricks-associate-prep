---
tags: [databricks, notes, cicd]
---

# Deploying assets and bundles (DABs)

## Deploying assets

### Deployment options

| Option | What it is | Best for |
|---|---|---|
| **REST API** | raw HTTP API (e.g. Postman) | **most flexible**, most complex: custom integrations |
| **Databricks CLI** | command line that **wraps the REST API** | **one-off tasks, experimentation, shell scripts**; limited flexibility |
| **Databricks SDKs** | Python, Java, Go, R | **most developer-friendly**: apps, custom jobs, error handling |

**Ease of use:** SDK > CLI > REST API. **Flexibility:** REST API > SDK > CLI.

Legacy deployment: REST API/CLI, Terraform provider, dbx. Modern: **bundles**.

### Declarative Automation Bundles (DABs, formerly Asset Bundles)

**Databricks recommends DABs** for creating, developing, deploying and testing jobs and other resources.
- **What:** **YAML** files describing a project's code, artifacts, resources (jobs, pipelines, notebooks, clusters, models / MLflow) and per-environment configuration = **infrastructure as code**. "**Write code once, deploy everywhere**."
- **Entry point:** **`databricks.yml`**.
- **How:** define everything in `databricks.yml` → **validate** with the **Databricks CLI** → **deploy** to a workspace → **run** the jobs/pipelines.
- **SWE practices DABs support:** **version control** (resources versioned with code in Git), **code review** (resource changes go through **pull requests**), **testing** (run bundles in isolated environments via the CLI), **CI** (GitHub Actions, Azure DevOps automate validate/deploy/run).
- **Workflow:** build locally → commit to the repo → deploy manually to your dev workspace to test → commit triggers the CI/CD pipeline to stage and prod.

> [!warning] Exam trap: CLI order
> **`validate` → `deploy` → `run`**. Validate checks the config, deploy pushes it to the workspace, run starts the job/pipeline.

> [!tip] UI-built jobs can't be reviewed or reproduced. **Job as code** (DABs or the SDK) = version-controlled, parameterized, run by CI/CD → **identical jobs in every environment**.

### `databricks.yml` top-level keys

| Key | Holds |
|---|---|
| `bundle` | **required**; project `name`, metadata |
| `resources` | jobs, pipelines, clusters, MLflow… |
| `targets` | per-environment settings (dev, test/stage, prod) that override top-level settings |
| `variables` | reusable values (like parameters) |
| `include` | other config files (modular bundles) |
| `workspace` | workspace settings (host, paths) |
| `run_as` | identity (user or **service principal**) jobs run as |
| `permissions` | who can access the deployed resources |
| `artifacts` | wheels, libraries to build/reference |
| `sync` | what gets synced between local and workspace |

### Targets, variables and overrides

- **`targets`** (e.g. `dev`, `stage`, `prod`) **override** top-level settings (workspace, resources, variables…).
- Exactly one target can be **`default: true`**. No `-t` → the default target is used.
- Variables are declared under `variables:` (with `default`, `description`…), **overridden per target**, referenced as **`${var.<name>}`**, or set from the CLI with **`--var="name=value"`**.
- **Secrets in CI/CD** (e.g. a DB password): declare a variable under `variables:` and set it through the environment variable **`BUNDLE_VAR_<variable_name>`** (e.g. from GitHub Secrets). The CLI injects it at deploy time, so the secret is never in `databricks.yml` or the code. There is no `bundle encrypt` command.

### Bundle CLI commands

| Command | Does |
|---|---|
| `databricks bundle init` | create a bundle from a template |
| **`databricks bundle validate`** | check the config is correct |
| **`databricks bundle deploy -t <target>`** | deploy to the target's workspace |
| **`databricks bundle run`** | run a job/pipeline in the bundle |
| `databricks bundle destroy` | remove deployed resources |
| `databricks bundle summary` | show what's deployed |
| `databricks bundle generate` | create bundle config from an existing job/pipeline |

> [!warning] Exam trap
> Checking the config in CI before deploying = **`databricks bundle validate`**. There is **no** `bundle verify`.

### Databricks Connect

Run Spark code from a **local IDE** (VS Code + Databricks extension, Python venv) against a Databricks cluster. **PySpark operations run on the cluster**; plain Python (e.g. looping over `collect()` results) **runs on your machine**.
