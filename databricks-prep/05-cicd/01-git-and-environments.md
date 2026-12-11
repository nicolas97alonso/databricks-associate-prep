---
tags: [databricks, notes, cicd]
---

# Software engineering, environments and Git

## Software engineering and DevOps

### Software engineering best practices

| Practice | What it means |
|---|---|
| **Coding practices** | **readability**, consistent **naming conventions**, **modular design** (small reusable functions). Linting tools help. |
| **Document code** | maintainability, collaboration, knowledge transfer |
| **Automated testing** | **unit tests** (one unit, isolated) + **integration tests** (components together) |
| **Version control & code review** | Git tracks changes/history/rollback; reviews catch bugs early and enforce standards |
| **CI/CD** | CI = commit, build, test often in a shared repo. CD = release to prod after tests pass. |
| **Isolated environments** | don't change prod code directly. In Databricks: **multiple workspaces** (one per env) or **one workspace + multiple catalogs** |

**Databricks tools for this:** Workspaces (develop + run unit tests in notebooks or files), **Git folders** (version control), **Unity Catalog** (isolate environments, access), **deployment tools** (CI/CD).

### DevOps, DataOps, MLOps

**DevOps** = software engineering best practices + IT operations → collaboration between dev and ops to automate and deliver faster.
Benefits: **faster deployments, improved collaboration, enhanced reliability, better scalability**.

**Lifecycle (8 steps, continuous loop):** **Plan → Code → Build → Test → Release → Deploy → Operate → Monitor**.

| | Focus | Key points |
|---|---|---|
| **DevOps** | software dev + IT ops | automate CI/CD, continuous testing, version control, production-grade jobs, orchestration, monitor systems |
| **DataOps** | quality data pipelines | optimize processing, centralize discovery/governance (UC), **lineage**, monitor **data quality**, collaboration |
| **MLOps** | ML models | model code as software, models as data, model lifecycle, monitor model performance. Not tested in §5. |

**DataOps = DevOps for data engineering.**

### CI and CD

**CI/CD** = a subset of DevOps that automates integration, testing and delivery in short, frequent cycles.
- **CI** covers planning, development, environment management, **testing**. Developers **regularly merge** into a central repo and **automated tests** run; failing code doesn't get in. The **branching strategy** decides how.
  Benefits: early issue detection, faster development, better collaboration and code quality, automated validation.
- **CD** covers release, deployment, operation, monitoring.

| | What happens after tests pass |
|---|---|
| **Continuous Delivery** | changes go **automatically to staging / pre-prod**; deploy to prod **manually** at any time |
| **Continuous Deployment** | **fully automated**: every passing change goes straight to prod (needs very good tests) |

**Why CD:** faster time to market, collaboration, scalability, **consistency across workspaces/environments**, automated deployments.

---

## Environments (dev / stage / prod)

| Environment data | Characteristics |
|---|---|
| **Dev** | small **static** subset of prod; **anonymized or synthetic**; fast development + testing; protects privacy |
| **Stage** | mirrors prod **structure and volume**, typically static; anonymized / scrubbed; realistic testing |
| **Prod** | live, real user data, continuously updated; high security, privacy, compliance |

**Isolating environments** (minimum = "Dev & Stage" + "Prod"):
- **Workspace isolation**: one workspace per environment (also separates storage).
- **Unity Catalog isolation**: one **catalog per environment** (`dev` / `stage` / `prod`), separate storage at catalog level, and **UC access control** so users only see what they're allowed to.

**Same code everywhere:** only configuration (e.g. a `target` / catalog variable) changes between environments.

**Example architecture:** catalogs `dev`, `stage`, `prod`; a **Lakeflow Job** runs **unit tests → SDP pipeline → visualization**; unit + integration tests run as code moves through each stage. Pipeline: ingest daily incremental CSV → **bronze**; clean → **silver**; aggregate → **gold** for consumers. Assets: notebooks, SDP, Lakeflow Jobs, compute.

---

## Git folders

### Version control with Git

**Problems without version control:** development silos, lower quality (duplicated code, inconsistent standards), unstable versioning (hard to track/revert/audit), risky frequent updates, hard to scale (branching, merging, CI/CD).

**Branching** enables CI: changes get version control and quality checks before merging to `main`. Example strategy: **Gitflow** (branches for features, releases, hotfixes).

**Git providers:** GitHub, GitLab, Bitbucket, Azure DevOps. **Git benefits:** collaboration, version control, branching and merging, distributed, open source.

### Databricks Git folders (formerly Repos)

A workspace folder **linked to a remote Git repo** = a **visual Git client** in the workspace (plus an API) for common operations with common providers. In the UI you can:
1. **Clone**: paste the HTTPS URL into *Create Git folder*; the provider is detected automatically.
2. **Commit & push**: stage, message, push without a terminal.
3. **Pull**: get teammates' new commits.
4. **Manage branches**: create/switch (e.g. `main`, `dev`).
5. **Visual diff**: review changes before committing.

**Typical flow:** link Git account → create Git folder (clone) → create branch → commit + push → **pull request** (opened in the Git provider) → review + merge.

- **Use cases:** collaborative ETL/ML development, source-controlled SQL, CI/CD deployments.
- **Repos API**: create/update/delete repos, run Git operations, and pick Git versions for jobs **programmatically** → CI/CD.
- **Arbitrary files** (`.py`, `.yml`, `.txt`, `.csv`…): Python/R files as packages, **relative imports**, build packages from the same repo.

| | Notebook version history | **Git folders** |
|---|---|---|
| Scope | **one notebook only** | whole project |
| Branching | **no** | yes |
| CI/CD | no | yes |
| Tracking | basic | full Git history, diff, PRs |

### Connecting Git (auth)

Two options: the **Databricks GitHub App** or a **personal access token (PAT)**.

**GitHub PAT setup:**
1. **GitHub:** Settings → Developer settings → Personal access tokens → **fine-grained** or **classic** → Generate new token (set repo permissions, copy it).
2. **Databricks:** profile menu → **Settings** → **Developer** → **Linked accounts** → GitHub → paste the token.

The PAT **authenticates Databricks to run Git operations (clone, push, pull) on your behalf**.
