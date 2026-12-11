---
tags: [databricks, notes, platform]
---

# Compute and notebooks

## Compute

### Compute types

A cluster = **1 driver node** (coordinates the work) + **worker nodes** (do the work).

| | **Serverless** | **Classic: all-purpose (interactive)** | **Classic: job cluster** | **SQL warehouse** |
|---|---|---|---|---|
| Managed by | Databricks (in its account, from its pool) | Customer (runtime, VM types, nodes, autoscaling) | Customer | Serverless by default |
| Created | On demand | Manually | **Automatically when a scheduled job runs** | Auto start/stop |
| Ends | Managed for you | Persists until terminated | **Terminates when the job ends** | Auto stop |
| Start-up | **Fastest** (see performance mode below) | Cloud VM start-up | Cloud VM start-up | — |
| Billing | **Pay per use, no idle cost**; single DBU bill | **Most expensive** (idle time too) | **~50% cheaper**, no idle cost | — |
| Fits | **Most production**, simplest admin | **Dev, interactive, ad-hoc** exploration; can be **shared** | **Automated production** jobs, isolated per job | **SQL, dashboards, BI** |
| Limitation | **More restricted**: no VM or runtime choice | Costly, limited scalability, availability issues → **not for production** | **Cloud start-up latency** + maintenance | SQL only |

- **Serverless** extras: **Photon on by default**, auto-scaling, **lower TCO**, reliability (shielded from cloud disruptions).
- **Job clusters** can be **reused across tasks** of the same job.
- **SQL warehouse**: high concurrency + autoscaling.

> [!warning] Exam trap: Auto Stop vs auto-termination
> Idle **SQL warehouse** → **Auto Stop** (stops after N minutes of inactivity). Idle **cluster** → **auto-termination**. Same idea, different name per compute type.

> [!warning] Exam trap: job compute vs serverless
> Nightly ETL on shared all-purpose compute, with contention from interactive users, idle cost, and a need for a **specific runtime version and libraries** per run → **job compute**: isolated per run, terminates at the end, and you pick the runtime. Serverless gives no runtime/VM choice, so it doesn't fit a "specific runtime" requirement.

- **Per-task compute:** each task in a job can use its own compute (tasks can share one or differ).

### Pricing: Classic vs Serverless

| | Cost components |
|---|---|
| **Classic** | DBUs (to Databricks) + infrastructure (to the cloud: VMs, network, security) + operational overhead (deploy/maintain/monitor) |
| **Serverless** | **Single DBU bill** that includes infra + operational cost → lower **TCO**, fully managed, auto-scaling |

### Serverless performance mode

Applies **only to serverless tasks**.

| Mode | Setting | Behaviour | Use for |
|---|---|---|---|
| **Standard** | *Performance optimized* **OFF** | Cost-efficient, **4–6 min** start | Non-urgent workloads |
| **Performance optimized** | *Performance optimized* **ON** | Faster start and execution | Time-sensitive workloads |

### Classic cluster settings

| Setting | What to know |
|---|---|
| **Single node** | Only a driver; it does the work itself (it can still parallelize). For **light** workloads that don't need distribution. **Not meant for sharing.** |
| **Multi node** | Driver splits tasks across workers for parallel execution. |
| **Access mode** | Security setting: who can use the cluster and what data they can reach. See [[#Access modes|Access modes]]. |
| **Databricks Runtime** | The software on the cluster: Apache Spark + supporting libraries. **Runtime ML** adds popular ML libraries. **Photon** = optional faster engine on top. |
| **Auto-termination** | Stops the cluster after **X minutes of inactivity** (saves idle cost). Default **120 min** for single node and standard clusters; allowed range **10–43,200 min**. |
| **Autoscaling** (multi node) | You set **min and max workers**; Databricks scales between them with the load. Workers can be **spot instances**. |
| **VM type** | General purpose, memory optimized, compute optimized, storage optimized, GPU accelerated. |
| **Cluster policy** | Admin template that **restricts** which cluster configs users or groups can create. |

**Spot instances are for worker nodes only**: spot VMs are cheap but the cloud provider **can take them back at any time**. Losing a worker is recoverable; losing the **driver** loses the whole cluster.

### Access modes

| Mode | Users | Languages |
|---|---|---|
| **Dedicated** (formerly **Single user**) | One user | Python, SQL, Scala, R |
| **Standard** (formerly **Shared**) | Many users, isolated | Python, SQL. **Premium tier only** |
| **No Isolation Shared** | Many users, **no isolation** | Python, SQL, Scala, R |

Older questions may say **high-concurrency cluster** for a shared, multi-user cluster.

### Picking compute

| Scenario | Pick |
|---|---|
| Interactive notebook exploration, several people | **All-purpose** cluster (classic) or serverless |
| Scheduled production job, need control of runtime/VMs | **Job cluster** |
| Production job, want fast start + least admin | **Serverless** |
| Serverless job that is not urgent, minimize cost | Serverless **Standard** performance mode |
| SQL, dashboards, BI | **SQL warehouse** |
| Many analysts, ad hoc SQL all day, fast start, concurrency, no oversized clusters | **Serverless SQL warehouse with autoscaling** (not a job cluster, fixed all-purpose or single node) |
| Small, non-distributed work for one person | **Single node** |
| Stop paying for an idle classic cluster | **Auto-termination** |
| Admins must limit what users can configure | **Cluster policy** |

### Databricks SQL

Part of the platform for analytics and reporting on lakehouse data, for analysts, business users and data scientists.
- Pieces: **SQL warehouse** (**provisioned** or **serverless**), **SQL editor**, **dashboards**, **alerts**, **Genie** (ask questions in natural language).
- A data engineer configures the warehouses, alerts and schedules.

---

## Notebooks

### Magic commands and `dbutils`

| Magic | Does |
|---|---|
| `%python` `%sql` `%scala` `%r` | Switch the language **for one cell** |
| `%md` | Markdown, to document the notebook |
| `%fs` | File system commands |
| `%sh` | Shell commands, **on the driver node only** |
| `%pip` | Install Python libraries |
| `%run` | Include/import **another notebook** into the current one: it runs inline, so its **variables and functions** are then available |

`dbutils` (Databricks Utilities) groups:
- **file system**: `dbutils.fs`
- **notebook workflow**: `dbutils.notebook`
- **widgets**: `dbutils.widgets`
- **secrets**: `dbutils.secrets`
- `%fs ls /path` = `dbutils.fs.ls("/path")`. `dbutils.help()` lists the groups, `dbutils.fs.help("cp")` explains one command.
- Task values (`dbutils.jobs.taskValues`): [[04-lakeflow-jobs/03-parameters-task-values#Task Values (runtime communication between tasks)|Task Values (runtime communication between tasks)]].
