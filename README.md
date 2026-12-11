# databricks — exam prep workspace

This folder holds everything for my **Databricks Certified Data Engineer Associate** exam prep. Exam version: **May 4, 2026**. Exam date: **2026-12-15**.

> **If you are an AI assistant reading this: start here.** This README is the entry point describing the workflow, folder layout, and current status. The study content lives in the `databricks-prep/` Obsidian vault.

## Folder layout
```
databricks/
├── README.md              ← you are here (flow + status, outside the vault)
├── databricks-prep/       ← THE OBSIDIAN VAULT (open this folder in Obsidian)
│   ├── readme.md          ← vault home / map of content
│   ├── _exam/
│   │   ├── exam-blueprint-may-2026.md   ← official syllabus, cached (don't re-fetch)
│   │   ├── exam-guide-may-2026.pdf      ← the official source PDF
│   │   ├── progress-tracker.md          ← section coverage + mock scores + study log
│   │   ├── question-bank.json           ← the 110 official questions (course quizzes + exam guide), tagged by section
│   │   └── mock-exams/                  ← 01 (45, weighted) + 02 (35) from the official questions; bought practice exams go here as 03+ (03, 04 so far)
│   ├── 0N-<topic>/                      ← one per exam section §1–§7
│   │   ├── 00-overview.md               ← TL;DR + high-yield facts
│   │   └── NN-<mini-topic>.md           ← full notes, one file per mini-topic (e.g. 05-cicd/02-testing.md)
│   └── _off-blueprint/                  ← course content no exam objective covers (Iceberg, UniForm, REST catalog)
├── tools/                ← mock_exam.py builds mocks 01–02: `uv run python tools/mock_exam.py` (writes only missing mocks)
└── course-N/              ← RAW SOURCE per course (course-1 … course-6)
```

## The workflow
Notes are organized by **exam section**, not by course. New material (a course, video notes) is merged into the matching topic folders. Only official questions are kept; bought practice exams become mocks.

## Where the syllabus is
- Cached locally: `databricks-prep/_exam/exam-blueprint-may-2026.md` (full outline, weights, logistics, sample Qs).
- Source of truth online: Databricks exam guide page → *Data Engineer Associate* → PDF
  `https://www.databricks.com/learn/certification/data-engineer-associate`
  (PDF used: exam version **as of May 4, 2026**, guide updated **August 6, 2026**).

## Status
| Source | Raw folder | Status |
|--------|-----------|--------|
| 01 — Data Ingestion with Lakeflow Connect | `course-1/` | ✅ merged (quiz 17/20) |
| 02 — Deploy Workloads with Lakeflow Jobs | `course-2/` | ✅ merged (quiz 20/20) |
| 03 — Build Data Pipelines with Apache Spark Declarative Pipelines | `course-3/` | ✅ merged (quiz 20/20) |
| 04 — DevOps Essentials for Data Engineering | `course-4/` | ✅ merged (quiz 20/20) |
| 05 — Data Interoperability with Unity Catalog | `course-5/` | ✅ merged (quiz 18/20) |
| Ramesh Retnasamy, Udemy "Ultimate Prep" | `course-6/` (`ramesh-slides-v7.txt`) | ✅ merged |
| Ramesh course notebooks | `dea-course-v5.dbc` (83 notebooks) | ✅ merged |
| Ramesh practice exam 1 | `success alert.docx` (Udemy review export) | ✅ mock 03 (39/55) |
| Ramesh practice exam 2 | pasted review text | ✅ mock 04 (48/55) |

Mocks 01–02 (official questions) not taken yet. Mock 03 taken 2026-11-24: 39/55. Mock 04 taken 2026-12-02: 48/55. The free "Get Started with Data Governance" course was skipped; Ramesh covers its §7 topics.

**Naming convention:** source folders = `course-N`. Vault topic folders = `0N-<topic>` (N = exam section). Everything lowercase.
