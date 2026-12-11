# Databricks exam prep

Databricks Certified Data Engineer Associate prep. Exam version May 4, 2026; exam date 2026-12-15. Read `README.md` first for layout and status.

## Layout

- `course-N/`: raw source (saved lecture HTML + `quiz_*.md`; `course-6/ramesh-slides-v7.txt` for Ramesh). Never edit.
- `databricks-prep/`: Obsidian vault, the output. Syllabus cached in `_exam/exam-blueprint-may-2026.md`; don't re-fetch it.
- Notes are organized **by exam section (topic), not by course**: `0N-<topic>/` for §1–§7 (`01-platform`, `02-ingestion`, `03-transformation`, `04-lakeflow-jobs`, `05-cicd`, `06-troubleshooting`, `07-governance`), plus `_off-blueprint/` for course content no objective covers. Each has `00-overview.md` (TL;DR, high-yield facts, links to the mini-topics) and one file per mini-topic, `NN-<mini-topic>.md` (e.g. `05-cicd/02-testing.md`). `_off-blueprint/` keeps a single `01-explanations.md`. New material goes into the matching mini-topic; add a new mini-topic file (and link it in the overview) only if nothing fits.
- One set of notes per topic, the best possible. Never label where a fact came from (no course names, "Ramesh", "from the quiz", "outside the course").

## New material workflow

When asked to process new material (a course in `course-N/`, video notes):

1. Extract readable text from the saved HTML. Ignore `*_files/`.
2. Merge it into the matching topic folders under the right heading. Don't create a per-course folder. If a fact is already in the notes, don't repeat it.
3. Don't guess what an unclear note means. Mark it `> [!question] unclear in my notes` and ask.
4. Official quiz questions go to `_exam/question-bank.json` only (not into the notes, so mocks stay unseen). Don't write extra practice questions.
5. Update `databricks-prep/readme.md`, `_exam/progress-tracker.md` (coverage, study log) and the Status table in `README.md`.

## Gaps

When I report mock misses, don't log them as weak spots or mention them in the notes. If a miss shows the notes are missing or unclear on something, add or clarify that fact in the right topic, as a neutral fact.

## Mock exams

- `_exam/question-bank.json`: only **official** questions (course quizzes `C1-Q*`…`C5-Q*`, exam guide samples `EX-Q*`), as `{id, section, question, answer, wrong[3], explanation, note}`. `section` is `§1`–`§7` by blueprint objective, or `off` if no objective covers it (`off` is never used in mocks). 110 questions, 85 in the blueprint.
- Mocks 01 (45, weighted like the real exam; §7 has only 4 official questions, the shortfall comes from §2) and 02 (the remaining 35). Build: `uv run python tools/mock_exam.py`. It writes only missing mocks, so a mock already taken never changes.
- The bought practice exams I send become mocks 03+, kept as published. Udemy review exports (.docx): `uv run python tools/practice_exam.py <file.docx> <N> "<title>"` writes the mock and prints the score per section and the missed question numbers. Mock 03 = Ramesh practice exam 1. Record the score in the tracker, then add any fact the misses show is missing to the notes.

## Rules

- Facts must match current Databricks behaviour. Mark anything you can't verify as UNVERIFIED.
- Notes are exam-focused: what the exam asks, not general Databricks docs.
