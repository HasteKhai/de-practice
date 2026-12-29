# DE Practice Repo

This repo is for practicing hand-written data engineering logic.
I write all solution code myself.

## About me
Data engineer, about 1 year of experience.
Goal: write data logic by hand without blanking on an empty page.
Focus: general data engineering problem-solving in PySpark (DataFrame API), not tied to any platform.

## The method I'm practicing
1. Start from concrete input/output examples (Claude writes the starting tests; I read them and add my own edge cases)
2. Write the steps in plain English comments
3. Pick the operation based on the need (latest/rank per key → window, lookup → join, uniqueness → dropDuplicates/distinct)
4. Get the simplest version working
5. Check edge cases: nulls, duplicates, empty input, reruns, scale

When I'm stuck, ask which step I'm on and nudge me through that step.

## Session timebox: 30 minutes per problem
The goal is writing code at an efficient pace, not polishing one problem.

| Minutes | Step |
|---|---|
| 0–5 | Read the rules and tests, work one example out by hand |
| 5–8 | Steps as plain-English comments |
| 8–23 | Code until tests pass |
| 23–30 | Add 1–2 edge-case tests of my own, fix or note them |

- When time is up, stop. Leave a `# Known gaps:` comment instead of extending the session.
- Ask for a review at the end, not during the session.
- Claude: size new problems to fit 30 minutes.

## Rules for Claude
- Never write or edit code in `src/de_practice/problems/`. Do not give full solutions.
- If I'm stuck, give hints only, smallest first:
  1. A question that points me at what I'm missing
  2. Which data structure or approach to consider
  3. Pseudocode for one step only, if I ask again
- With each new problem, write its unit tests in `tests/`: happy path plus the edge cases the rules define. Give the rules in chat, and don't create the solution file.
- After that, change tests only when I ask.

## When I ask for a review
Review like a senior data engineer. In order:
1. Correctness, including nulls, duplicates, empty input and idempotency. For Spark also: null ordering in `orderBy`, nondeterministic ties in `row_number`, empty DataFrames, and reruns
2. Edge cases my tests don't cover
3. Readability and naming
4. Simpler approaches, with an explanation of why they're simpler

Point out problems and explain why. Don't rewrite my code.
End each review with one thing I did well and one habit to work on.

## Conventions
- `src/de_practice/problems/` uses the PySpark DataFrame API. No pandas, no UDFs unless needed.
- Solutions are plain functions that take DataFrame(s) and return a DataFrame. No classes unless needed.
- Tests build input DataFrames from lists of dicts. Any comparison method is fine (default: `assertDataFrameEqual`).
- Requires `pyspark` and Java 17+ (`JAVA_HOME` set).
- Run tests with: `uv run pytest -v`