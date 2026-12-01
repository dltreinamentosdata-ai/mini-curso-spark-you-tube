# Repository Guidelines

## Project Structure & Module Organization

This repository contains Databricks source-format notebooks for the Portuguese mini-course *Como o Spark funciona por dentro*.

- `notebooks/lab-0-setup.py` creates the shared synthetic BTC/USD dataset.
- `notebooks/lab-ep1-*.py` through `lab-ep5-*.py` contain the episode labs in teaching order.
- `README.md` documents prerequisites, compute configuration, dataset layout, and optional Azure storage setup.

Keep generated data out of Git. Labs read and write under `/Volumes/<catalog>/mini_curso/landing/trades/` in Unity Catalog.

## Build, Test, and Development Commands

There is no local build system or dependency manifest. Develop and validate the notebooks in a Databricks Git folder or import them into a workspace.

- Run `git diff --check` to catch whitespace errors before submitting changes.
- Run `lab-0-setup` once to generate the eight CSV input files.
- Execute episode notebooks in numeric order and inspect their displayed results and Spark UI behavior.

Use Databricks Runtime 17.3 LTS, classic all-purpose compute, Dedicated access mode, one four-core worker, and Photon disabled. Different compute can change partition and task counts.

## Coding Style & Naming Conventions

Use four-space Python indentation and readable PySpark DataFrame chains wrapped in parentheses. Import Spark functions as `from pyspark.sql import functions as F`. Preserve the Databricks source markers (`# Databricks notebook source`, `# COMMAND ----------`, and `# MAGIC %md`) and leave a blank line before each cell separator.

Notebook names follow `lab-ep<number>-<portuguese-slug>.py`; setup remains `lab-0-setup.py`. Keep learner-facing prose concise and in Portuguese. Use uppercase names for shared configuration constants such as `CATALOGO`, `SCHEMA`, `VOLUME`, `PASTA`, and `ESQUEMA`.

## Testing Guidelines

No automated test suite or coverage target is configured. Manually run every changed cell on the documented compute. Confirm expected row counts, eight input partitions where applicable, and the stated jobs/stages/tasks in Spark UI. Never execute intentionally dangerous examples such as the documented full `df.collect()`.

## Commit & Pull Request Guidelines

History uses short, descriptive Portuguese subjects, for example `Notebooks: linha em branco antes de todo separador de célula`. Keep commits focused and use imperative or outcome-oriented summaries. Pull requests should explain the teaching goal, list changed labs, describe Databricks validation, and include screenshots only when output or Spark UI behavior changes. Link related issues when available.
