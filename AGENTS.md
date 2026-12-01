# AGENTS.md

Repositório dos labs do mini-curso "Como o Spark funciona por dentro" (notebooks Databricks, formato `.py`).

## Onde está cada coisa

- `notebooks/`: labs dos vídeos, em ordem (`lab-0-setup` primeiro). Compute, dataset e passo a passo: `README.md`.
- `pipeline/`: pipeline medalhão dos trades. Regras: [Guia de Arquitetura de Dados](https://dltreinamentos-aidata-544385d7.atlassian.net/wiki/spaces/~71202015da5781da3d47a0badd62f9232c15e4/pages/4882433/Guia+de+Arquitetura+de+Dados+Lakehouse+v9) (Confluence). Como: skill `pipeline-medalhao`.

## Limites

- Os labs são o material dos vídeos: não mude compute, número de partições nem os resultados mostrados.
- Nenhum dado no Git. Nunca rode o `collect()` completo do lab do driver.

## Armadilhas

- `spark.sparkContext` só existe no compute Dedicated (o Spark Connect não tem SparkContext).
- Nos labs: mantenha `# Databricks notebook source`, uma linha em branco antes de cada `# COMMAND ----------` e as constantes de configuração em maiúsculas (`CATALOGO`, `SCHEMA`, `VOLUME`).

## Commits

- Assunto curto em português, descrevendo o resultado.
