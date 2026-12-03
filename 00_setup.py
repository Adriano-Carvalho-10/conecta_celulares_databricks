# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00_setup — roda UMA vez: cria schema, volume e as 4 pastas
# MAGIC Depois disso, suba os arquivos (cadastros e lotes) pelo Catalog.

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.empresa17")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.empresa17.arquivos")

BASE = "/Volumes/workspace/empresa17/arquivos"
for pasta in ["cadastros", "lotes/lote1", "lotes/lote2", "lotes/lote3", "entrada", "controle"]:
    dbutils.fs.mkdirs(f"{BASE}/{pasta}")

display(dbutils.fs.ls(BASE))