# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./00_config

# COMMAND ----------

lote = "lote3"   # na próxima vez, troque para "lote3"

for f in dbutils.fs.ls(f"{LOTES}/{lote}/"):
    dbutils.fs.cp(f.path, f"{ENTRADA}/{f.name}")

print("lote copiado:", lote)
display(dbutils.fs.ls(ENTRADA))