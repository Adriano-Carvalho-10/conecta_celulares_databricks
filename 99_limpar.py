# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

for t in ["vendas_loja_bronze","vendas_app_bronze","clientes_loja_bronze","clientes_app_bronze",
          "produtos_bronze","vendas_silver","vendas_quarentena","clientes_silver",
          "gold_faturamento_dia","gold_gasto_cliente"]:
    spark.sql(f"DROP TABLE IF EXISTS {t}")
dbutils.fs.rm(ENTRADA, True); dbutils.fs.rm(CONTROLE, True)
dbutils.fs.mkdirs(ENTRADA); dbutils.fs.mkdirs(CONTROLE)
print("limpo")