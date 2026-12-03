# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_gold — tabelas prontas para o negócio

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quanto a empresa faturou por dia e por canal (sem dado pessoal)
# MAGIC CREATE OR REPLACE TABLE gold_faturamento_dia AS
# MAGIC SELECT CAST(data_hora AS DATE)                    AS dia,
# MAGIC        canal,
# MAGIC        count(DISTINCT venda_id)                   AS vendas,
# MAGIC        sum(quantidade)                            AS unidades,
# MAGIC        round(sum(quantidade * preco_unit), 2)     AS faturamento
# MAGIC FROM   vendas_silver
# MAGIC GROUP  BY CAST(data_hora AS DATE), canal;
# MAGIC
# MAGIC -- Quanto cada cliente identificado gastou (só cliente_sk, sem CPF e sem nome)
# MAGIC CREATE OR REPLACE TABLE gold_gasto_cliente AS
# MAGIC SELECT cliente_sk,
# MAGIC        count(DISTINCT venda_id)                   AS vendas,
# MAGIC        round(sum(quantidade * preco_unit), 2)     AS gasto
# MAGIC FROM   vendas_silver
# MAGIC WHERE  cliente_sk IS NOT NULL
# MAGIC GROUP  BY cliente_sk;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM gold_faturamento_dia ORDER BY dia, canal

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM gold_gasto_cliente ORDER BY gasto DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Números conferidos (seção 7 do relatório)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT count(*) FROM vendas_loja_bronze) + (SELECT count(*) FROM vendas_app_bronze) AS linhas_bronze_vendas,
# MAGIC   (SELECT count(DISTINCT item_id) FROM (SELECT item_id FROM vendas_loja_bronze UNION ALL SELECT cod_item FROM vendas_app_bronze)) AS itens_distintos_bronze,
# MAGIC   (SELECT count(*) FROM vendas_silver)    AS linhas_silver,
# MAGIC   (SELECT count(*) FROM vendas_quarentena) AS linhas_quarentena,
# MAGIC   (SELECT count(*) FROM clientes_loja_bronze) + (SELECT count(*) FROM clientes_app_bronze) AS clientes_bronze,
# MAGIC   (SELECT count(*) FROM clientes_silver) AS clientes_silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT motivo, count(*) AS itens FROM vendas_quarentena GROUP BY motivo ORDER BY motivo

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT canal, round(sum(quantidade * preco_unit), 2) AS faturamento FROM vendas_silver GROUP BY canal
# MAGIC UNION ALL
# MAGIC SELECT 'total', round(sum(quantidade * preco_unit), 2) FROM vendas_silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT cliente_sk, gasto FROM gold_gasto_cliente ORDER BY gasto DESC LIMIT 1