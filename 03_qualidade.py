# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_qualidade — testes sobre a silver
# MAGIC Cada consulta deve dar **zero**. Falha em completude, validade, unicidade ou consistência **bloqueia** o job
# MAGIC (o gold não roda). Pontualidade só **alerta**.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

testes = {
    "completude": """SELECT count(*) FROM vendas_silver
        WHERE item_id IS NULL OR venda_id IS NULL OR data_hora IS NULL OR produto_id IS NULL
           OR quantidade IS NULL OR preco_unit IS NULL""",
    "validade": "SELECT count(*) FROM vendas_silver WHERE quantidade <= 0 OR preco_unit <= 0",
    "unicidade": "SELECT count(*) - count(DISTINCT item_id) FROM vendas_silver",
    "consistencia": """SELECT count(*) FROM vendas_silver v
        LEFT JOIN produtos_bronze p ON v.produto_id = p.produto_id
        WHERE p.produto_id IS NULL""",
}

falhas = {}
for nome, sql in testes.items():
    n = spark.sql(sql).first()[0]
    print(f"{nome:13s} violações: {n}")
    if n > 0:
        falhas[nome] = n

# Pontualidade: alerta (não bloqueia). Dado atrasado é velho, não é errado.
horas = spark.sql("""SELECT (unix_timestamp(current_timestamp()) - unix_timestamp(max(_ingestao))) / 3600
                     FROM vendas_silver""").first()[0]
print(f"pontualidade  última ingestão há {horas:.1f} h" if horas is not None else "pontualidade  sem dados")
if horas is None or horas > 24:
    print("ALERTA: a silver não recebe dados há mais de 24 h")

# Bloqueio: erro faz a tarefa falhar e o gold não executa
if falhas:
    raise Exception(f"Qualidade reprovada, job bloqueado: {falhas}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Quarentena por motivo (acompanhamento)
# MAGIC SELECT motivo, count(*) AS itens FROM vendas_quarentena GROUP BY motivo ORDER BY motivo