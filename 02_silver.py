# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver — padroniza, separa defeitos e grava sem duplicar
# MAGIC Entrada: bronze (texto). Saída: `vendas_silver`, `vendas_quarentena`, `clientes_silver`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Tabelas silver criadas uma vez (as regras CHECK entram na celula seguinte, via ALTER TABLE)
# MAGIC CREATE TABLE IF NOT EXISTS vendas_silver (
# MAGIC   item_id    STRING        NOT NULL,
# MAGIC   venda_id   STRING        NOT NULL,
# MAGIC   data_hora  TIMESTAMP     NOT NULL,
# MAGIC   produto_id STRING        NOT NULL,
# MAGIC   quantidade INT           NOT NULL,
# MAGIC   preco_unit DECIMAL(10,2) NOT NULL,
# MAGIC   cliente_sk STRING,
# MAGIC   cupom      STRING,
# MAGIC   canal      STRING        NOT NULL,
# MAGIC   _arquivo   STRING,
# MAGIC   _ingestao  TIMESTAMP
# MAGIC ) COMMENT 'Itens vendidos (loja + app), padronizados e sem duplicidade. Um registro por item_id.';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS vendas_quarentena (
# MAGIC   item_id    STRING,
# MAGIC   venda_id   STRING,
# MAGIC   data_hora  TIMESTAMP,
# MAGIC   produto_id STRING,
# MAGIC   quantidade INT,
# MAGIC   preco_unit DECIMAL(10,2),
# MAGIC   canal      STRING,
# MAGIC   motivo     STRING,
# MAGIC   _arquivo   STRING,
# MAGIC   _ingestao  TIMESTAMP
# MAGIC ) COMMENT 'Itens de venda rejeitados pelas regras da silver, com o motivo.';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS clientes_silver (
# MAGIC   cpf        STRING NOT NULL,
# MAGIC   cliente_sk STRING NOT NULL,
# MAGIC   nome       STRING,
# MAGIC   telefone   STRING,
# MAGIC   email      STRING,
# MAGIC   nivel      STRING,
# MAGIC   origem     STRING
# MAGIC ) COMMENT 'Clientes da loja e do app, uma linha por pessoa (CPF).';

# COMMAND ----------

existentes = {r.key for r in spark.sql("SHOW TBLPROPERTIES vendas_silver").collect()}
regras = {
    "qtd_positiva":   "quantidade > 0",
    "preco_positivo": "preco_unit > 0",
    "canal_valido":   "canal IN ('loja', 'app')",
}
for nome, regra in regras.items():
    if f"delta.constraints.{nome}" not in existentes:
        spark.sql(f"ALTER TABLE vendas_silver ADD CONSTRAINT {nome} CHECK ({regra})")

# COMMAND ----------

from pyspark.sql import functions as F, Window

# Funções de padronização. try_cast / try_to_timestamp devolvem NULL em vez de estourar erro
# (o modo ANSI do Databricks recente falha em cast inválido).
def cpf_limpo(c):
    d = F.regexp_replace(F.coalesce(c, F.lit("")), "[^0-9]", "")     # só dígitos
    return F.when(F.length(d) > 0, d)

def inteiro(c):
    return F.expr(f"try_cast(replace(trim({c}), ',', '.') AS int)")

def decimal(c):
    return F.expr(f"try_cast(replace(trim({c}), ',', '.') AS decimal(10,2))")

# O cupom só existe na bronze da loja depois do lote 3
cols_loja = spark.table("vendas_loja_bronze").columns
cupom = F.col("cupom") if "cupom" in cols_loja else F.lit(None).cast("string")

loja = spark.table("vendas_loja_bronze").select(
    "item_id", "venda_id",
    F.expr("try_to_timestamp(data_hora, 'yyyy-MM-dd HH:mm:ss')").alias("data_hora"),
    "produto_id",
    inteiro("quantidade").alias("quantidade"),
    decimal("preco_unit").alias("preco_unit"),
    cpf_limpo(F.col("cpf_cliente")).alias("cpf"),
    cupom.alias("cupom"),
    F.lit("loja").alias("canal"), "_arquivo", "_ingestao")

app = spark.table("vendas_app_bronze").select(
    F.col("cod_item").alias("item_id"), F.col("pedido").alias("venda_id"),
    F.expr("try_to_timestamp(dt_pedido, 'dd/MM/yyyy HH:mm')").alias("data_hora"),
    F.col("sku").alias("produto_id"),
    inteiro("qtd").alias("quantidade"),
    decimal("valor_unit").alias("preco_unit"),
    cpf_limpo(F.col("cpf")).alias("cpf"),
    F.lit(None).cast("string").alias("cupom"),
    F.lit("app").alias("canal"), "_arquivo", "_ingestao")

vendas = loja.unionByName(app)

# COMMAND ----------

# 1) Uma linha por item_id (linha repetida no arquivo e arquivo reenviado): fica a primeira que chegou
w = Window.partitionBy("item_id").orderBy("_ingestao", "_arquivo")
unico = vendas.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

# 2) Regras de qualidade: cada linha ruim recebe um motivo (a ordem das regras é a prioridade)
produtos = spark.table("produtos_bronze").select("produto_id").distinct().withColumn("no_cadastro", F.lit(True))
c = unico.join(produtos, "produto_id", "left")
motivo = (
    F.when(F.col("item_id").isNull() | F.col("venda_id").isNull() | F.col("produto_id").isNull()
           | F.col("data_hora").isNull() | F.col("quantidade").isNull() | F.col("preco_unit").isNull(),
           "campos obrigatórios ausentes")
     .when(F.col("quantidade") <= 0, "quantidade <= 0")
     .when(F.col("preco_unit") <= 0, "preço <= 0")
     .when(F.col("no_cadastro").isNull(), "produto fora do cadastro"))
c = c.withColumn("motivo", motivo)

# 3) cliente_sk: hash do CPF com sal. Venda sem CPF fica sem cliente_sk (cliente não identificado)
validas = (c.filter("motivo IS NULL")
           .select("item_id", "venda_id", "data_hora", "produto_id", "quantidade", "preco_unit",
                   F.when(F.col("cpf").isNotNull(), F.sha2(F.concat(F.col("cpf"), F.lit(SAL)), 256)).alias("cliente_sk"),
                   "cupom", "canal", "_arquivo", "_ingestao"))
rejeitadas = c.filter("motivo IS NOT NULL").select(
    "item_id", "venda_id", "data_hora", "produto_id", "quantidade", "preco_unit",
    "canal", "motivo", "_arquivo", "_ingestao")

validas.createOrReplaceTempView("novas_vendas")
rejeitadas.createOrReplaceTempView("novas_rejeitadas")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Idempotência: só entra item_id que ainda não existe. Rodar de novo não muda nada.
# MAGIC MERGE INTO vendas_silver AS s
# MAGIC USING novas_vendas AS n
# MAGIC ON s.item_id = n.item_id
# MAGIC WHEN NOT MATCHED THEN INSERT *;
# MAGIC
# MAGIC MERGE INTO vendas_quarentena AS q
# MAGIC USING novas_rejeitadas AS n
# MAGIC ON q.item_id = n.item_id
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# Silver de clientes: loja + app, uma linha por CPF.
# Nome: o mais completo (ex.: "Bruno Castro" no lugar de "Bruno C.").
# Nível: o mais alto entre as duas fontes (Ouro > Prata > Bronze).
spark.sql(f"""
INSERT OVERWRITE clientes_silver
WITH todos AS (
  SELECT regexp_replace(cpf, '[^0-9]', '') AS cpf, nome, telefone,
         lower(email) AS email, initcap(nivel) AS nivel, 'loja' AS origem
  FROM clientes_loja_bronze
  UNION ALL
  SELECT regexp_replace(cpf, '[^0-9]', ''), nome, CAST(NULL AS STRING),
         lower(email), initcap(plano), 'app'
  FROM clientes_app_bronze
)
SELECT cpf,
       sha2(concat(cpf, '{SAL}'), 256) AS cliente_sk,
       max_by(nome, length(nome)) AS nome,
       max(telefone) AS telefone,
       max(email)    AS email,
       max_by(nivel, CASE nivel WHEN 'Ouro' THEN 3 WHEN 'Prata' THEN 2 ELSE 1 END) AS nivel,
       array_join(sort_array(collect_set(origem)), '+') AS origem
FROM todos
GROUP BY cpf
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'vendas_silver' AS tabela, count(*) AS linhas FROM vendas_silver
# MAGIC UNION ALL SELECT 'vendas_quarentena', count(*) FROM vendas_quarentena
# MAGIC UNION ALL SELECT 'clientes_silver',   count(*) FROM clientes_silver