# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_bronze — arquivos do volume → tabelas bronze
# MAGIC Vendas (loja e app) entram por **Auto Loader**; cadastros entram em **lote**.
# MAGIC A bronze guarda tudo como veio (texto), mais colunas de procedência.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

def auto_loader(fonte, padrao, sep, tabela):
    """Lê só arquivos novos da ENTRADA e acrescenta na tabela bronze."""
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("header", True)
          .option("sep", sep)
          .option("pathGlobFilter", padrao)
          .option("cloudFiles.inferColumnTypes", False)                    # tudo string
          .option("cloudFiles.schemaLocation", f"{CONTROLE}/schema_{fonte}")
          .option("cloudFiles.schemaEvolutionMode", "addNewColumns")       # coluna nova: para e retoma
          .load(ENTRADA)
          .withColumn("_arquivo", F.col("_metadata.file_path"))            # procedência
          .withColumn("_ingestao", F.current_timestamp()))                 # quando entrou
    # a coluna _rescued_data é criada pelo Auto Loader (dados que não couberam no schema)
    q = (df.writeStream
         .option("checkpointLocation", f"{CONTROLE}/checkpoint_{fonte}")
         .option("mergeSchema", True)                                      # aceita a coluna nova na tabela
         .trigger(availableNow=True)                                       # processa o que há e termina
         .toTable(f"{CAT}.{tabela}"))
    q.awaitTermination()

# Loja: vírgula · App: ponto e vírgula
auto_loader("vendas_loja", "loja_*.csv", ",", "vendas_loja_bronze")
auto_loader("vendas_app",  "app_*.csv",  ";", "vendas_app_bronze")

# COMMAND ----------

# Cadastros: leitura em lote (snapshot completo a cada execução)
def procedencia(df):
    return (df.withColumn("_arquivo", F.col("_metadata.file_path"))
              .withColumn("_ingestao", F.current_timestamp()))

def salvar(df, tabela):
    (procedencia(df).write.mode("overwrite").option("overwriteSchema", True)
        .saveAsTable(f"{CAT}.{tabela}"))

salvar(spark.read.option("header", True).csv(f"{CADASTROS}/produtos.csv"),       "produtos_bronze")
salvar(spark.read.option("header", True).csv(f"{CADASTROS}/clientes_loja.csv"),  "clientes_loja_bronze")
salvar(spark.read.json(f"{CADASTROS}/clientes_app.json"),                        "clientes_app_bronze")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'vendas_loja_bronze' AS tabela, count(*) AS linhas FROM vendas_loja_bronze
# MAGIC UNION ALL SELECT 'vendas_app_bronze',  count(*) FROM vendas_app_bronze
# MAGIC UNION ALL SELECT 'clientes_loja_bronze', count(*) FROM clientes_loja_bronze
# MAGIC UNION ALL SELECT 'clientes_app_bronze',  count(*) FROM clientes_app_bronze
# MAGIC UNION ALL SELECT 'produtos_bronze',      count(*) FROM produtos_bronze