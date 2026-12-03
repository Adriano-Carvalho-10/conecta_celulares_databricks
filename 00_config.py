# Databricks notebook source
# Configuração comum: roda no início de cada notebook com  %run ./00_config
# AJUSTE aqui o catálogo.schema e o volume da sua conta antes de começar.

CAT       = "workspace.empresa17"                                # catálogo.schema
BASE      = "/Volumes/workspace/empresa17/arquivos"    # volume
CADASTROS = f"{BASE}/cadastros"   # produtos.csv, clientes_loja.csv, clientes_app.json
LOTES     = f"{BASE}/lotes"       # lote1, lote2, lote3 (guardados, fora do pipeline)
ENTRADA   = f"{BASE}/entrada"     # pasta monitorada pelo Auto Loader
CONTROLE  = f"{BASE}/controle"    # schemaLocation e checkpointLocation
SAL       = "sal-empresa17"       # sal do hash do cliente_sk (em produção: dbutils.secrets.get)

CATALOGO, SCHEMA = CAT.split(".")
spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql(f"USE SCHEMA {SCHEMA}")