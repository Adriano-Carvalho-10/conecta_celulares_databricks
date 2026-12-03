# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05_governanca — catálogo, máscara de CPF e permissões
# MAGIC Roda **uma vez**, depois da primeira execução do job (as tabelas já existem). Não entra no job.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Ficha da tabela clientes_silver (Catalog Explorer: descrição + tags)
# MAGIC COMMENT ON TABLE clientes_silver IS
# MAGIC   'Clientes da loja e do app, uma linha por CPF. Origem: clientes_loja_bronze + clientes_app_bronze. Atualizada a cada execução do job (diário, 06:00). CPF mascarado, exceto para gerencia_comercial.';
# MAGIC
# MAGIC ALTER TABLE clientes_silver SET TAGS ('dono' = 'gerencia comercial', 'camada' = 'silver', 'atualizacao' = 'diaria');
# MAGIC ALTER TABLE clientes_silver ALTER COLUMN cpf      SET TAGS ('sensivel' = 'pessoal');
# MAGIC ALTER TABLE clientes_silver ALTER COLUMN nome     SET TAGS ('sensivel' = 'pessoal');
# MAGIC ALTER TABLE clientes_silver ALTER COLUMN telefone SET TAGS ('sensivel' = 'pessoal');
# MAGIC ALTER TABLE clientes_silver ALTER COLUMN email    SET TAGS ('sensivel' = 'pessoal');
# MAGIC
# MAGIC COMMENT ON TABLE vendas_silver IS 'Itens vendidos (loja + app), padronizados, um registro por item_id.';
# MAGIC ALTER TABLE vendas_silver SET TAGS ('dono' = 'gerencia comercial', 'camada' = 'silver');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Máscara: a regra mora na coluna. Só a gerência comercial vê o CPF inteiro.
# MAGIC CREATE OR REPLACE FUNCTION mascara_cpf(cpf STRING)
# MAGIC RETURN CASE
# MAGIC   WHEN is_account_group_member('gerencia_comercial') THEN cpf
# MAGIC   ELSE concat('***.***.', substr(cpf, 7, 3), '-', substr(cpf, 10, 2))
# MAGIC END;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE workspace.empresa17.clientes_silver ALTER COLUMN cpf SET MASK workspace.empresa17.mascara_cpf;

# COMMAND ----------

# CHECK constraints em ação: tentar gravar uma linha inválida (quantidade = 0). Copie o erro para o relatório.
try:
    spark.sql("""INSERT INTO vendas_silver VALUES
        ('TESTE1', 'V0', current_timestamp(), 'P1701', 0, 10.00, NULL, NULL, 'loja', 'teste', current_timestamp())""")
except Exception as e:
    print(str(e)[:600])

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TBLPROPERTIES vendas_silver;

# COMMAND ----------

grants = [
    ("SELECT", "gold_faturamento_dia", "analistas_bi"),
    ("SELECT", "gold_gasto_cliente",   "analistas_bi"),
    ("SELECT, MODIFY", "vendas_loja_bronze", "engenharia_dados"),
    ("SELECT, MODIFY", "vendas_app_bronze",  "engenharia_dados"),
    ("SELECT", "clientes_silver",      "engenharia_dados"),
    ("SELECT", "gold_gasto_cliente",   "engenharia_dados"),
    ("SELECT", "clientes_silver",      "gerencia_comercial"),
    ("SELECT", "gold_faturamento_dia", "gerencia_comercial"),
    ("SELECT", "gold_gasto_cliente",   "gerencia_comercial"),
    ("SELECT", "clientes_silver",      "atendimento_sac"),
]
for priv, tabela, grupo in grants:
    try:
        spark.sql(f"GRANT {priv} ON TABLE workspace.empresa17.{tabela} TO `{grupo}`")
        print(f"OK     {priv} em {tabela} para {grupo}")
    except Exception:
        print(f"PULADO {priv} em {tabela} para {grupo} (grupo não existe nesta conta)")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.empresa17.clientes_silver