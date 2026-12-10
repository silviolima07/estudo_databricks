# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 05 — 00: Inicialização (somente uma vez)
# MAGIC ATENÇÃO: sobrescreve as quatro tabelas aula05_* do esquema atual. Use apenas no esquema de prática. Não execute novamente durante o teste de idempotência.

spark.sql("SELECT current_catalog(), current_schema()").show()

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE aula05_bronze (
    event_id STRING, id_lote STRING, versao INT,
    unidade_raw STRING, exames_raw STRING
) USING DELTA
""")
spark.sql("""
CREATE OR REPLACE TABLE aula05_rejeitados (
    event_id STRING, id_lote STRING, versao INT,
    unidade_raw STRING, exames_raw STRING,
    unidade STRING, exames INT, motivo STRING
) USING DELTA
""")
spark.sql("""
CREATE OR REPLACE TABLE aula05_silver (
    event_id STRING, id_lote STRING, versao INT,
    unidade_raw STRING, exames_raw STRING,
    unidade STRING, exames INT
) USING DELTA
""")
spark.sql("""
CREATE OR REPLACE TABLE aula05_gold (
    unidade STRING, total_exames BIGINT, qtd_lotes BIGINT
) USING DELTA
""")
print("Tabelas de prática inicializadas: Bronze, rejeitados, Silver e Gold.")
