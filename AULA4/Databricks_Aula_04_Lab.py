# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 04 — Arquitetura Medalhão
# MAGIC Dados sintéticos. Não execute em um esquema de produção. Este exercício usa overwrite APENAS nas quatro tabelas aula04_*; confirme que são exclusivas do laboratório. A tabela aula02_exames não é modificada. Execute célula a célula e registre as saídas reais.

from pyspark.sql import functions as F

BRONZE = "aula04_bronze_exames"
SILVER = "aula04_silver_exames"
REJEITADOS = "aula04_rejeitados_exames"
GOLD = "aula04_gold_exames"

spark.sql("SELECT current_catalog(), current_schema()").show()

# COMMAND ----------

dados = [
    ("E001", " norte ", "120"),
    ("E002", "Sul", "80"),
    ("E003", "Norte", "30"),
    ("E004", "NORTE", "30"),
    ("E005", "Leste", "100"),
    ("E005", "Leste", "100"),
    ("E006", "Sul", "-5"),
    ("E007", "Oeste", "abc"),
    ("E008", "", "25"),
    ("E009", "Norte", None)
]

# COMMAND ----------

origem = spark.createDataFrame(
    dados, "id_lote string, unidade_raw string, exames_raw string"
)
bruto = origem.withColumn("fonte", F.lit("simulacao_aula04"))
bruto.write.format("delta").mode("overwrite").saveAsTable(BRONZE)
bronze = spark.table(BRONZE)
display(bronze)

# COMMAND ----------

normalizado = (bronze
    .withColumn("unidade", F.initcap(F.trim("unidade_raw")))
    .withColumn("exames", F.expr("try_cast(exames_raw AS INT)"))
    .withColumn("motivo", F.when(
        F.col("id_lote").isNull() | (F.trim("id_lote") == ""), "id ausente"
    ).when(
        F.col("unidade").isNull() | (F.col("unidade") == ""), "unidade ausente"
    ).when(
        F.col("exames").isNull(), "quantidade ausente ou invalida"
    ).when(F.col("exames") < 0, "quantidade negativa"))
)
rejeitados = normalizado.filter(F.col("motivo").isNotNull())
validos = normalizado.filter(F.col("motivo").isNull())
display(rejeitados)
display(validos)

# COMMAND ----------

silver = (validos
    .select("id_lote", "unidade", "exames", "fonte")
    .dropDuplicates(["id_lote", "unidade", "exames", "fonte"])
)
conflitos = silver.groupBy("id_lote").count().filter(F.col("count") > 1)
assert conflitos.count() == 0, "IDs conflitantes: investigar antes de gravar"
silver.write.format("delta").mode("overwrite").saveAsTable(SILVER)
rejeitados.write.format("delta").mode("overwrite").saveAsTable(REJEITADOS)
display(spark.table(SILVER))

# COMMAND ----------

gold = (spark.table(SILVER)
    .groupBy("unidade")
    .agg(F.sum("exames").alias("total_exames"),
         F.count("*").alias("qtd_lotes"))
)
gold.write.format("delta").mode("overwrite").saveAsTable(GOLD)
display(spark.table(GOLD).orderBy("unidade"))

# COMMAND ----------

n_br = spark.table(BRONZE).count()
n_rej = spark.table(REJEITADOS).count()
n_si = spark.table(SILVER).count()
n_dup = n_br - n_rej - n_si
n_go = spark.table(GOLD).count()
soma_si = spark.table(SILVER).agg(F.sum("exames")).first()[0]
soma_go = spark.table(GOLD).agg(F.sum("total_exames")).first()[0]
print(f"Bronze={n_br}, rejeitados={n_rej}, duplicados={n_dup}, Silver={n_si}")
print(f"Gold={n_go}, exames Silver={soma_si}, exames Gold={soma_go}")
assert (n_br, n_rej, n_dup, n_si, n_go) == (10, 4, 1, 5, 3)
assert soma_si == soma_go == 360

# COMMAND ----------

# DESAFIO: tente antes de consultar a solução no guia.
# 1. Liste as rejeições por motivo e conte cada categoria.
# 2. Encontre a unidade com maior total de exames.
# 3. Explique por que E003 e E004 devem permanecer.
# 4. Explique por que repetir append na Bronze pode duplicar dados.
# 5. Compare uma leitura SQL de Gold com uma leitura PySpark.
