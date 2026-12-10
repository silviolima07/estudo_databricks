# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 05 — 02: Silver e rejeitados
# MAGIC Reconstrução completa a partir dos eventos Bronze. Política: manter a versão válida mais recente de cada lote.

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE = "aula05_bronze"
SILVER = "aula05_silver"
REJEITADOS = "aula05_rejeitados"

bronze = spark.table(BRONZE)
normalizado = (bronze
    .withColumn("unidade", F.initcap(F.trim("unidade_raw")))
    .withColumn("exames", F.expr("try_cast(exames_raw AS INT)"))
    .withColumn(
        "motivo",
        F.when(F.col("id_lote").isNull() | (F.trim("id_lote") == ""), "ID ausente")
        .when(F.col("versao").isNull() | (F.col("versao") <= 0), "Versão inválida")
        .when(F.col("unidade").isNull() | (F.col("unidade") == ""), "Unidade ausente")
        .when(F.col("exames").isNull(), "Quantidade ausente ou inválida")
        .when(F.col("exames") < 0, "Quantidade negativa")
        .otherwise(None)
    )
)
rejeitados = normalizado.filter(F.col("motivo").isNotNull())
validos = normalizado.filter(F.col("motivo").isNull())

# COMMAND ----------

# Proíbe versões ambíguas do mesmo lote.
conflitos = validos.groupBy("id_lote", "versao").count().filter(F.col("count") > 1)
assert conflitos.count() == 0, "Mais de um evento válido por lote e versão"

w = Window.partitionBy("id_lote").orderBy(F.desc("versao"))
silver = (validos
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn", "motivo")
)
assert silver.groupBy("id_lote").count().filter(F.col("count") > 1).count() == 0
assert bronze.count() == validos.count() + rejeitados.count()

# COMMAND ----------

silver.write.format("delta").mode("overwrite").saveAsTable(SILVER)
rejeitados.write.format("delta").mode("overwrite").saveAsTable(REJEITADOS)
print(f"válidos={validos.count()}, ativos={silver.count()}, superados={validos.count()-silver.count()}, rejeitados={rejeitados.count()}")
display(spark.table(SILVER).orderBy("id_lote"))
display(spark.table(REJEITADOS).orderBy("event_id"))
