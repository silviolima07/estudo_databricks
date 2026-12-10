# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 05 — 03: Gold e reconciliação
# MAGIC Use batch=1 na primeira execução e batch=2 na segunda e na reexecução. O parâmetro indica o estado acumulado esperado no laboratório.

from pyspark.sql import functions as F

dbutils.widgets.dropdown("batch", "1", ["1", "2"])
batch = dbutils.widgets.get("batch")
assert batch in ("1", "2")
BRONZE = "aula05_bronze"
SILVER = "aula05_silver"
REJEITADOS = "aula05_rejeitados"
GOLD = "aula05_gold"
silver = spark.table(SILVER)
bronze = spark.table(BRONZE)
rejeitados = spark.table(REJEITADOS)
gold = (silver.groupBy("unidade")
    .agg(F.sum("exames").alias("total_exames"),
         F.count("*").alias("qtd_lotes"))
)

# COMMAND ----------

# Verifique o resultado candidato antes de escrever.
esperados = {
    "1": (3, 0, 3, 2, 230),
    "2": (7, 1, 5, 3, 365),
}
total_si = silver.agg(F.sum("exames")).first()[0]
n_br, n_rej, n_si = bronze.count(), rejeitados.count(), silver.count()
n_go = gold.count()
assert (n_br, n_rej, n_si, n_go, total_si) == esperados[batch], "Contagens ou total inesperados"
assert gold.agg(F.sum("qtd_lotes")).first()[0] == n_si
assert n_br - n_rej - n_si == (0 if batch == "1" else 1)

# COMMAND ----------

gold.write.format("delta").mode("overwrite").saveAsTable(GOLD)
persistido = spark.table(GOLD).select("unidade", "total_exames", "qtd_lotes")
calculado = gold.select("unidade", "total_exames", "qtd_lotes")
assert calculado.exceptAll(persistido).count() == 0
assert persistido.exceptAll(calculado).count() == 0
assert persistido.agg(F.sum("total_exames")).first()[0] == total_si
print(f"batch={batch}; bronze={n_br}; rejeitados={n_rej}; silver={n_si}; gold={n_go}; exames={total_si}")
display(persistido.orderBy("unidade"))
