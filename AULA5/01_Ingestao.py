# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 05 — 01: Ingestão incremental de eventos
# MAGIC Use batch=1 ou batch=2. Execute após a inicialização. Não use concorrência.

from pyspark.sql import functions as F

dbutils.widgets.dropdown("batch", "1", ["1", "2"])
batch = dbutils.widgets.get("batch")
assert batch in ("1", "2"), "batch inválido"
BRONZE = "aula05_bronze"
schema = "event_id string, id_lote string, versao int, unidade_raw string, exames_raw string"
lotes = {
    "1": [
        ("b1-001", "E001", 1, " norte ", "120"),
        ("b1-002", "E002", 1, "Sul", "80"),
        ("b1-003", "E003", 1, "Norte", "30"),
    ],
    "2": [
        ("b2-001", "E001", 2, "NORTE", "125"),
        ("b2-002", "E004", 1, "Norte", "30"),
        ("b2-003", "E005", 1, "Leste", "100"),
        ("b2-003", "E005", 1, "Leste", "100"),
        ("b2-004", "E006", 1, "Sul", "-5"),
    ],
}
entrada = spark.createDataFrame(lotes[batch], schema)

# COMMAND ----------

# Valide a chave técnica, elimine duplicatas equivalentes e bloqueie conflitos.
assert entrada.filter(F.col("event_id").isNull() | (F.trim("event_id") == "")).count() == 0
entrada_unica = entrada.dropDuplicates()
conflitos = entrada_unica.groupBy("event_id").count().filter(F.col("count") > 1)
assert conflitos.count() == 0, "event_id conflitante na origem"

antes = spark.table(BRONZE)
assert antes.groupBy("event_id").count().filter(F.col("count") > 1).count() == 0
# Um event_id já persistido não pode ter payload diferente.
s = entrada_unica.alias("s")
t = antes.alias("t")
mudou = ~(
    F.col("s.id_lote").eqNullSafe(F.col("t.id_lote")) &
    F.col("s.versao").eqNullSafe(F.col("t.versao")) &
    F.col("s.unidade_raw").eqNullSafe(F.col("t.unidade_raw")) &
    F.col("s.exames_raw").eqNullSafe(F.col("t.exames_raw"))
)
assert s.join(t, F.col("s.event_id") == F.col("t.event_id")).filter(mudou).count() == 0, "event_id reaproveitado com payload diferente"

n_antes = antes.count()
n_novos = entrada_unica.join(antes.select("event_id"), "event_id", "left_anti").count()
entrada_unica.createOrReplaceTempView("entrada_aula05")

# COMMAND ----------

spark.sql("""
MERGE INTO aula05_bronze AS t
USING entrada_aula05 AS s
ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT *
""")
bronze = spark.table(BRONZE)
assert bronze.count() == n_antes + n_novos
print(f"batch={batch}; entregues={entrada.count()}; distintos={entrada_unica.count()}; novos={n_novos}; bronze={bronze.count()}")
display(bronze.orderBy("event_id"))
