# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 03 — Apache Spark e PySpark
# MAGIC Laboratório de estudo com dados fictícios. Execute as células na ordem.
# MAGIC Use o mesmo catálogo e esquema da aula 02. Nenhuma célula grava tabelas permanentes.

# COMMAND ----------
from pyspark.sql import functions as F
spark.sql("SELECT current_catalog(), current_schema()").show()

# COMMAND ----------
# Se estiver em outro catálogo/esquema, informe o nome de três partes.
TABELA = "aula02_exames"
if spark.catalog.tableExists(TABELA):
    df = spark.table(TABELA)
    print(f"Origem: {TABELA}")
else:
    # Reprodução fictícia de Norte=180 e Sul=80 após dois INSERTs.
    df = spark.createDataFrame(
        [("Norte", 120), ("Sul", 80), ("Norte", 30), ("Norte", 30)],
        "unidade string, exames int"
    )
    print("Origem: dados alternativos fictícios (sem tabela persistente)")
df.printSchema()
display(df)

# COMMAND ----------
# Lab 2: seleção e filtro
norte = df.select("unidade", "exames").filter(F.col("unidade") == "Norte")
display(norte)

# COMMAND ----------
# Lab 3: agregação
# Definir o DataFrame é uma transformação; display solicita resultados.
totais = df.groupBy("unidade").agg(F.sum("exames").alias("total")).orderBy("unidade")
display(totais)

# COMMAND ----------
# Lab 4: SQL equivalente
df.createOrReplaceTempView("exames_aula03")
resultado_sql = spark.sql("""
    SELECT unidade, SUM(exames) AS total
    FROM exames_aula03
    GROUP BY unidade ORDER BY unidade
""")
display(resultado_sql)

# COMMAND ----------
# Validação da equivalência entre as duas consultas, sem assumir valores fixos.
assert totais.exceptAll(resultado_sql).count() == 0
assert resultado_sql.exceptAll(totais).count() == 0
print("As consultas SQL e PySpark retornaram os mesmos registros.")

# COMMAND ----------
# Lab 5: join com metas fictícias e coluna derivada
metas = spark.createDataFrame([("Norte", 160), ("Sul", 100)], "unidade string, meta int")
indicadores = totais.join(metas, "unidade", "left").withColumn("saldo", F.col("total") - F.col("meta"))
display(indicadores.orderBy("unidade"))

# COMMAND ----------
# Lab 6: plano de execução
totais.explain("formatted")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Desafio (resolva antes de olhar o gabarito nos slides)
# MAGIC 1. Quantos registros existem?
# MAGIC 2. Qual é a soma geral de exames?
# MAGIC 3. Quais unidades estão abaixo da meta?
# MAGIC 4. Por que essas leituras não criam versões Delta?
# MAGIC Registre os resultados reais. Se os dados da aula 02 não mudaram, espera-se 4 registros, 260 exames e Sul com saldo -20.

# COMMAND ----------
# Escreva sua solução nesta célula.
