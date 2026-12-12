# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 06 — Unity Catalog e governança
# MAGIC Dados fictícios. Execute uma célula por vez em esquema Unity Catalog de prática.
# MAGIC Confirme que os objetos aula06_lotes e aula06_indicadores são exclusivos deste laboratório.
# MAGIC A criação usa IF NOT EXISTS: caso já existam com outro conteúdo, interrompa e escolha outro esquema.

# COMMAND ----------

# Lab 1 — Contexto
ctx = spark.sql("SELECT current_catalog() AS catalogo, current_schema() AS esquema, current_user() AS usuario").first()
print("Catálogo:", ctx.catalogo, "| Esquema:", ctx.esquema)
assert ctx.catalogo not in ("hive_metastore", "spark_catalog"), "Selecione um catálogo Unity Catalog gravável."
display(spark.sql("SELECT current_catalog(), current_schema()"))

# COMMAND ----------

# Lab 2 — Tabela gerenciada (sem LOCATION)
def ident(s):
    return "`" + s.replace("`", "``") + "`"

namespace = f"{ident(ctx.catalogo)}.{ident(ctx.esquema)}"
base = f"{namespace}.aula06_lotes"
view = f"{namespace}.aula06_indicadores"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {base} USING DELTA
COMMENT 'Aula 06: lotes de exames inteiramente fictícios'
AS SELECT * FROM VALUES
 ('E001','Norte',125,250.00),
 ('E002','Norte',40,80.00),
 ('E003','Sul',80,160.00),
 ('E004','Norte',20,40.00),
 ('E005','Leste',100,200.00)
 AS t(lote_id, unidade, exames, custo_simulado)
""")
display(spark.table(base))
expected = {("E001","Norte",125,250),("E002","Norte",40,80),("E003","Sul",80,160),("E004","Norte",20,40),("E005","Leste",100,200)}
actual = [tuple(r) for r in spark.table(base).select("lote_id","unidade","exames","custo_simulado").collect()]
assert len(actual) == 5 and set(actual) == expected, "Objeto existente difere do laboratório; use outro esquema."

# COMMAND ----------

# Lab 3 — Descoberta e metadados
display(spark.sql(f"SHOW TABLES IN {namespace} LIKE 'aula06_*'"))
display(spark.sql(f"DESCRIBE TABLE EXTENDED {base}"))
display(spark.sql(f"DESCRIBE DETAIL {base}"))

# COMMAND ----------

# Lab 4 — View: publicar somente indicadores
spark.sql(f"""
CREATE VIEW IF NOT EXISTS {view}
COMMENT 'Indicadores agregados de exames; sem lote_id ou custo'
AS SELECT unidade, COUNT(*) AS lotes, SUM(exames) AS total_exames
FROM {base} GROUP BY unidade
""")
display(spark.sql(f"SELECT * FROM {view} ORDER BY unidade"))
display(spark.sql(f"DESCRIBE TABLE {view}"))

# COMMAND ----------

# Lab 5 — Inspecionar permissões, sem alterar acessos
# A visibilidade depende do principal que executa. Erros nesta célula não invalidam as demais.
for kind, obj in [("SCHEMA",namespace),("TABLE",base),("VIEW",view)]:
    try:
        display(spark.sql(f"SHOW GRANTS ON {kind} {obj}"))
    except Exception as e:
        print(f"Inspeção de {kind} indisponível: {type(e).__name__}: {str(e)[:350]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Menor privilégio (discussão, não executar GRANT)
# MAGIC Engenharia precisa de acesso adequado às tabelas de processamento.
# MAGIC Analistas podem receber SELECT na view e USE CATALOG / USE SCHEMA nos pais.
# MAGIC Não conceder SELECT na base se o objetivo for restringir seus detalhes.
# MAGIC Um teste real exige outro principal; a inspeção feita como proprietário não comprova isolamento.

# COMMAND ----------

# Lab 6 — Histórico Delta e linhagem
display(spark.sql(f"DESCRIBE HISTORY {base}"))
# COMMAND ----------

# MAGIC %md
# MAGIC No Catalog Explorer, localize a tabela e a view, observe a aba Lineage (se disponível).
# MAGIC Registre a relação observada ou a limitação. O histórico Delta mostra operações e versões da tabela,
# MAGIC não todos os acessos. Linhagem e logs de auditoria são evidências diferentes.

# COMMAND ----------

# Lab 7 — Validação
base_stats = spark.sql(f"SELECT COUNT(*) AS n, SUM(exames) AS exames FROM {base}").first()
view_rows = spark.table(view).collect()
assert set(spark.table(view).columns) == {"unidade","lotes","total_exames"}
assert {(r.unidade,r.lotes,r.total_exames) for r in view_rows} == {("Norte",3,185),("Sul",1,80),("Leste",1,100)}
assert base_stats.n == sum(r.lotes for r in view_rows) == 5
assert base_stats.exames == sum(r.total_exames for r in view_rows) == 365
print("Validação OK: 5 lotes, 3 unidades, 365 exames.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Revisão oral
# MAGIC 1. O que Unity Catalog acrescenta ao Delta Lake?
# MAGIC 2. Qual a diferença entre catálogo e esquema?
# MAGIC 3. Como liberar somente indicadores para um analista?
# MAGIC 4. O que investigar quando um SELECT retorna erro de permissão?
# MAGIC 5. Qual a diferença entre linhagem, histórico e auditoria?
# MAGIC 6. Como o Job da Aula 05 demonstrou idempotência?
# MAGIC 7. Como separar governança, qualidade e orquestração?
# MAGIC Registre as respostas e saídas efetivamente observadas. Não apague objetos de outras aulas.
