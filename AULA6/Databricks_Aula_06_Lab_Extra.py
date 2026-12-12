# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 06 — Laboratório complementar
# MAGIC Glue Crawler versus descoberta de arquivos e registro de tabelas no Unity Catalog.
# MAGIC Use um catálogo e esquema de prática graváveis. Requer CREATE VOLUME, CREATE TABLE e acesso ao volume.
# MAGIC Dados fictícios. Não usa AWS, streaming nem Auto Loader; demonstra a alternativa batch por diretório.

# COMMAND ----------

# 1 — Contexto e volume gerenciado
from uuid import uuid4
import re

ctx = spark.sql("SELECT current_catalog() AS cat, current_schema() AS sch").first()
assert ctx.cat not in ("hive_metastore", "spark_catalog"), "Selecione um catálogo Unity Catalog."
def qi(s):
    return "`" + s.replace("`", "``") + "`"

ns = f"{qi(ctx.cat)}.{qi(ctx.sch)}"
volume = "aula06_crawler_lab"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {ns}.{qi(volume)}")
run = uuid4().hex[:12]
root = f"/Volumes/{ctx.cat}/{ctx.sch}/{volume}/{run}"
prefix = f"aula06_extra_{run}_"
print(root, prefix)

# COMMAND ----------

# 2 — Quatro arquivos CSV, dois datasets com estruturas diferentes
samples = {
    "exames/dia1.csv": "lote_id,quantidade\nE001,125\nE002,80\n",
    "exames/dia2.csv": "lote_id,quantidade\nE003,60\nE004,100\n",
    "unidades/parte1.csv": "unidade_id,nome,cidade\nU1,Norte,SJC\nU2,Sul,SJC\n",
    "unidades/parte2.csv": "unidade_id,nome,cidade\nU3,Leste,SJC\n",
}
for relative, data in samples.items():
    dbutils.fs.mkdirs(f"{root}/{relative.split('/')[0]}")
    dbutils.fs.put(f"{root}/{relative}", data, False)

# COMMAND ----------

# 3 — Descobrir diretórios (convenção: um dataset por subdiretório)
dirs = sorted([x for x in dbutils.fs.ls(root) if x.isDir()], key=lambda x: x.name)
groups = {x.name.rstrip("/"): x.path for x in dirs}
assert set(groups) == {"exames", "unidades"}
for name, path in groups.items():
    assert re.fullmatch(r"[a-z][a-z0-9_]*", name)
    print(name, [f.name for f in dbutils.fs.ls(path)])

# COMMAND ----------

# 4 — Verificar catálogo antes de ler
def registered():
    return sorted(r.tableName for r in spark.sql(f"SHOW TABLES IN {ns}").collect()
                  if r.tableName.startswith(prefix))

assert registered() == []
print("Antes da leitura:", registered())

# COMMAND ----------

# 5 — Ler e inferir esquema de cada conjunto; vários arquivos por DataFrame
frames = {}
for name, path in groups.items():
    df = (spark.read.option("header", True).option("inferSchema", True)
          .option("enforceSchema", False).csv(path))
    frames[name] = df
    print(name, df.count())
    df.printSchema()
    display(df)

# COMMAND ----------

# 6 — A leitura, inclusive a ação count, não registra tabelas permanentes
assert registered() == []
print("Depois de ler:", registered())

# COMMAND ----------

# 7 — Automatizar criação/registro: uma chamada por grupo, dentro do loop
for name, df in frames.items():
    table = f"{ns}.{qi(prefix + name)}"
    df.write.format("delta").mode("errorifexists").saveAsTable(table)
    print("Registrada:", table)
assert registered() == sorted(prefix + n for n in groups)
print("Depois de gravar:", registered())

# COMMAND ----------

# 8 — Verificar resultados
exames = spark.table(f"{ns}.{qi(prefix+'exames')}")
unidades = spark.table(f"{ns}.{qi(prefix+'unidades')}")
assert exames.count() == 4
assert unidades.count() == 3
assert exames.agg({"quantidade": "sum"}).first()[0] == 365
display(spark.sql(f"DESCRIBE TABLE {ns}.{qi(prefix+'exames')}"))
display(spark.sql(f"DESCRIBE TABLE {ns}.{qi(prefix+'unidades')}"))
print("Validação: 4 CSVs, 2 tabelas, 4 exames (lotes), 3 unidades, 365 exames em quantidade.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Discussão
# MAGIC - Os 4 CSVs ficaram no volume e a leitura não cadastrou tabelas.
# MAGIC - O loop automatizou a gravação e o registro de 2 tabelas Delta gerenciadas.
# MAGIC - O agrupamento por pasta é uma convenção didática. Não há descoberta arbitrária de schemas misturados.
# MAGIC - Glue Crawler identifica metadados e pode agrupar arquivos em tabelas sem copiá-los. A política de agrupamento depende da configuração.
# MAGIC - Auto Loader pode descobrir novos arquivos e inferir/evoluir schemas por fluxo. Não foi utilizado neste exemplo.
# MAGIC - Em produção, validar schemas e escolher política de agrupamento, destino, idempotência e tratamento de erros.
# MAGIC - Uma tabela externa também pode ser registrada sem regravar dados, quando formato e localização são compatíveis.
# MAGIC - Nova execução cria novos objetos de prática; não é um pipeline incremental idempotente.
# MAGIC - Após a aula, remova somente os objetos deste run se desejar; nenhum DROP é executado automaticamente.
