# Databricks notebook source
# MAGIC %md
# MAGIC # Aula 07 — Experimentação e testes A/B
# MAGIC Dados sintéticos; execute célula por célula. Use catálogo/esquema graváveis exclusivos de estudo.
# MAGIC As quatro tabelas aula07_ab_* são sobrescritas. Confirme que não contêm dados de outros projetos.
# MAGIC Não há resultados observados até a execução.

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 01 — Protocolo
# MAGIC Unidade: cliente. Métrica primária: conversão por cliente atribuído em 14 dias.
# MAGIC H0: pB = pA; H1: pB != pA. Alfa 5%, poder 80%, baseline 8%, MDE 1,5 pp.
# MAGIC Janela e amostra fixadas antes de olhar os dados. Exemplo de guardrails: custo e reclamações (não simulados).

# COMMAND ----------
import math
from statistics import NormalDist
import numpy as np
from pyspark.sql import functions as F
import matplotlib.pyplot as plt

alpha, power = 0.05, 0.80
p_a, p_b = 0.08, 0.095
n_per_group = 10_000
seed = 42

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 02 — Tamanho da amostra
# MAGIC Aproximação normal para duas proporções independentes, alocação 1:1, teste bilateral.
# MAGIC Em produção, ajustar para perdas, clusters, múltiplas métricas e outras condições do desenho.

# COMMAND ----------
normal = NormalDist()
z_alpha = normal.inv_cdf(1-alpha/2)
z_power = normal.inv_cdf(power)
p_bar = (p_a+p_b)/2
n_min = math.ceil(((z_alpha*math.sqrt(2*p_bar*(1-p_bar)) +
                  z_power*math.sqrt(p_a*(1-p_a)+p_b*(1-p_b))) /
                 abs(p_b-p_a))**2)
print(f"Amostra mínima aproximada por grupo: {n_min:,}")
assert n_per_group >= n_min

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 03 — Randomização
# MAGIC Alocação balanceada fixa, sem reposição, com semente reproduzível.
# MAGIC Cada cliente recebe exatamente um braço. Bernoulli simula conversões independentes.
# MAGIC Os 800 e 950 do exemplo teórico não são impostos à simulação.

# COMMAND ----------
rng_assign = np.random.default_rng(seed)
rng_outcome = np.random.default_rng(seed+1)
ids = rng_assign.permutation(np.arange(1, 2*n_per_group+1))
groups = np.repeat(["A","B"], n_per_group)
prob = np.where(groups == "A", p_a, p_b)
converted = rng_outcome.binomial(1, prob)
rows = [(int(i), str(g), int(y)) for i,g,y in zip(ids,groups,converted)]
raw = spark.createDataFrame(rows, "cliente_id long, grupo string, converteu int")
display(raw.limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 04 — Bronze (Delta)
# MAGIC Os nomes abaixo usam o catálogo e o esquema correntes. Não execute em esquema de produção.

# COMMAND ----------
spark.sql("SELECT current_catalog() AS catalogo, current_schema() AS esquema").show()
bronze = "aula07_ab_bronze"
silver = "aula07_ab_silver"
rejeitados = "aula07_ab_rejeitados"
gold = "aula07_ab_gold"
raw.write.format("delta").mode("overwrite").saveAsTable(bronze)
assert spark.table(bronze).count() == 2*n_per_group

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 05 — Silver e qualidade
# MAGIC Rejeitar IDs ausentes/inválidos, grupos inválidos, desfechos inválidos e todas as ocorrências de ID duplicado.
# MAGIC Em um experimento real, investigar perdas e duplicidades antes de analisar; não excluir silenciosamente.

# COMMAND ----------
b = spark.table(bronze)
dups = b.groupBy("cliente_id").count().filter("count > 1").select("cliente_id")
marked = b.join(dups.withColumn("duplicado", F.lit(True)), "cliente_id", "left")
validated = marked.withColumn("motivo",
    F.when(F.col("cliente_id").isNull() | (F.col("cliente_id") <= 0), "ID inválido")
     .when(F.col("grupo").isNull() | ~F.col("grupo").isin("A","B"), "Grupo inválido")
     .when(F.col("converteu").isNull() | ~F.col("converteu").isin(0,1), "Desfecho inválido")
     .when(F.col("duplicado").isNotNull(), "ID duplicado"))
validated.filter(F.col("motivo").isNotNull()).drop("duplicado").write.format("delta").mode("overwrite").saveAsTable(rejeitados)
validated.filter(F.col("motivo").isNull()).select("cliente_id","grupo","converteu").write.format("delta").mode("overwrite").saveAsTable(silver)
nb, ns, nr = [spark.table(t).count() for t in [bronze,silver,rejeitados]]
assert nb == ns + nr
assert nr == 0, "Investigar rejeições e perdas antes de inferir efeito"
assert spark.table(silver).select("cliente_id").distinct().count() == ns
print(f"Bronze={nb}, Silver={ns}, rejeitados={nr}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 06 — Gold com SQL

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {gold} USING DELTA AS
SELECT grupo, COUNT(*) AS clientes, SUM(converteu) AS conversoes,
       AVG(CAST(converteu AS DOUBLE)) AS taxa
FROM {silver}
GROUP BY grupo
""")
display(spark.sql(f"SELECT * FROM {gold} ORDER BY grupo"))
g = {r["grupo"]: r.asDict() for r in spark.table(gold).collect()}
assert set(g) == {"A","B"}
assert sum(r["clientes"] for r in g.values()) == ns
assert all(r["clientes"] == n_per_group for r in g.values())

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 07 — Inferência
# MAGIC Teste z bilateral com proporção combinada sob H0.
# MAGIC IC de Wald aproximado usa variância não combinada; adequado ao exemplo com contagens grandes.
# MAGIC Apenas os dois registros agregados são trazidos ao Python.

# COMMAND ----------
def analisar(a, b, alpha=0.05):
    na, nb = a["clientes"], b["clientes"]
    xa, xb = a["conversoes"], b["conversoes"]
    assert min(xa, xb, na-xa, nb-xb) >= 10, "Aproximação normal pode ser inadequada"
    pa, pb = xa/na, xb/nb
    diff = pb-pa
    pooled = (xa+xb)/(na+nb)
    se0 = math.sqrt(pooled*(1-pooled)*(1/na+1/nb))
    z = diff/se0
    p_value = math.erfc(abs(z)/math.sqrt(2))
    se = math.sqrt(pa*(1-pa)/na + pb*(1-pb)/nb)
    critical = NormalDist().inv_cdf(1-alpha/2)
    lo, hi = diff-critical*se, diff+critical*se
    return dict(pa=pa,pb=pb,diff=diff,uplift=diff/pa,z=z,p=p_value,lo=lo,hi=hi)

result = analisar(g["A"], g["B"], alpha)
for k,v in result.items():
    print(f"{k}: {v:.6f}")

# Exemplo fixo para conferência, independente dos dados sorteados.
ref = analisar({"clientes":10000,"conversoes":800},{"clientes":10000,"conversoes":950})
assert math.isclose(ref["diff"], 0.015)
assert math.isclose(ref["uplift"], 0.1875)
print("Exemplo fixo:", ref)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 08 — Decisão
# MAGIC Não confundir significância com relevância econômica. Não rejeitar H0 não prova igualdade.
# MAGIC Custo e margem são hipóteses didáticas, não dados medidos.

# COMMAND ----------
r = result
print("Rejeitar H0" if r["p"] < alpha else "Não rejeitar H0")
print(f"Diferença: {100*r['diff']:.2f} pp; uplift: {100*r['uplift']:.2f}%")
print(f"IC95% aproximado: [{100*r['lo']:.2f}, {100*r['hi']:.2f}] pp")
publico, margem, custo = 100_000, 50, 20_000
beneficio = r["diff"]*publico*margem-custo
print(f"Benefício incremental ilustrativo: R$ {beneficio:,.2f}")
print("Não recomendar rollout sem avaliar guardrails, incerteza e validade do desenho.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Lab 09 — Visualização e comunicação

# COMMAND ----------
fig, ax = plt.subplots(figsize=(6,4))
bars = ax.bar(["A — Controle","B — Tratamento"], [100*r["pa"],100*r["pb"]])
ax.bar_label(bars, fmt="%.2f%%")
ax.set_ylabel("Conversão (%)")
ax.set_ylim(0, max(100*r["pa"],100*r["pb"])*1.25)
ax.set_title("Conversão por grupo — dados sintéticos")
plt.tight_layout()
plt.show()
fig, ax = plt.subplots(figsize=(6,2.5))
ax.errorbar(100*r["diff"], 0, xerr=[[100*(r["diff"]-r["lo"])],[100*(r["hi"]-r["diff"])]], fmt="o", capsize=5)
ax.axvline(0, linestyle="--")
ax.set_yticks([])
ax.set_xlabel("Diferença B − A (pontos percentuais)")
ax.set_title("Efeito estimado e IC de 95%")
plt.tight_layout()
plt.show()

# COMMAND ----------
# MAGIC %md
# MAGIC ### Desafio e revisão
# MAGIC 1. Repetir a geração de conversões com taxas iguais e com efeito menor, mantendo o desenho; não selecionar sementes por significância.
# MAGIC 2. Para a taxa igual, mantenha o n planejado original e pule o cálculo de MDE com diferença zero; o MDE de planejamento continua 1,5 pp.
# MAGIC 3. Simular alocação independente 55/45 e discutir SRM. O teste principal tem 50/50 fixo por construção.
# MAGIC 4. Explicar p-valor, IC, poder, intenção de tratar e relevância econômica.
# MAGIC 5. Registrar saídas observadas, dificuldades e conclusões no relatório posterior.
