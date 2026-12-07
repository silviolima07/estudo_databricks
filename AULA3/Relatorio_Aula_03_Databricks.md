# Databricks — Aula 03: Apache Spark e PySpark

**Aluno:** Silvio Lima  
**Data da prática:** 07/12/2026  
**Trilha:** Aula 3 de 6 — Ciência e Engenharia de Dados  
**Caso de estudo:** rede fictícia de unidades de exames laboratoriais  
**Status:** seis laboratórios e desafio prático concluídos; revisão oral de seis perguntas técnicas realizada.

> Relatório reconstruído a partir dos slides e da discussão oral. Os resultados confirmados pelo aluno são identificados no texto. Os trechos de código reproduzem os exercícios ou suas formas equivalentes; não são uma exportação do notebook executado. Não há dados reais de pacientes ou credenciais.

## 1. Objetivos e conceitos iniciais

- Apache Spark: motor de processamento distribuído, com uso de memória e disco conforme a necessidade.
- PySpark: API Python do Spark, não um motor diferente. A facilidade de programação em Python não significa necessariamente maior velocidade de execução em relação ao SQL ou Scala.
- Databricks: plataforma que integra notebooks, computação, armazenamento e serviços de dados e IA.
- Delta Lake: camada de tabelas transacionais, com consistência, versionamento e acesso a estados anteriores enquanto o histórico necessário estiver disponível.
- Driver: coordena o planejamento e as tarefas. Executores processam tarefas sobre partições. Uma partição é uma subdivisão lógica dos dados, não necessariamente uma máquina exclusiva.
- DataFrame: abstração tabular com colunas nomeadas e tipos definidos. No Spark, pode ser processado de maneira distribuída.

O pequeno conjunto fictício permite validar conceitos e comandos, mas não constitui um benchmark de desempenho distribuído.

## 2. Laboratórios

### Lab 1 — Ler uma tabela Delta (slide 6)

```python
from pyspark.sql import functions as F
spark.sql("SELECT current_catalog(), current_schema()").show()
df = spark.table("aula02_exames")
df.printSchema()
display(df)
```

Discussão linha a linha:

- `F` é o apelido do módulo de funções do PySpark, utilizado em expressões como `F.sum` e `F.col`.
- `current_catalog()` e `current_schema()` verificam o contexto de trabalho. Se necessário, informar `catalogo.esquema.aula02_exames`.
- `spark.table()` cria um DataFrame que referencia a tabela, sem regravá-la.
- `printSchema()` mostra o esquema; `display(df)` solicita os resultados para visualização.

**Dúvida discutida:** os dados permanecem após terminar a sessão? Tabelas persistidas e notebooks podem permanecer no workspace mesmo quando a computação é desligada. Variáveis da sessão, como `df`, precisam ser recriadas quando a sessão termina. Não há garantia de retenção indefinida de uma conta gratuita; guardar materiais e scripts no GitHub é uma forma de permitir reconstrução. O prazo específico não foi revalidado nesta compilação.

**Estado inicial confirmado:** quatro registros da aula 02, total de 260 exames; tabela na versão 2. Cada linha representa uma quantidade de exames, não um exame individual.

### Lab 2 — Seleção e filtro (slide 7)

```python
norte = (df
    .select("unidade", "exames")
    .filter(F.col("unidade") == "Norte"))
display(norte)
```

- `select` seleciona colunas; `filter` seleciona linhas segundo uma condição.
- `F.col("unidade") == "Norte"` constrói uma expressão de filtro.
- Os métodos devolvem novos DataFrames; o original não é alterado.
- Os parênteses externos permitem distribuir a expressão por várias linhas em Python. O encadeamento de métodos (*method chaining*) permite aplicar um método ao resultado do anterior.

O aluno testou a retirada dos parênteses externos com a expressão em uma linha e confirmou o funcionamento:

```python
norte = df.select("unidade", "exames").filter(F.col("unidade") == "Norte")
```

O filtro não soma os exames. Dados esperados para Norte: 120, 30 e 30 (sem ordem garantida sem `orderBy`).

### Conceito intermediário — Transformações, ações e lazy evaluation (slide 8)

`select`, `filter`, `withColumn`, `groupBy().agg()` e `orderBy` são transformações que compõem o plano. `count()`, `show()`, operações de escrita e, no Databricks, `display(df)` solicitam resultados e desencadeiam processamento.

O Spark pode analisar e otimizar o plano antes de executar a computação dos dados, por exemplo, evitando colunas desnecessárias ou aplicando filtros antecipadamente quando possível. Isso não significa que nenhuma análise ou leitura de metadados ocorra antes da ação. Ação não significa necessariamente modificar uma tabela.

Evitar `collect()` sem limites em grandes conjuntos: ele traz os resultados para o cliente/driver e pode esgotar a memória.

### Lab 3 — Somar exames por unidade (slide 9)

```python
totais = (df.groupBy("unidade")
    .agg(F.sum("exames").alias("total"))
    .orderBy("unidade"))
display(totais)
```

`groupBy` define a chave de agrupamento; `agg` define a agregação; `F.sum` soma a coluna `exames`; `alias` nomeia a coluna resultante; `orderBy` ordena por unidade em ordem ascendente por padrão. O resultado é um novo DataFrame, não uma tabela gravada.

**Resultado confirmado:**

| Unidade | Total |
|---|---:|
| Norte | 180 |
| Sul | 80 |

A semelhança com SQL foi reconhecida pelo aluno. A principal novidade em relação ao Pandas foi a separação entre transformações e ações.

### Lab 4 — SQL equivalente (slide 10)

```python
# Forma equivalente ao exercício; nome da visão temporária usado na aula.
df.createOrReplaceTempView("exames_aula03")
resultado_sql = spark.sql("""
    SELECT unidade, SUM(exames) AS total
    FROM exames_aula03
    GROUP BY unidade
    ORDER BY unidade
""")
display(resultado_sql)
```

**Resultado confirmado:** Norte = 180; Sul = 80, igual ao Lab 3.

A visão temporária é uma ponte entre DataFrames e SQL. Ela permite consultar pelo nome um DataFrame que pode ter sido produzido por filtros, joins e outras transformações. Não cria outra cópia física nem grava a tabela Delta; sua existência está vinculada à sessão Spark.

Neste exercício, a visão não era obrigatória: seria possível consultar `aula02_exames` diretamente. Seu propósito foi demonstrar a integração. SQL e a API DataFrame utilizam o motor Spark e podem produzir planos equivalentes; isso não é garantia de planos idênticos para qualquer código.

### Lab 5 — Enriquecer com metas por unidade (slide 11)

```python
metas = spark.createDataFrame(
    [("Norte", 160), ("Sul", 100)],
    "unidade string, meta int")
indicadores = (totais.join(metas, "unidade", "left")
    .withColumn("saldo", F.col("total") - F.col("meta")))
display(indicadores.orderBy("unidade"))
```

O aluno identificou corretamente a origem de `totais` (Lab 3), a criação do DataFrame de metas e o `left join` pela chave `unidade`, que preserva todas as linhas de `totais`. `withColumn` cria a coluna derivada `saldo`, calculada por total menos meta. Se não houver meta correspondente, `meta` e `saldo` ficam nulos. As metas são fictícias.

| Unidade | Total | Meta | Saldo |
|---|---:|---:|---:|
| Norte | 180 | 160 | +20 |
| Sul | 80 | 100 | −20 |

**Validação:** o saldo da unidade Sul foi confirmado no desafio prático. O aluno explicou corretamente os dois cálculos. As transformações encadeadas no DataFrame não alteraram a tabela Delta.

### Lab 6 — Entender o plano de execução (slide 12)

```python
totais.explain("formatted")
```

O método apresenta o plano físico formatado, não uma medição do tempo de processamento. O plano aparece em uma estrutura hierárquica de árvore, normalmente interpretada a partir dos nós de origem em direção ao resultado. Os números identificam nós, não necessariamente etapas independentes.

O aluno relatou os seguintes elementos na saída:

- `AdaptiveSparkPlan (13)`: o Adaptive Query Execution (AQE) permite ajustes durante a execução usando informações do processamento.
- `Initial Plan` e `Photon Result Stage (12)`: plano inicial e etapa de resultado associada ao Photon, motor de execução vetorizado da Databricks.
- `Photon Columnar to Row`: conversão da representação colunar para linhas quando necessário, sem modificar os valores.

Não foi capturada a saída integral do plano; os elementos acima são os relatados oralmente.

Operações centrais do slide:

- **Scan:** leitura ou acesso à origem dos dados.
- **Aggregate:** cálculo das agregações, como soma por unidade.
- **Exchange:** redistribuição dos dados, quando necessária. Pode representar shuffle ou broadcast conforme o plano.

**Exemplo conceitual:** uma partição calcula 120 exames de Norte e outra 60. As somas parciais podem ocorrer em paralelo; o shuffle redistribui os resultados por chave e a agregação final calcula 180. Não é necessário reunir todos os exames de todas as unidades em uma única partição. Shuffle não é a agregação propriamente dita nem uma garantia de paralelismo; pode envolver rede e disco, com custo de desempenho. O plano real depende do ambiente, da origem e das otimizações.

## 3. Desafio prático (slide 13)

Executado antes da inserção adicional da região Leste.

### 3.1 Contar registros

```python
df.count()
```

**Resultado confirmado:** 4 registros.

### 3.2 Somar todos os exames

```python
df.agg(F.sum("exames")).show()
```

**Resultado confirmado:** 260 exames. Não é necessário `groupBy` para uma soma geral. `agg` é a transformação; `show` solicita o resultado. A coluna é indicada como argumento da função, não filtrada.

### 3.3 Identificar unidades abaixo da meta

```python
indicadores.filter(F.col("saldo") < 0).show()
```

**Resultado confirmado:** Sul, total 80, meta 100, saldo −20. O filtro seleciona linhas e preserva as colunas; valores nulos não atendem à condição de menor que zero.

### 3.4 Explicar por que leituras não criam versões Delta

Em uma célula SQL:

```sql
%sql
DESCRIBE HISTORY aula02_exames
```

**Resultado confirmado:** versão 2, como ao final da aula anterior. O aluno concluiu que `df`, `totais`, `metas`, `indicadores` e a view temporária não eram alterações persistidas na tabela original. Nenhum dos seis laboratórios solicitou escrita nela.

**Dúvida de sintaxe resolvida:** um comando SQL executado como código Python gera erro. Em uma célula Python do Databricks, utilizar `%sql` na primeira linha ou invocar `spark.sql(...)` dentro de Python. `DESCRIBE` mostra o esquema; `DESCRIBE HISTORY` mostra transações e versões.

## 4. Experimento adicional — Delta Lake, versionamento e Time Travel

### 4.1 Confirmar o formato da tabela

```sql
%sql
DESCRIBE DETAIL aula02_exames
```

**Resultado confirmado:** a primeira informação (`format`) apresentou `delta`. O Delta Log registra transações confirmadas; não é um log de todas as leituras nem necessariamente do valor individual de cada alteração.

### 4.2 Testar uma escrita

O aluno escolheu inserir uma nova região fictícia, Leste, com 100 exames:

```sql
%sql
INSERT INTO aula02_exames (unidade, exames)
VALUES ('Leste', 100)
```

Também é possível omitir os nomes das colunas se todos os valores estiverem na ordem correta e forem compatíveis com o esquema. Especificar colunas torna a intenção explícita.

**Resultados confirmados:** uma linha inserida e nova versão 3 no `DESCRIBE HISTORY`. **Resultados esperados após a escrita:** cinco registros, três unidades e 360 exames; esses totais pós-inserção não foram reconfirmados oralmente.

### 4.3 Investigar o conteúdo alterado

`DESCRIBE HISTORY` fornece tipo de operação, parâmetros e métricas; não é, em geral, um registro dos valores individuais inseridos. Inclusão de coluna é alteração de esquema, distinta de inserir uma linha. `DESCRIBE DETAIL` e `DESCRIBE` auxiliam a examinar as características e o esquema da tabela.

```sql
%sql
SELECT * FROM aula02_exames VERSION AS OF 3
EXCEPT ALL
SELECT * FROM aula02_exames VERSION AS OF 2
```

**Resultado esperado:** Leste, 100. O aluno discutiu o comando e compreendeu a diferença entre as versões; a saída exata não foi confirmada oralmente.

O `EXCEPT ALL` subtrai as ocorrências do segundo conjunto das do primeiro, preservando as duplicidades excedentes. Exemplo: se uma linha aparece duas vezes na versão 3 e uma na versão 2, sobra uma ocorrência. O `EXCEPT` sem `ALL` trabalha com resultados distintos.

A ordem importa. A consulta inversa (versão 2 menos versão 3) identificaria ocorrências removidas, e neste caso deve retornar vazio. O recurso Time Travel consulta estados históricos enquanto os arquivos e logs necessários estiverem disponíveis. Não cria tabelas físicas nem altera a versão. Para alterações de esquema, é necessário alinhar as colunas comparadas. Change Data Feed (CDF), quando disponível e habilitado no intervalo relevante, permite consultar mudanças de linhas de forma mais direta. Não foi habilitado nem testado neste laboratório.

## 5. Perguntas para entrevista técnica (slide 14)

As respostas abaixo consolidam a explicação oral do aluno e os ajustes discutidos, sem pretender ser uma transcrição palavra por palavra.

### 1. Qual a diferença entre Spark, PySpark e Delta Lake?

Spark é o motor de processamento distribuído, que utiliza memória e disco conforme a necessidade. PySpark é a API Python para utilizar esse motor, oferecendo a facilidade de trabalhar com a linguagem Python. Delta Lake é a camada de armazenamento de tabelas que oferece controle transacional, consistência e versionamento.

**Exemplo:** escrevemos transformações em PySpark, Spark planejou e executou as operações, e Delta Lake registrou a mudança da versão 2 para 3 após a inserção.

**Correção discutida:** o processamento em memória é uma característica do Spark, não exclusivamente do PySpark. A associação inicial com um motor predominantemente baseado em disco vinha da comparação com Hadoop MapReduce. PySpark não é necessariamente mais rápido que Scala ou SQL; bibliotecas Python locais também não se tornam distribuídas automaticamente.

### 2. O que é um DataFrame?

É uma estrutura tabular de dados com colunas nomeadas, tipos definidos e linhas, sobre a qual podemos aplicar filtros, agregações, junções e outras operações. No Spark, o DataFrame é uma abstração que pode ser processada de forma distribuída e possui um esquema.

**Exemplo:** `indicadores` tem unidade, total, meta e saldo. Podemos filtrar a unidade abaixo da meta sem alterar a tabela Delta original. A ordem das linhas não é garantida sem uma ordenação explícita.

### 3. O que são partições e shuffle?

Partições são subdivisões lógicas do conjunto de dados que possibilitam distribuir tarefas e executar processamento em paralelo. Shuffle é a redistribuição de dados entre partições conforme a necessidade da operação, como `groupBy`, alguns joins e ordenações.

**Exemplo:** resultados parciais da unidade Norte em partições distintas podem ser redistribuídos pela chave unidade, permitindo calcular a soma final de 180 exames. O shuffle não é a soma em si e pode ser custoso por envolver comunicação e disco.

**Correção discutida:** o `shuffle` do `train_test_split` do Scikit-learn é um embaralhamento aleatório antes da divisão treino/teste; no Spark, shuffle significa redistribuição, não necessariamente aleatoriedade.

### 4. O que é Lazy Evaluation?

É a execução sob demanda: as transformações definem o plano, que o Spark pode analisar e otimizar; uma ação solicita um resultado e desencadeia o processamento.

**Exemplo:** `select` e `filter` definem o que será realizado; `display`, `show` ou `count` solicitam o resultado. O Spark pode reorganizar operações quando preserva o resultado e melhora a eficiência.

**Correção discutida:** uma ação não é necessariamente uma alteração de dados; a sequência planejada é de operações, não apenas de ações. Palavras-chave: planejamento, otimização e execução sob demanda.

### 5. Por que count e sum têm resultados diferentes?

`df.count()` conta linhas; `F.count("coluna")` conta valores não nulos da coluna. `F.sum("coluna")` soma os valores numéricos não nulos.

**Exemplo:** antes da inclusão da região Leste, havia quatro registros e 260 exames. Cada registro representa uma quantidade, não um exame individual.

### 6. Quando escolher Spark em vez de Pandas?

Considerar quatro critérios, conforme a resposta final aprovada oralmente pelo aluno:

1. Volume dos dados e memória disponível.
2. Complexidade das operações.
3. Necessidade de escalabilidade.
4. Conhecimento da equipe e facilidade de manutenção/reprodutibilidade.

Pandas normalmente realiza processamento local, com operações vetorizadas eficientes, e é uma boa opção para tarefas que cabem confortavelmente nos recursos de uma máquina. Spark pode distribuir o processamento em partições e executores, otimizar consultas e usar disco quando necessário, sendo indicado quando a escala justifica o custo de coordenação.

**Exemplo discutido:** um arquivo de 16 GB em uma máquina com 8 GB de RAM pode inviabilizar o carregamento integral com Pandas. A leitura em lotes pode ser uma alternativa, mas requer gerenciamento e pode complicar joins e agregações globais. Spark pode gerenciar partições e aproveitar computação distribuída; não garante que qualquer consulta caiba nos recursos ou seja mais rápida. O tamanho do arquivo também não equivale necessariamente à memória utilizada. Não existe um limite universal de linhas para escolher a ferramenta. Considerar ainda o custo da infraestrutura.

A contribuição do aluno sobre a equipe foi mantida: uma solução precisa ser compreensível, reproduzível e sustentável por quem a utilizará depois.

## 6. Reprodutibilidade e portfólio (slide 15)

Este relatório complementa o material já organizado no repositório `estudo_databricks`, nas pastas `AULA1`, `AULA2` e `AULA3`. Está localizado em `AULA3/Relatorio_Aula_03_Databricks.md`, ao lado dos slides e do script de laboratório.

Este relatório é uma peça do portfólio. Slides originais, notebook exportado com resultados e material das demais aulas devem ser adicionados separadamente; não foram incorporados a este arquivo.

A tabela ao final do experimento já está na versão 3. Para repetir os resultados originais (4 registros, 260 exames), consultar a versão 2, enquanto disponível, ou reconstruir os dados em uma tabela de teste isolada. Não executar repetidamente o INSERT adicional na tabela original sem considerar duplicidades e mudanças de versão. Se recalcular indicadores após incluir Leste, a região não possui meta no DataFrame `metas` atual e terá meta e saldo nulos pelo left join.

## 7. Referências para aprofundamento (slide 16)

Links indicados no material da aula (não revalidados nesta compilação):

- [Databricks — PySpark basics](https://docs.databricks.com/aws/en/pyspark/basics)
- [Databricks — Tutorial de DataFrames](https://docs.databricks.com/aws/en/getting-started/dataframes)
- [Apache Spark — DataFrame quickstart](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html)

**Próxima aula:** Arquitetura Medalhão — Bronze, Silver e Gold.