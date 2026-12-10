# Relatório da Aula 04 — Arquitetura Medalhão: Bronze, Silver e Gold

**Data da prática:** 10/12/2026  
**Aluno:** Silvio Lima  
**Ambiente:** Databricks Free Edition, catálogo `workspace`, esquema `default` (informados durante a execução).  
**Status:** laboratório executado, reconciliação conferida e seis questões de entrevista discutidas.  
**Material:** [Slides](Databricks_Aula_04.pptx) · [Notebook](Databricks_Aula_04_Lab.py) · [Guia](Guia_Aula_04.md).

Este relatório registra as explicações, dúvidas, raciocínios, correções e resultados relatados durante a aula. Os dados são inteiramente fictícios. As saídas foram confirmadas oralmente pelo aluno durante a prática; não foram coletados screenshots nem executado o notebook independentemente neste relatório. Os trechos de código são do notebook ou reconstruções equivalentes da prática, identificadas quando pertinente.

## 1. Objetivos e conceitos iniciais

A aula dá continuidade aos fundamentos de Databricks, Delta Lake e PySpark das aulas anteriores, integrando-os em um fluxo de engenharia de dados:

- Ingestão e preservação da origem.
- Padronização, conversão de tipos, regras de qualidade e tratamento de rejeições.
- Deduplicação, identificação de conflitos de chave e persistência.
- Agregação de indicadores de negócio.
- Reconciliação, rastreabilidade, reprocessamento e idempotência.

### 1.1. As três camadas

| Camada | Responsabilidade | Granularidade no laboratório |
|---|---|---|
| Bronze | Preservar dados como recebidos, com metadados de ingestão | Uma linha de origem, possivelmente inválida ou duplicada |
| Silver | Normalizar, validar, deduplicar e disponibilizar dados confiáveis | Um lote válido e único por linha |
| Gold | Preparar informações para consumo de negócio | Uma unidade por linha, com indicadores de exames e lotes |

A Gold recebe esse nome pela qualidade e adequação dos dados ao consumo, não por obrigatoriamente conter apenas agregações. Ela também pode conter dados detalhados orientados a uma finalidade analítica.

**Discussão — dados trimestrais e semestrais:** se a origem fornece três linhas mensais, a Bronze deve preservar essas três linhas. A Silver pode corrigir formatos, remover duplicidades e validar os dados, mantendo a granularidade mensal. A Gold pode agregar os meses 1–3, 4–6 etc. para produzir totais trimestrais. Essa é uma decisão de desenho, não uma proibição absoluta de agregar na Silver: a responsabilidade de cada camada depende dos requisitos e da granularidade desejada.

O aluno questionou se o código de agrupamento deveria fazer parte do código de limpeza. É possível executar tudo no mesmo notebook, mas separar logicamente as transformações Bronze → Silver e Silver → Gold facilita manutenção, testes, reprocessamento e compreensão. Em produção, podem ser tarefas independentes de um pipeline.

Neste laboratório há três tabelas Delta principais e uma quarta tabela de rejeitados. O formato Delta é a tecnologia de persistência; Bronze, Silver e Gold representam as responsabilidades arquiteturais.

### 1.2. Granularidade e chave de negócio

Cada linha representa um **lote de exames**, não um paciente, um exame individual ou uma unidade. `id_lote` é a chave de negócio fictícia; o laboratório exige sua unicidade global na Silver.

E003 e E004 representam lotes distintos da unidade Norte, cada um com 30 exames. Valores iguais de unidade e quantidade não tornam os lotes duplicados. Já E005 ocorre duas vezes com os mesmos atributos relevantes: trata-se de uma duplicata equivalente no contexto do exercício.

Em sistemas reais, a chave pode ser composta, como unidade + identificador local do lote, se os IDs não forem globalmente únicos. A chave deve ser definida com a área de negócio antes da deduplicação.

## 2. Laboratório: preparação e Bronze

### 2.1. Ambiente, variáveis e origem

```python
from pyspark.sql import functions as F

BRONZE = "aula04_bronze_exames"
SILVER = "aula04_silver_exames"
REJEITADOS = "aula04_rejeitados_exames"
GOLD = "aula04_gold_exames"

spark.sql("SELECT current_catalog(), current_schema()").show()
```

As variáveis em maiúsculas são strings com os nomes das tabelas, não tabelas nem DataFrames. O catálogo e esquema informados durante a aula foram workspace e default.

Dados sintéticos do notebook versionado:

| id_lote | unidade_raw | exames_raw |
|---|---|---|
| E001 | `" norte "` | `"120"` |
| E002 | Sul | `"80"` |
| E003 | Norte | `"30"` |
| E004 | NORTE | `"30"` |
| E005 | Leste | `"100"` |
| E005 | Leste | `"100"` |
| E006 | Sul | `"-5"` |
| E007 | Oeste | `"abc"` |
| E008 | string vazia | `"25"` |
| E009 | Norte | NULL |

Durante a explicação oral, foram mencionados outros exemplos de valores negativos e textos inválidos; a tabela acima reproduz os valores efetivos do notebook no GitHub, sem pressupor que os literais da cópia executada fossem idênticos.

```python
origem = spark.createDataFrame(
    dados, "id_lote string, unidade_raw string, exames_raw string"
)
bruto = origem.withColumn("fonte", F.lit("simulacao_aula04"))
bruto.write.format("delta").mode("overwrite").saveAsTable(BRONZE)
bronze = spark.table(BRONZE)
display(bronze)
```

Discussões e respostas:

- `createDataFrame` cria um DataFrame Spark com três colunas string. Manter exames como string permite representar fielmente dados brutos, inclusive valores inválidos.
- `F.lit` gera uma expressão de valor constante. `withColumn` cria um novo DataFrame com a coluna fonte, sem modificar origem.
- O DataFrame bruto ainda não é uma tabela Delta. A ação de escrita com `saveAsTable` cria ou substitui a tabela persistida no catálogo.
- `spark.table(BRONZE)` retorna um DataFrame que referencia a tabela persistida. Não transforma a tabela em outro formato nem cria necessariamente uma cópia física em memória.
- A leitura de volta demonstra a fronteira entre armazenamento Delta e processamento Spark, permitindo que outra etapa ou notebook consuma a Bronze sem depender do DataFrame original.
- `overwrite` substitui o conteúdo lógico da tabela. Neste exercício é seguro porque as tabelas são exclusivas do laboratório; não é uma estratégia universal de ingestão em produção.

**Resultado observado:** quatro colunas, sendo a última fonte; 10 registros na Bronze.

## 3. Qualidade: regras antes do código (slide 8)

O aluno observou que as regras devem ser definidas previamente com o negócio, e que toda decisão de exclusão deve ser fundamentada.

Regras do exercício:

1. Identificador de lote preenchido.
2. Unidade preenchida e padronizada.
3. Quantidade de exames conversível para inteiro, não nula.
4. Quantidade de exames não negativa; zero é permitido.
5. Preservar registros rejeitados e seu motivo.
6. Remover apenas duplicatas equivalentes; investigar IDs conflitantes.

### 3.1. Zero, nulo e valor inválido

Uma dúvida importante foi se nulo deve ser considerado um erro quando a unidade ainda não realizou exames.

- Zero: sabe-se que não houve exames.
- NULL: informação não disponível, desconhecida ou não aplicável, conforme o contrato de dados.
- Texto inválido: valor que não representa adequadamente o tipo esperado.

O `try_cast` pode produzir NULL tanto para entradas ausentes quanto para entradas inválidas. A coluna original permite distinguir esses casos. No laboratório, ambos recebem o mesmo motivo de rejeição; em produção, podem ser tratados separadamente, de acordo com a regra de negócio. Não se deve substituir NULL automaticamente por zero.

Números negativos são rejeitados neste domínio; em outros contextos, valores negativos podem ser legítimos (ajustes, devoluções etc.). Para fontes com números decimais ou representações especiais, regras de validação de inteireza podem exigir verificações adicionais além da simples conversão.

### 3.2. Rastreabilidade e auditoria

A Bronze preserva os registros originais, inclusive inválidos e duplicados. A tabela de rejeitados registra as linhas inválidas com o motivo. Isso permite explicar decisões, investigar problemas e reprocessar com regras corrigidas.

O aluno propôs uma melhoria: registrar explicitamente as duplicatas removidas, mesmo quando sua remoção parecer óbvia. Exemplo de uma tabela de auditoria:

| Lote | Ocorrências na Bronze | Mantidas na Silver | Descartadas | Motivo |
|---|---:|---:|---:|---|
| E005 | 2 | 1 | 1 | Duplicidade equivalente |

Em produção, seria útil acrescentar identificador da execução, data/hora, origem, versão da regra e versão da tabela. Essa é uma proposta de evolução, não uma funcionalidade implementada.

**Decisão da aula:** manter o laboratório original sem acrescentar a tabela de auditoria de duplicatas. O objetivo conceitual foi atingido. As duplicatas permanecem preservadas na Bronze e a quantidade removida é reconciliada ao final.

## 4. Silver: normalizar e classificar (slide 9)

```python
normalizado = (bronze
    .withColumn("unidade", F.initcap(F.trim("unidade_raw")))
    .withColumn("exames", F.expr("try_cast(exames_raw AS INT)"))
    .withColumn(
        "motivo",
        F.when(
            F.col("id_lote").isNull() |
            (F.trim(F.col("id_lote")) == ""),
            "ID ausente"
        )
        .when(
            F.col("unidade").isNull() |
            (F.col("unidade") == ""),
            "Unidade ausente"
        )
        .when(F.col("exames").isNull(), "Quantidade ausente ou inválida")
        .when(F.col("exames") < 0, "Quantidade negativa")
        .otherwise(None)
    )
)
rejeitados = normalizado.filter(F.col("motivo").isNotNull())
validos = normalizado.filter(F.col("motivo").isNull())
```

Trecho equivalente à correção usada pelo aluno, com rótulos capitalizados e acentuados; o notebook no repositório emprega rótulos em minúsculas sem alguns acentos e omite o `otherwise(None)`, cujo efeito neste caso é o mesmo.

- `trim` remove espaços nas extremidades, não necessariamente espaços internos.
- `initcap` coloca a primeira letra de cada palavra em maiúscula e as demais em minúsculas. " norte ", "NORTE" e "Norte" tornam-se "Norte". Nomes oficiais e siglas podem exigir outras regras.
- `F.expr` permite usar uma expressão SQL no PySpark.
- `try_cast(exames_raw AS INT)` converte valores compatíveis para inteiro e devolve NULL em falhas de conversão suportadas. Um número negativo pode ser convertido; sua rejeição ocorre na etapa de validação.
- As colunas unidade_raw e exames_raw permanecem no DataFrame normalizado.
- `F.when` encadeado equivale conceitualmente a CASE WHEN / ELSE: retorna o primeiro motivo aplicável. Para registrar todas as violações simultaneamente, seria necessária outra estratégia.
- `isNotNull()` seleciona rejeitados, porque existe uma justificativa textual; `isNull()` seleciona válidos, porque nenhuma regra foi violada. O aluno inicialmente considerou essa lógica anti-intuitiva e depois a explicou corretamente.

### 4.1. Diagnóstico de erro e correção

Ao executar a etapa Silver na cópia do notebook usada no Free Edition, apareceu uma mensagem do tipo UNRESOLVED_COLUMN.WITH_SUGGESTION, informando que a coluna motivo não podia ser resolvida.

Procedimento:

1. Conferir o esquema com `normalizado.printSchema()`.
2. Confirmar que motivo não existia.
3. Revisar a célula anterior: a linha `# .withColumn("motivo", ...)` estava comentada na cópia em uso.
4. Substituir o espaço reservado pela implementação completa de `withColumn` e `F.when` mostrada acima.
5. Reexecutar a normalização e os filtros de válidos/rejeitados.
6. Executar novamente a Silver.

**Resultado observado:** correção bem-sucedida, confirmada pelo aluno.

O erro foi uma referência a uma coluna ausente, não uma falha do formato Delta. A avaliação preguiçosa do Spark e, conforme o ambiente, a análise diferida do plano podem fazer um erro aparecer apenas quando uma ação é solicitada; isso não significa que todo erro de coluna será sempre adiado até uma ação. DataFrames também são imutáveis: uma transformação deve ter seu resultado atribuído ou encadeado.

Na conferência do GitHub para elaborar este relatório, o notebook versionado já continha a implementação completa da coluna motivo. Não foi necessário alterar o arquivo. Não foi possível determinar por que a cópia executada tinha a linha comentada.

### 4.2. Validade não é unicidade

O aluno identificou uma distinção importante: uma linha pode respeitar individualmente todas as regras de validade e ainda assim ser duplicada em relação a outra.

| Conjunto | Registros | Observação |
|---|---:|---|
| Bronze | 10 | Originais |
| Normalizado | 10 | Transformações de colunas não excluem linhas |
| Rejeitados | 4 | Possuem motivo |
| Válidos | 6 | Motivo nulo, ainda com duplicidade |
| Silver | 5 | Válidos após deduplicação |

A contagem de duplicados excedentes pode ser calculada por `validos.count() - silver.count()`, que retornou 1 após a conferência dos dois conjuntos. O aluno inicialmente consultou o DataFrame errado e obteve uma diferença de 2; corrigiu a seleção e confirmou 6 − 5 = 1.

## 5. Silver: deduplicar, detectar conflitos e persistir (slide 10)

```python
silver = (validos
    .select("id_lote", "unidade", "exames", "fonte")
    .dropDuplicates(["id_lote", "unidade", "exames", "fonte"])
)
conflitos = silver.groupBy("id_lote").count().filter(F.col("count") > 1)
assert conflitos.count() == 0, "IDs conflitantes: investigar antes de gravar"

silver.write.format("delta").mode("overwrite").saveAsTable(SILVER)
rejeitados.write.format("delta").mode("overwrite").saveAsTable(REJEITADOS)
display(spark.table(SILVER))
```

- `select` projeta as quatro colunas relevantes para Silver.
- `dropDuplicates` elimina registros equivalentes nesses atributos, preservando lotes legítimos com IDs diferentes.
- O agrupamento de conflitos verifica se restou mais de uma linha por ID. A condição correta é maior que 1, não maior ou igual a 1.
- `assert` exige zero IDs conflitantes. Se falhar, gera AssertionError e interrompe a célula antes das escritas seguintes. A execução de outras células ou tarefas depende do ambiente/orquestração.
- A escrita Delta usa overwrite nas tabelas de prática. Silver e rejeitados são duas escritas separadas; o assert não cria uma transação atômica entre as tabelas.
- `spark.table(SILVER)` lê a tabela gravada para exibir seu conteúdo.

Exemplo de conflito: E005, Leste, 100 exames versus E005, Leste, 90 exames. A deduplicação por conteúdo não elimina essas duas linhas; a regra de unicidade detecta o conflito. Não se deve escolher uma arbitrariamente.

**Resultado observado:** 5 lotes na Silver, 4 registros rejeitados e processamento concluído sem falha do assert.

## 6. Gold: indicadores de negócio (slide 11)

```python
gold = (spark.table(SILVER)
    .groupBy("unidade")
    .agg(F.sum("exames").alias("total_exames"),
         F.count("*").alias("qtd_lotes"))
)
gold.write.format("delta").mode("overwrite").saveAsTable(GOLD)
display(spark.table(GOLD).orderBy("unidade"))
```

A Gold lê a tabela Silver persistida, agrupa por unidade e produz dois indicadores. `sum` soma as quantidades de exames; `count("*")` conta linhas, que aqui representam lotes válidos e únicos. `alias` nomeia as colunas calculadas.

**Resultados observados:**

| Unidade | Total de exames | Quantidade de lotes |
|---|---:|---:|
| Leste | 100 | 1 |
| Norte | 180 | 3 |
| Sul | 80 | 1 |
| Total | 360 | 5 |

O aluno conferiu manualmente a Silver: Norte tem E001 (120), E003 (30) e E004 (30), totalizando 180 exames e três lotes. Os outros dois lotes correspondem a Leste (100) e Sul (80).

O aluno explicou que a contagem de lotes não equivale à quantidade de exames; a distinção decorre da granularidade da Silver. A ordenação final é apenas para apresentação.

## 7. Reconciliação das três camadas (slide 12)

O slide fornece as métricas esperadas; durante a prática o aluno construiu e executou consultas individuais, sem depender do gabarito.

```python
bronze.count()                  # 10
rejeitados.count()              # 4
validos.count()                 # 6
silver.count()                  # 5
validos.count() - silver.count() # 1
gold.count()                    # 3

display(silver.agg(F.sum("exames")))
display(gold.agg(F.sum("total_exames")))
```

As somas retornaram 360 em ambas as consultas. Não é necessário `groupBy` quando a agregação é global. O aluno também conferiu os três parênteses de abertura/fechamento do comando com display, agg e sum. Inicialmente teve dúvida sobre dois displays na mesma célula; confirmou depois que ambos funcionaram no ambiente.

| Verificação | Resultado confirmado |
|---|---|
| Bronze = rejeitados + válidos | 10 = 4 + 6 |
| Válidos = Silver + duplicados excedentes | 6 = 5 + 1 |
| Bronze = Silver + rejeitados + duplicados excedentes | 10 = 5 + 4 + 1 |
| Quantidade de unidades na Gold | 3 |
| Soma de exames Silver = Gold | 360 = 360 |
| Quantidade de lotes Gold (soma dos valores exibidos) | 5 = 1 + 3 + 1 |

A reconciliação demonstra que os totais e as quantidades esperadas são coerentes. Comparar só totais globais não basta para detectar diferenças que se compensam; em produção devem ser comparados também resultados por unidade, chaves, períodos e versões/snapshots de origem.

O notebook versionado contém uma célula adicional que lê as tabelas persistidas, calcula as contagens e somas e usa asserts para verificar os resultados esperados. Durante a aula foram confirmadas as consultas individuais; não há confirmação de execução dessa célula automatizada específica. Uma evolução seria validar também `sum(qtd_lotes)` contra o número de registros Silver e comparar agregações por unidade com a Gold persistida.

## 8. Reprocessamento, idempotência e versões (slide 13)

**Reprocessamento:** se uma regra de qualidade mudar ou um erro for identificado, a Bronze preservada permite reconstruir a Silver e a Gold. Não é necessário alterar retroativamente os valores originais para corrigir uma transformação.

**Idempotência:** repetir uma operação com a mesma entrada, regras e condições deve produzir o mesmo estado lógico, sem efeitos acumulativos indevidos. No laboratório, repetir a escrita overwrite com os mesmos dados mantém 5 lotes na Silver e 360 exames na Gold. Isso não foi testado por cinco execuções; é uma explicação do comportamento pretendido. Uma nova execução pode criar uma nova versão Delta mesmo que o conteúdo lógico permaneça igual.

**Versionamento:** cada tabela Delta possui histórico próprio de transações. DESCRIBE HISTORY e Time Travel, estudados na Aula 02, permitem investigar alterações e consultar versões anteriores enquanto os arquivos e o histórico necessários estiverem disponíveis.

A Bronze de produção frequentemente recebe dados de maneira incremental; um append repetido sem identificação de arquivos/eventos pode duplicar dados. Overwrite integral é adequado ao pequeno laboratório, mas pode ser inadequado para preservar o histórico de ingestão ou reduzir custo em sistemas reais.

## 9. Desafio prático (slide 14)

### 9.1. Contar rejeições por motivo

O aluno inicialmente pensou em um count geral ou em F.sum. Após distinguir contagem de registros de soma de valores, construiu o agrupamento pela coluna motivo:

```python
rejeitados.groupBy("motivo").count().display()
```

Alternativa de apresentação: `display(rejeitados.groupBy("motivo").count())`.

**Resultado observado:**

| Motivo | Count |
|---|---:|
| Quantidade negativa | 1 |
| Quantidade ausente ou inválida | 2 |
| Unidade ausente | 1 |

A soma das categorias é 4. O rótulo exato pode variar conforme a versão do código.

### 9.2. Identificar unidade com maior total de exames

Como a Gold já está agregada por unidade, não é preciso agrupar novamente.

```python
gold.orderBy("total_exames", ascending=False).limit(1).display()
```

O aluno inicialmente ordenou em ordem crescente (80 a 180), depois aplicou ascending=False dentro dos parênteses do orderBy e limit(1). Resultado confirmado: Norte, 180 exames e 3 lotes.

Outra operação investigada:

```python
gold.agg(F.max("total_exames")).display()
```

Resultado confirmado: 180. O max retorna apenas o valor máximo, enquanto orderBy + limit retorna a linha com seus demais atributos. Em caso de empate, limit(1) pode retornar apenas uma das unidades empatadas; para retornar todas, é necessário comparar com o máximo ou empregar ranking apropriado.

O aluno concluiu que a escolha da operação depende do objetivo. O uso prático reforçou a diferença entre métodos de DataFrame, agregações e funções de coluna.

Os outros itens do desafio registrados no notebook — justificar E003/E004, explicar risco de append repetido e comparar SQL com PySpark — foram abordados conceitualmente em partes da aula ou no material anterior; não foi confirmada a execução de uma consulta SQL de Gold neste encontro.

## 10. Revisão e entrevista técnica (slide 15)

Respostas do aluno, consolidadas e ajustadas para precisão técnica. Todas as seis questões foram discutidas oralmente; aprovação aqui significa revisão didática, não certificação oficial.

### 1. Qual a finalidade de Bronze, Silver e Gold?

**Resposta:** Bronze recebe e preserva os dados brutos; Silver limpa, padroniza, valida e deduplica conforme as regras de negócio; Gold disponibiliza dados orientados ao consumo, como total de vendas por loja ou exames por unidade.

**Complemento:** Gold também pode oferecer dados detalhados, e Bronze facilita auditoria e reprocessamento. Resposta aprovada.

### 2. Por que preservar dados inválidos na Bronze e nas rejeições?

**Resposta:** para rastreabilidade e auditoria. Manter os dados como recebidos, mesmo com formatos incorretos ou campos ausentes, permite reconstruir o processamento e explicar todas as decisões.

**Complemento:** Bronze preserva a entrada; rejeitados documentam a razão específica da exclusão e ajudam na investigação e correção. Resposta aprovada.

### 3. Como distinguir duplicidade de dois lotes legítimos?

**Resposta ajustada:** a chave de negócio identifica o lote, não a unidade. IDs diferentes representam lotes legítimos mesmo quando outros valores coincidem. ID repetido com atributos equivalentes indica duplicata no contexto do laboratório; ID repetido com atributos divergentes indica conflito a investigar.

**Complemento:** a chave precisa ser definida de acordo com a granularidade. No laboratório, é globalmente única; em outros domínios, pode ser composta. Resposta aprovada após o ajuste.

### 4. Qual a diferença entre Delta Lake e arquitetura Medalhão?

**Resposta ajustada:** Delta Lake é uma tecnologia de armazenamento e gerenciamento de tabelas com transações ACID, histórico e versionamento; arquitetura Medalhão é um padrão de organização e refinamento progressivo de dados em Bronze, Silver e Gold.

Cada tabela Delta tem seu próprio histórico. Escrever a Silver não altera a Bronze. Delta Lake não registra automaticamente motivos de rejeição de negócio; essa lógica é implementada pelo pipeline. Pode-se usar Delta sem Medalhão e Medalhão com outros formatos/tecnologias. Resposta aprovada com complementos.

### 5. Como garantir consistência entre Silver e Gold?

**Resposta:** recalcular na Silver as agregações correspondentes e comparar com a Gold, tanto por unidade quanto no total. Dados desagregados e indicadores agregados devem produzir resultados coerentes sob as mesmas regras e o mesmo recorte de dados.

Exemplo: Norte 120 + 30 + 30 = 180; soma global 360. Automatizar os testes e conferir também a quantidade de lotes e as chaves. Resposta aprovada.

### 6. O que é idempotência e como evoluir para produção?

**Resposta:** repetir o processamento com a mesma entrada e condições não deve acumular resultados nem alterar indevidamente o estado final.

Exemplo: repetir overwrite no laboratório mantém os mesmos cinco lotes. Em produção, usar processamento incremental com controle de entrada, MERGE quando adequado, deduplicação determinística, testes, orquestração, logs e monitoramento.

Idempotência não significa manter resultados de teste e produção eternamente iguais; dados novos ou regras alteradas podem legitimamente mudar os resultados. Também não substitui testes de qualidade ou reprodutibilidade de ambiente. Resposta aprovada com complementos.

## 11. Evolução para produção e próximos passos

As seguintes ideias são propostas, não implementações realizadas nesta aula:

- Separar tarefas de ingestão, tratamento e publicação em um pipeline orquestrado, com dependências explícitas.
- Preservar dados de origem e identificadores de execução, arquivos ou eventos; processar incrementos e controlar reexecuções.
- Definir chaves e políticas para conflitos, atrasos, correções e registros duplicados. MERGE precisa de uma chave confiável e de tratamento de múltiplas correspondências na origem.
- Automatizar verificações de esquema, qualidade, unicidade e reconciliação por unidade/período.
- Manter logs de auditoria, razões de rejeição, contagens, versões e alertas.
- Planejar recuperação de falhas parciais, pois cada escrita Delta é uma transação própria; evitar publicar Gold com dados de uma execução inconsistente.
- Documentar código, regras, dados sintéticos e resultados para permitir manutenção por outros profissionais.

A contribuição do aluno sobre auditoria explícita de duplicidades foi registrada como melhoria futura, sem alterar a estrutura do laboratório.

## 12. Evidências e conclusão

A prática confirmou criação e leitura de tabelas Delta, normalização de dados, tratamento de valores inválidos, correção de código PySpark, deduplicação, proteção contra conflitos, agregações e reconciliação. O aluno explicou os comandos linha a linha, resolveu dois desafios práticos, verificou os resultados manualmente e respondeu às seis questões de entrevista.

**Resultado:** 10 registros brutos, 4 rejeitados, 1 duplicata excedente, 5 lotes válidos e únicos, 3 unidades e 360 exames na Silver e na Gold.

O notebook exportado com as saídas reais não foi recebido; o relatório não substitui essa evidência. A versão do notebook no GitHub permanece sem alterações. Os dados são sintéticos e não constituem benchmark de desempenho.

**Próxima etapa:** Aula 05, dando continuidade aos pipelines e ETL, com foco na integração das etapas e na evolução para execução em produção.

## Referências do material

Links já indicados na trilha, não revalidados nesta compilação:

- [Databricks — Arquitetura Medalhão](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [Apache Spark — PySpark DataFrames](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html)
- [Databricks — Limitações da Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
