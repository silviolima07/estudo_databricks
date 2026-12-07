# Aula 03 — Apache Spark e PySpark

Terceira aula da trilha de seis aulas de estudo aplicado de Databricks. Continuidade do laboratório de exames fictícios das aulas anteriores. Não representa dados ou sistemas internos de qualquer empresa.

## Objetivos
- Entender Spark, PySpark, DataFrame, partições, execução distribuída e lazy evaluation.
- Ler a tabela Delta `aula02_exames` (colunas `unidade`, `exames`).
- Reproduzir agregações SQL com PySpark, criar indicadores com join e interpretar o plano de execução.

## Materiais
- `Databricks_Aula_03.pptx`: slides com notas de apresentação e referências.
- `Databricks_Aula_03_Lab.py`: notebook no formato Databricks source, importável no workspace.

## Como executar
1. Abra o Databricks e importe o arquivo Python como notebook (ou copie as células para um notebook Python).
2. Selecione a computação disponível e o catálogo/esquema da aula 02. Ajuste `TABELA` se necessário.
3. Execute as células em ordem. Se a tabela não existir, o notebook usa dados fictícios em memória.
4. Resolva o desafio final e registre as saídas reais. Nenhuma célula altera a tabela da aula 02.

## Resultados de referência (não executados)
Com as quatro linhas do exemplo após dois INSERTs de 30 no Norte:

| Unidade | Total | Meta fictícia | Saldo |
| --- | ---: | ---: | ---: |
| Norte | 180 | 160 | +20 |
| Sul | 80 | 100 | -20 |

Total de registros: 4. Soma geral: 260. Se a tabela original mudou, os valores serão diferentes.

## Perguntas para entrevista
1. Qual a diferença entre Spark, PySpark e Delta Lake?
2. O que é um DataFrame?
3. O que são partições e shuffle?
4. O que é lazy evaluation?
5. Por que count e sum têm resultados diferentes?
6. Quando escolher Spark em vez de Pandas?

## Registro da prática (preencher após a aula)
- Data de execução:
- Origem efetivamente usada:
- Resultados observados:
- Dúvidas e esclarecimentos:
- Respostas revisadas:
- Evidências (notebook exportado ou capturas sem dados sensíveis):

## Referências
- [Databricks — PySpark basics](https://docs.databricks.com/aws/en/pyspark/basics)
- [Databricks — Tutorial de DataFrames](https://docs.databricks.com/aws/en/getting-started/dataframes)
- [Apache Spark — DataFrame quickstart](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html)

**Status:** material preparado; execução no workspace do aluno e avaliação oral pendentes.
