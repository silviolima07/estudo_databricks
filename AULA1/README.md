# Aula 01 — Fundamentos do Databricks

Material complementar aos [slides](Databricks_Aula_01.pptx). Cenário inteiramente fictício.

## Laboratório reproduzível

Em um notebook Python do Databricks, execute:

```python
dados = [("Norte", 120), ("Sul", 80)]
df = spark.createDataFrame(dados, ["unidade", "exames"])
display(df)
df.groupBy("unidade").sum("exames").show()
```

Resultado de referência: Norte 120, Sul 80. Para testar a agregação, acrescente `("Norte", 30)` à lista e recrie o DataFrame. Resultado esperado: Norte 150 e Sul 80. A ordem das linhas não é garantida sem ordenação explícita. Este roteiro foi reconstruído dos slides; não é uma exportação do notebook executado.

## Perguntas e respostas revisadas

Conteúdo recuperado do arquivo original `AULA2/perguntas.txt`, que se refere à Aula 01. O original foi preservado.

Databricks — Aula 01

Fundamentos: perguntas e respostas revisadas

1. O que é o Databricks?

O Databricks é uma plataforma de dados e inteligência artificial em nuvem, baseada na arquitetura Lakehouse, 
que integra Engenharia de Dados, Business Intelligence, Ciência de Dados e Machine Learning em um único ambiente.

Utiliza tecnologias como:

- Delta Lake: confiabilidade, controle de transações e versionamento das tabelas.
- Apache Spark: processamento distribuído de dados.
- Unity Catalog: catalogação, governança, controle de acesso e rastreabilidade.
- MLflow: gerenciamento de experimentos e modelos de Machine Learning.

A plataforma pode operar sobre a infraestrutura da AWS, do Azure ou do Google Cloud.

2. Qual é a diferença entre Notebook e Compute?

O Notebook é um ambiente interativo onde escrevemos códigos, documentamos análises e visualizamos os resultados do processamento.

O Compute é o conjunto de recursos computacionais, como processadores e memória, responsável por executar esses códigos. 
Pode utilizar diversas máquinas trabalhando em paralelo.

Analogia com a AWS:

- Notebook: Jupyter Notebook no SageMaker.
- Compute: instâncias EC2 ou clusters do Amazon EMR.
- Serverless Compute: infraestrutura gerenciada automaticamente, semelhante ao modelo de execução do AWS Glue.

3. Databricks e Apache Spark são a mesma coisa?

Não. O Databricks é uma plataforma integrada de dados e inteligência artificial, enquanto o Apache Spark é um mecanismo de processamento distribuído de dados.

O Spark permite dividir grandes volumes de dados em partições e distribuir tarefas entre diferentes recursos computacionais, possibilitando operações em paralelo.

O Spark não é uma linguagem de programação. Podemos interagir com ele utilizando Python, SQL, Scala ou R. A interface do Spark para Python é denominada PySpark.

Analogia com a AWS: o Apache Spark também pode ser utilizado no Amazon EMR e no AWS Glue.

4. O que o exercício de agrupamento dos exames por unidade demonstrou?

O exercício demonstrou como utilizar um DataFrame do Spark para manipular e agregar dados, agrupando registros por unidade e calculando a quantidade total de exames.

Embora o exercício utilize poucos registros, a mesma lógica pode ser aplicada a grandes volumes de dados, aproveitando a capacidade de processamento distribuído do Spark.

Exemplo:

Unidade| Exames
Norte| 120
Sul| 80
Norte| 30

Resultado após o agrupamento:

Unidade| Total de exames
Norte| 150
Sul| 80

O exercício demonstra a operação de agregação, mas não comprova ganhos de desempenho, devido ao pequeno volume de dados.

---

Resumo para memorização

Componente| Finalidade
Databricks| Plataforma de dados e IA
Lakehouse| Arquitetura integrada de dados
Data Lake| Armazenamento de dados
Delta Lake| Confiabilidade e versionamento das tabelas
Apache Spark| Processamento distribuído
Unity Catalog| Catalogação e governança
Workspace| Organização do ambiente de trabalho
Notebook| Desenvolvimento e execução interativa de código
Compute| Recursos computacionais
MLflow| Gerenciamento de experimentos e modelos

Próxima aula: Data Warehouse, Data Lake, Lakehouse e Delta Lake.

## Referências
- [Databricks Free Edition](https://docs.databricks.com/aws/pt/getting-started/free-edition)
- [Lakehouse](https://docs.databricks.com/aws/pt/lakehouse/)
