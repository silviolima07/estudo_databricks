# Aula 03 — Apache Spark e PySpark

Terceira aula da trilha de estudo aplicado de Databricks. Continuidade do laboratório de exames fictícios. Nenhum dado representa pacientes ou sistemas reais de empresas.

## Materiais
- [Slides com notas](Databricks_Aula_03.pptx)
- [Notebook no formato Databricks source](Databricks_Aula_03_Lab.py)
- [Relatório completo da prática e revisão técnica](Relatorio_Aula_03_Databricks.md)

## Prática de 07/12/2026

Seis laboratórios e desafio prático concluídos, com revisão oral das seis perguntas técnicas. Resultados informados pelo aluno durante a sessão:

| Unidade | Total | Meta fictícia | Saldo |
|---|---:|---:|---:|
| Norte | 180 | 160 | +20 |
| Sul | 80 | 100 | -20 |

Antes do teste adicional: quatro registros, 260 exames, tabela Delta na versão 2. Após a inserção de Leste com 100 exames, a versão 3 foi confirmada no histórico. Cinco registros e 360 exames são os totais esperados após essa inserção; não foram recontados na conversa. A comparação com `EXCEPT ALL` foi discutida, mas sua saída não foi confirmada explicitamente.

## Reprodução
Importe o script Python em um notebook Databricks e execute suas células em ordem. Se a tabela não existir, o script utiliza dados fictícios alternativos. Para reproduzir exatamente os resultados anteriores à inserção de Leste, consulte a versão 2 enquanto disponível ou recrie os dados em uma tabela de teste independente. Não repita inserções na tabela original por engano. O script original não grava na tabela; a inserção adicional foi feita separadamente durante a aula.

## Próximo módulo
Arquitetura Medalhão: Bronze, Silver e Gold.

## Referências
- [PySpark basics](https://docs.databricks.com/aws/en/pyspark/basics)
- [DataFrames](https://docs.databricks.com/aws/en/getting-started/dataframes)
- [Apache Spark — DataFrame quickstart](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html)
