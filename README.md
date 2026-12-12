# Estudo Databricks

Portfólio de estudo prático de engenharia e ciência de dados com Databricks, Apache Spark, PySpark, SQL e Delta Lake. A trilha usa uma rede de laboratórios fictícia e, na Aula 07, uma campanha sintética de aquisição de clientes para conectar conceitos de armazenamento, processamento, indicadores e preparação para entrevistas técnicas.

## Trilha de estudos

| Aula | Tema | Materiais |
|---|---|---|
| 01 | Fundamentos: workspace, notebook, compute e DataFrame | [Pasta](AULA1/) · [Resumo, laboratório e revisão](AULA1/README.md) · [Slides](AULA1/Databricks_Aula_01.pptx) |
| 02 | Lakehouse, Delta Lake, SQL e Time Travel | [Pasta](AULA2/) · [Slides](AULA2/Databricks_Aula_02.pptx) · [Relatório](AULA2/Databricks_Aula_02.docx) · [Laboratório SQL](AULA2/Laboratorio_SQL.md) |
| 03 | Spark, PySpark, agregações, joins, partições, shuffle e lazy evaluation | [Pasta](AULA3/) · [Guia](AULA3/README.md) · [Slides](AULA3/Databricks_Aula_03.pptx) · [Notebook](AULA3/Databricks_Aula_03_Lab.py) · [Relatório completo](AULA3/Relatorio_Aula_03_Databricks.md) |
| 04 | Arquitetura Medalhão (Bronze, Silver e Gold) | [Guia e materiais](AULA4/README.md) · [Slides](AULA4/Databricks_Aula_04.pptx) · [Notebook](AULA4/Databricks_Aula_04_Lab.py) · [Relatório completo](AULA4/Relatorio_Aula_04_Databricks.md) — prática concluída |
| 05 | Pipelines, ETL/ELT, ingestão incremental e orquestração | [Guia e materiais](AULA5/README.md) · [Slides](AULA5/Databricks_Aula_05.pptx) · [Relatório completo](AULA5/Relatorio_Aula_05_Databricks.md) — prática concluída |
| 06 | Unity Catalog, governança de dados e simulação de entrevista técnica | [Guia](AULA6/README.md) · [PowerPoint](AULA6/Databricks_Aula_06.pptx) · [Roteiro de slides](AULA6/Slides_Aula_06.md) · [Notebook](AULA6/Databricks_Aula_06_Lab.py) — prática pendente |
| 07 | Experimentação e testes A/B com Databricks | [Guia](AULA7/README.md) · [Roteiro de slides](AULA7/Slides_Aula_07.md) · [Notebook](AULA7/Databricks_Aula_07_Lab.py) — prática pendente |

## Evidências de aprendizagem

- Criação de DataFrames e agregação de exames por unidade.
- Persistência em tabela Delta e consultas SQL.
- Controle de versões com `DESCRIBE HISTORY`, verificação do formato com `DESCRIBE DETAIL` e consultas Time Travel.
- Transformações e ações com PySpark; indicadores com join e colunas derivadas; interpretação de planos físicos de execução.
- Revisão oral de conceitos e critérios de escolha entre Spark e Pandas: volume e memória, complexidade, escalabilidade e conhecimento da equipe.

Na prática de 07/12/2026, a Aula 03 validou quatro registros e 260 exames, a unidade Sul abaixo da meta em 20 exames e a mudança da versão Delta 2 para 3 após uma inserção. Consulte o relatório para detalhes e distinção entre saídas observadas e esperadas.

Na prática de 10/12/2026, a Aula 04 confirmou 10 registros Bronze, 4 rejeitados, 1 duplicata excedente, 5 lotes Silver e 3 unidades Gold, com 360 exames reconciliados. Foram discutidas seis questões de entrevista e a correção de uma coluna ausente na cópia executada. Consulte o relatório da Aula 04 para detalhes.

## Como utilizar o material

1. Acesse [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Leia os slides e as notas de cada aula.
3. Reproduza os exemplos em um catálogo e esquema de prática, respeitando a sequência. Use uma tabela nova para repetir exercícios de escrita.
4. Consulte os relatórios e responda às questões técnicas com suas próprias palavras.

Todos os dados são fictícios. O repositório documenta estudos e não representa uma arquitetura ou sistema de uma empresa real. Resultados de laboratórios são didáticos, não benchmarks de desempenho. Não inclua credenciais nem informações sensíveis.
