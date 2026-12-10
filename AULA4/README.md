# Aula 04 — Arquitetura Medalhão

**Status: prática realizada em 10/12/2026; reconciliação e seis questões de entrevista concluídas.** Estudo aplicado com dados sintéticos de exames, em continuidade à Aula 03. Nenhuma tabela anterior será modificada pelo notebook.

## Materiais
- [PowerPoint com 16 slides](Databricks_Aula_04.pptx)
- [Notebook Python (formato Databricks source)](Databricks_Aula_04_Lab.py)
- [Relatório completo da prática](Relatorio_Aula_04_Databricks.md) — discussões, correção, resultados e revisão técnica.
- [Guia docente e respostas orientativas](Guia_Aula_04.md) — não consulte o gabarito antes do desafio.

## Laboratórios
1. Preparar ambiente e dados fictícios.
2. Persistir Bronze (dados brutos).
3. Normalizar e identificar rejeições.
4. Deduplicar por chave/conteúdo e persistir Silver e rejeições.
5. Agregar e persistir Gold.
6. Validar contagens e reconciliação.

## Como executar
Importe o `.py` como notebook no Databricks, escolha compute e um esquema de prática. Confira os quatro nomes `aula04_*`: o notebook usa `overwrite` apenas nessas tabelas e substitui seu conteúdo. Use nomes novos se houver dados a preservar. Execute células em sequência. Nenhuma escrita em `aula02_exames`. Os dados de origem são intencionalmente sintéticos, não provenientes de pacientes. A edição gratuita usa compute serverless com cotas; não é necessário criar infraestrutura própria neste exercício.

## Resultados confirmados durante a prática

| Camada / indicador | Quantidade |
|---|---:|
| Bronze | 10 registros |
| Rejeitados | 4 registros |
| Duplicados excedentes | 1 registro |
| Silver | 5 lotes |
| Gold | 3 unidades |
| Soma Silver e Gold | 360 exames |

| Unidade | Exames | Lotes |
|---|---:|---:|
| Leste | 100 | 1 |
| Norte | 180 | 3 |
| Sul | 80 | 1 |

Resultados relatados pelo aluno durante a execução; o notebook exportado com as saídas não foi recebido. Consulte o relatório para detalhes sobre a correção da coluna motivo na cópia executada e as verificações realizadas.

A contagem de registros não equivale à soma de exames. O exercício demonstra arquitetura e qualidade, não mede desempenho e não implementa ingestão incremental ou streaming.

## Referências oficiais
- [Arquitetura Medalhão](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [Limitações Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [PySpark DataFrames](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html)
