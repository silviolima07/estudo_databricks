# Aula 05 — Pipelines e ETL no Databricks

**Status: prática concluída em 11/12/2026.** Consulte o [relatório completo](Relatorio_Aula_05_Databricks.md) para os resultados relatados durante a execução manual e orquestrada. Continuação da Aula 04, com dados fictícios e tabelas independentes.

## Materiais

- [PowerPoint — 16 slides](Databricks_Aula_05.pptx)
- [Guia com notas de cada slide e revisão](Guia_Aula_05.md)
- [00 — Preparação/reset](00_Preparacao.py)
- [01 — Ingestão incremental](01_Ingestao.py)
- [02 — Silver e rejeitados](02_Silver.py)
- [03 — Gold e validação](03_Gold.py)

## Objetivo

Distinguir ETL e ELT, carga completa e incremental, eventos de ingestão e chaves de negócio; executar MERGE, selecionar a última versão válida, reconstruir indicadores, testar idempotência e compreender dependências de um Lakeflow Job.

## Prática

1. Importe os quatro arquivos Python como notebooks no Databricks Free Edition.
2. Confira catálogo e esquema. Use um esquema exclusivo de prática e os mesmos nomes em todos os notebooks.
3. **Execute 00 uma única vez** para inicializar as quatro tabelas `aula05_*`. Ele substitui somente essas tabelas, mas apaga seu conteúdo anterior. Não execute no Job regular.
4. Execute 01 (batch=1), 02 e 03 (batch=1), nessa ordem. Observe contagens e resultados.
5. Execute 01 (batch=2), 02 e 03 (batch=2).
6. Repita o passo 5 sem executar 00. Confirme que a Bronze não recebe novos eventos e os indicadores não mudam.
7. Se disponível, crie um Lakeflow Job com três tarefas notebook e dependências 01 → 02 → 03. Configure o parâmetro de tarefa `batch` em 01 e 03. Pode usar o mesmo parâmetro de Job encaminhado a ambas, se a interface oferecer essa opção. Execute sequencialmente, sem concorrência. Na Free Edition, os recursos serverless estão sujeitos a cotas. Se não for possível criar o Job, a execução manual é suficiente para a prática.

## Resultados esperados e validados durante a prática

| Execução | Bronze | Rejeitados | Silver | Unidades Gold | Exames |
|---|---:|---:|---:|---:|---:|
| Lote 1 | 3 | 0 | 3 | 2 | 230 |
| Lote 2 | 7 | 1 | 5 | 3 | 365 |
| Repetição lote 2 | 7 | 1 | 5 | 3 | 365 |

Após lote 2: Norte 185 (3 lotes), Sul 80 (1), Leste 100 (1). E001 é corrigido de 120 para 125; E006 é rejeitado por quantidade negativa; o evento repetido de E005 é deduplicado antes da ingestão. Um evento válido de versão anterior é superado, mas continua na Bronze. A Silver mantém a última versão válida. As contagens esperadas dependem da sequência acima.

A Bronze é incremental; a Silver e Gold são reconstruídas integralmente. O exercício não implementa CDC, streaming, incrementalidade ponta a ponta, transação atômica entre tabelas ou controle de concorrência. As consultas e scripts foram executados no Databricks durante a aula. Consulte o relatório para evidências relatadas, correções e limitações.

## Referências oficiais

- [MERGE](https://docs.databricks.com/aws/en/delta/merge)
- [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/)
- [Limitações da Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
