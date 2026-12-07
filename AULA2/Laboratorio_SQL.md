# Aula 02 — Laboratório Delta Lake

Complemento aos slides e ao relatório existentes. Dados fictícios. Execute em um esquema de prática e em uma tabela nova; não repita as inserções na tabela já utilizada na Aula 03. Cada instrução deve ser executada separadamente em células SQL (ou com `%sql` em um notebook Python).

## Contexto e criação

```sql
SELECT current_catalog(), current_schema();
```

```sql
CREATE TABLE aula02_exames USING DELTA AS
SELECT * FROM VALUES ('Norte', 120), ('Sul', 80)
AS origem(unidade, exames);
```

```sql
SELECT unidade, SUM(exames) AS total
FROM aula02_exames GROUP BY unidade ORDER BY unidade;
```

## Inserção e histórico

```sql
INSERT INTO aula02_exames VALUES ('Norte', 30);
```

```sql
DESCRIBE HISTORY aula02_exames;
```

```sql
SELECT unidade, SUM(exames) AS total
FROM aula02_exames VERSION AS OF 0
GROUP BY unidade ORDER BY unidade;
```

O histórico identifica transações; Time Travel consulta o estado anterior, sem reverter a tabela. A disponibilidade depende da retenção de arquivos e log.

## Continuidade para a Aula 03

Na prática, houve dois INSERTs de 30 exames no Norte. Para reproduzir esse estado **em uma tabela recém-criada**, execute a inserção uma segunda vez. Na Aula 03 foram confirmados quatro registros, 260 exames (Norte 180, Sul 80) e versão 2. Depois, a Aula 03 adicionou Leste 100 e confirmou a versão 3. Não repita os INSERTs no ambiente existente apenas para conferir esses valores.

| Estado | Norte | Sul | Registros | Soma |
|---|---:|---:|---:|---:|
| Criação (referência) | 120 | 80 | 2 | 200 |
| Primeiro INSERT (referência) | 150 | 80 | 3 | 230 |
| Segundo INSERT (validado na Aula 03) | 180 | 80 | 4 | 260 |

## Revisão técnica

- Data Warehouse: organização de dados para análise e relatórios; Data Lake: armazenamento de arquivos variados; Lakehouse: integra armazenamento de lake e recursos de gerenciamento e consulta de tabelas.
- Delta Lake: camada de tabelas baseada em arquivos Parquet e log transacional, com versões e transações ACID. Unity Catalog: governança, catálogo, esquemas e controle de acesso.
- `DESCRIBE HISTORY` mostra operações, versões e métricas; `VERSION AS OF` consulta dados históricos. Leituras não criam versões; escritas confirmadas geram commits na tabela.
- O total do Norte mudou porque novas linhas foram inseridas; `SUM` soma quantidades, não registros.

[Relatório da Aula 02](Databricks_Aula_02.docx) · [Slides](Databricks_Aula_02.pptx) · [Histórico e Time Travel](https://docs.databricks.com/aws/en/delta/history)
