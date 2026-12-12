# Aula 06 — Unity Catalog e governança de dados
Roteiro de 16 slides e notas para explicação oral.

## 01 — Onde estamos
- Aulas 1–5: workspace, Lakehouse, Spark, Medalhão, ETL e Jobs.
- Aula 6: quem pode descobrir, ler, modificar e administrar os dados.
- Aula 7: experimentação A/B.
Nota: um pipeline bem executado não garante acesso adequado.

## 02 — O que é governança?
- Segurança, propriedade, qualidade, descoberta, rastreabilidade e responsabilidades.
- Exemplo: analista vê indicadores; engenharia opera o pipeline.
Nota: qualidade dos dados e autorização são controles distintos.

## 03 — O papel do Unity Catalog
- Unity Catalog: catálogo de metadados e governança dos ativos registrados.
- Glue Crawler: descobre e cataloga estruturas existentes no S3.
Nota: Spark/Auto Loader lê arquivos; criar ou registrar a tabela alimenta o catálogo.
Comparação complementar: Unity Catalog aproxima-se do Glue Data Catalog + Lake Formation. O Crawler agrupa arquivos conforme caminhos, compatibilidade dos esquemas e configuração, sem copiar os dados. Auto Loader descobre arquivos e pode inferir/evoluir o esquema de um fluxo; não cria automaticamente uma tabela por estrutura arbitrária encontrada. O laboratório extra implementa uma estratégia explícita por diretório, não um crawler genérico.

## 04 — Hierarquia
- Metastore → catálogo → esquema → objeto.
- Exemplo: laboratorio.gold.indicadores.
- Nome completo de uma tabela: catalog.schema.table.
Nota: o catálogo e o esquema correntes resolvem nomes não qualificados.

## 05 — Objetos
- Tabela: dados persistentes.
- View: consulta nomeada; não é necessariamente materializada.
- Volume: acesso governado a arquivos não tabulares.
Nota: use volumes para arquivos de entrada quando disponíveis e apropriados.

## 06 — Tabelas gerenciadas e externas
- Gerenciada: plataforma administra metadados e ciclo de vida do armazenamento.
- Externa: dados em localização externa, ciclo de vida controlado separadamente.
Nota: excluir uma tabela externa geralmente remove metadados, não os arquivos de origem; não experimente com dados reais.

## 07 — Descoberta e documentação
- Catalog Explorer, SHOW TABLES, DESCRIBE TABLE.
- Comentários e proprietários.
- Information schema: metadados filtrados por permissões.
Nota: documentar uma coluna não impede seu acesso.

## 08 — Identidades e privilégios
- Usuários, grupos e service principals.
- USE CATALOG + USE SCHEMA + SELECT para leitura de tabela.
- MODIFY para escrita, conforme demais requisitos.
Nota: permissões podem ser herdadas; propriedade não é sinônimo de SELECT isolado.

## 09 — Menor privilégio
- Engenharia: acesso necessário para transformação.
- Analista: leitura da Gold ou view publicada.
- Consumidor sem necessidade de Bronze: não conceder acesso.
Nota: a política é conceitual no laboratório; não criar usuários nem conceder acesso indiscriminado.

## 10 — Views e minimização
- Expor unidade, total de exames e quantidade de lotes.
- Omitir identificador do lote e custo.
Nota: view não protege a tabela base se ela também estiver acessível ao consumidor.

## 11 — Exemplo SQL de autorização
Exemplo ilustrativo, não executar com nomes fictícios:
```sql
GRANT USE CATALOG ON CATALOG laboratorio TO `analistas`;
GRANT USE SCHEMA ON SCHEMA laboratorio.gold TO `analistas`;
GRANT SELECT ON VIEW laboratorio.gold.indicadores TO `analistas`;
```
Nota: verificar a existência do grupo, propriedade e permissões de quem concede. REVOKE remove concessão específica, mas outras concessões e heranças podem manter acesso.

## 12 — Linhagem (lineage)
- Relação entre origem, transformação e destino.
- Exemplo: Bronze → Silver → Gold → view.
Nota: observar Catalog Explorer; captura e visibilidade dependem da operação, permissões e suporte.

## 13 — Histórico Delta versus auditoria
- DESCRIBE HISTORY: operações sobre a tabela e versões.
- Linhagem: dependências entre ativos.
- Auditoria: eventos de acesso e ações administrativas, conforme disponibilidade.
Nota: histórico Delta não registra todas as leituras.

## 14 — Laboratório
- Identificar catálogo e esquema.
- Criar tabela fictícia e view agregada.
- Inspecionar metadados, privilégios e histórico.
- Validar 5 lotes, 3 unidades, 365 exames.
Nota: Extra: ler CSVs de dois grupos; conferir o catálogo antes e depois de gravar.
- [Notebook complementar: descoberta e registro](Databricks_Aula_06_Lab_Extra.py).

## 15 — Governança em produção
- Identidade de execução do Job; separar autoria e execução.
- Permissões mínimas, grupos, dados sensíveis, revisão periódica.
- Rastreabilidade, alertas, qualidade e documentação.
Nota: não confundir experiência didática com implantação em produção.

## 16 — Simulação de entrevista
1. Qual a diferença entre Lakehouse, Delta Lake e Unity Catalog?
2. Como você organizaria Bronze, Silver e Gold e seus acessos?
3. Qual a diferença entre tabela externa e gerenciada?
4. Como investigaria um erro de acesso ao SELECT?
5. Qual a diferença entre linhagem, Time Travel e auditoria?
6. Como evitaria duplicatas ao reprocessar um lote?
7. Quando usar Spark em vez de Pandas?
8. Como monitoraria falhas em um Job incremental?
Nota: primeiro responder oralmente; depois discutir pontos fortes e lacunas. Registrar no relatório após execução.
