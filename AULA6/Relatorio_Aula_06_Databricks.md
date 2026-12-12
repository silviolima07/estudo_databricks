# Relatório da Aula 06 — Unity Catalog e governança de dados

**Data:** 12/12/2026  
**Ambiente:** Databricks Free Edition, catálogo Unity Catalog, dados fictícios de uma rede de laboratórios.  
**Situação:** discussão dos 16 slides e simulação oral de entrevista concluídas. Labs 1–7 e laboratório complementar concluídos em 12/12/2026, conforme relato do aluno.

Este relatório consolida a discussão, exemplos, dúvidas, correções conceituais e resultados relatados pelo aluno. Não constitui transcrição literal nem comprovação independente dos logs do workspace. Os exemplos de produção são propostas, não experiência corporativa declarada.

## 1. Contexto e objetivos (slides 1–2)

As aulas anteriores abordaram workspace, Lakehouse, Spark, Delta Lake, arquitetura Medalhão, pipelines ETL e Jobs. A aula 06 acrescenta a governança: quem pode descobrir, consultar, modificar e administrar dados; propriedade, metadados, segurança, qualidade, responsabilidades e rastreabilidade.

Um pipeline que executa corretamente não garante dados corretos nem acesso adequado. Exemplo: um analista pode precisar dos indicadores de exames, sem precisar dos identificadores ou custos individuais. A qualidade e a autorização são controles complementares.

## 2. Unity Catalog e comparação com AWS (slide 3)

Unity Catalog é a camada de catálogo e governança dos ativos registrados. Lakehouse é a arquitetura que combina flexibilidade de Data Lake com recursos de confiabilidade e gerenciamento de Data Warehouse. Delta Lake é uma tecnologia de armazenamento tabular transacional, com log de transações, ACID, versões e Time Travel.

O aluno relacionou a descoberta de dados ao AWS Glue Crawler, a partir de sua experiência anterior com AWS:

| Recurso | Função |
|---|---|
| Glue Crawler | Descobrir arquivos e estruturas em fontes configuradas, inferir esquemas e registrar metadados no Glue Data Catalog |
| Glue Data Catalog | Armazenar metadados; não exige copiar os arquivos do S3 |
| Lake Formation | Governança de acesso aos dados, integrado ao catálogo |
| Athena | Consultar dados utilizando os metadados do catálogo |
| Glue Job | Executar processamento/ETL |
| Unity Catalog | Catalogar e governar ativos, permissões, propriedade e linhagem |
| Spark / Auto Loader | Ler dados; Auto Loader descobre arquivos novos e pode inferir/evoluir esquemas em fluxos configurados |

Um Crawler pode encontrar muitos arquivos, agrupando-os conforme configuração, caminhos e compatibilidade de esquemas. Cinquenta CSVs da mesma estrutura podem constituir uma tabela; estruturas distintas podem representar datasets diferentes. Ler arquivos com Spark não cria automaticamente uma tabela permanente no catálogo. O registro exige uma operação apropriada, como CREATE TABLE ou saveAsTable. Auto Loader não é equivalente a um crawler genérico que cria uma tabela por qualquer estrutura descoberta.

A dúvida motivou a criação de um laboratório complementar e a atualização dos slides 3 e 14. A comparação é funcional, não equivalência exata entre produtos.

## 3. Hierarquia e objetos (slides 4–5)

Metastore → catálogo → esquema → objeto. Exemplo: `workspace.default.aula06_lotes`. A qualificação de três níveis torna explícito onde o objeto está registrado. Nomes não qualificados dependem do contexto corrente.

- Tabela: dados tabulares persistentes.
- View: consulta nomeada; a view comum não armazena independentemente o resultado.
- Volume: acesso governado a arquivos, como CSV, JSON, Parquet, imagens ou documentos. Não equivale a uma tabela; aproxima-se conceitualmente de um espaço de armazenamento de arquivos com governança.

O workspace organiza notebooks e outros artefatos; não deve ser confundido com o local físico onde os dados da tabela são armazenados.

## 4. Tabelas gerenciadas e externas (slide 6)

| Aspecto | Gerenciada | Externa |
|---|---|---|
| Metadados e acesso pelo UC | Governados | Governados |
| Localização e ciclo de vida dos arquivos | Administrados pela plataforma | Definidos e administrados separadamente |
| DROP TABLE | Remove o registro e encaminha os dados para exclusão conforme regras de retenção/recuperação aplicáveis | Remove o registro; preserva os arquivos de origem |
| Pode usar Delta? | Sim | Sim |

O aluno inicialmente associou tabela gerenciada a Delta, externa a não Delta, e inverteu os efeitos do DROP. Após discussão, corrigiu ambos. O formato e o tipo de gerenciamento são dimensões independentes. Uma tabela externa pode usar Delta e ter versionamento; não precisa estar em outro serviço de armazenamento. O exemplo AWS é um conjunto de arquivos no S3 registrado como tabela externa: excluir o registro não apaga os arquivos.

Não foi feito teste destrutivo. No laboratório, DESCRIBE TABLE EXTENDED mostrou o tipo Managed; DESCRIBE DETAIL mostrou o formato Delta. O campo de localização apareceu vazio nas saídas observadas; não foi possível confirmar o motivo.

## 5. Descoberta e documentação (slide 7)

Catalog Explorer, SHOW TABLES, DESCRIBE TABLE EXTENDED e DESCRIBE DETAIL permitem inspecionar objetos, comentários, colunas, tipo e formato. Information schema fornece metadados conforme a visibilidade do usuário. Documentar colunas, donos e finalidades não substitui controles de acesso.

O aluno sugeriu adicionar mensagens print antes de cada display para identificar as saídas dos comandos e uma mensagem explícita após a validação. Os prints foram adicionados no notebook local do aluno durante a prática; os arquivos originais do repositório não foram alterados por este relatório.

## 6. Identidades, privilégios e acesso mínimo (slides 8–9)

Usuários, grupos e service principals são identidades/principais aos quais podem ser concedidos privilégios. Para leitura de uma tabela via Unity Catalog, em geral são necessários USE CATALOG, USE SCHEMA e SELECT, diretamente ou por herança aplicável. MODIFY permite operações de escrita conforme os demais requisitos. Propriedade, permissões de grupos e acesso efetivo precisam ser considerados.

Exemplo conceitual de distribuição de acesso:

| Perfil | Acesso conforme necessidade |
|---|---|
| Engenharia de dados | Leitura e escrita nos objetos necessários ao pipeline Bronze/Silver/Gold |
| Ciência de dados | Frequentemente Silver e Gold; Bronze quando exigido e autorizado |
| Análise de dados | Gold ou views publicadas, geralmente leitura |
| Gestores | Indicadores/views/dashboards necessários |
| Identidades de serviço | Apenas operações e recursos necessários ao Job |

As camadas não determinam automaticamente os privilégios. A política depende da função, sensibilidade e regras de negócio. Gold pode conter dados de consumo não agregados, além de indicadores.

## 7. Views, minimização e autorização (slides 10–11)

A view de indicadores expõe unidade, quantidade de lotes e total de exames, omitindo identificadores individuais e custo simulado. Isso reduz a exposição para quem consulta somente a view. Não garante isolamento se o mesmo usuário também tiver acesso à tabela base.

Exemplo ilustrativo (não executado):

```sql
GRANT USE CATALOG ON CATALOG laboratorio TO `analistas`;
GRANT USE SCHEMA ON SCHEMA laboratorio.gold TO `analistas`;
GRANT SELECT ON VIEW laboratorio.gold.indicadores TO `analistas`;
```

Verificar grupos existentes, autoridade de quem concede e heranças. REVOKE retira uma concessão específica, mas outra concessão ou grupo pode continuar permitindo o acesso. Para investigar SELECT negado: mensagem de erro, identidade com current_user(), objeto qualificado, SHOW GRANTS sobre catálogo/esquema/objeto e privilégios herdados. A visibilidade dos grants depende de quem consulta.

## 8. Linhagem, histórico Delta, Time Travel e auditoria (slides 12–13)

| Recurso | Pergunta que responde |
|---|---|
| Linhagem | De onde vieram os dados, que ativos/processos os utilizaram e o que depende deles? |
| DESCRIBE HISTORY | Quais operações registradas alteraram a tabela Delta e quais versões foram produzidas? |
| Time Travel | Como estavam os dados em uma versão anterior ainda disponível? |
| Auditoria | Quem realizou determinada ação, quando e sobre qual recurso, conforme eventos registrados? |
| Permissões | Quem está autorizado a realizar determinada operação? |
| Logs e validações | O que ocorreu na execução e os resultados estão corretos? |

Uma leitura SELECT não cria, por si só, uma nova versão Delta. O histórico pode incluir operações de metadados e manutenção, não apenas alterações de valores. Time Travel depende da retenção dos arquivos e logs necessários. Auditoria não equivale à lista de usuários autorizados; registra eventos efetivos quando capturados. Analogia: AWS CloudTrail para auditoria de atividades, conforme configuração e cobertura.

A linhagem é um grafo de dependências capturadas, não necessariamente um histórico cronológico completo de todos os SELECTs, nem prova de que um pipeline terminou corretamente. O aluno sintetizou sua utilidade: **a linhagem indica onde procurar; logs e validações ajudam a descobrir o que ocorreu e por quê.** Se Gold apresenta indicador incorreto, rastrear Silver e Bronze e investigar os processos correspondentes.

## 9. Laboratório principal (slide 14)

Notebook: [Databricks_Aula_06_Lab.py](Databricks_Aula_06_Lab.py). Os resultados abaixo são observações relatadas pelo aluno em voz, não saídas coletadas diretamente do workspace.

### Lab 1 — Contexto

Consulta a current_catalog(), current_schema(), current_user(). Resultado relatado: catálogo workspace, esquema default, identidade do próprio usuário. Não registrar e-mail ou identificadores pessoais no relatório.

### Lab 2 — Tabela Delta gerenciada

Criada a tabela `workspace.default.aula06_lotes`, com comentário e cinco registros fictícios.

| Lote | Unidade | Exames | Custo simulado |
|---|---|---:|---:|
| E001 | Norte | 125 | 250,00 |
| E002 | Norte | 40 | 80,00 |
| E003 | Sul | 80 | 160,00 |
| E004 | Norte | 20 | 40,00 |
| E005 | Leste | 100 | 200,00 |

O aluno confirmou cinco linhas e a validação com assert, acrescentando um print de sucesso. Discutiu-se a comparação de conjuntos: set ignora ordem e elimina repetições; verificar também len(actual) evita aceitar duplicidades que seriam ocultadas pela conversão em conjunto.

### Lab 3 — Metadados

SHOW TABLES encontrou aula06_lotes em default. DESCRIBE TABLE EXTENDED mostrou colunas e tipo Managed. DESCRIBE DETAIL mostrou formato Delta, nome, descrição e identificador. Localização apareceu vazia; causa não confirmada. Foram acrescentados prints para identificar cada saída.

### Lab 4 — View de indicadores

Criada `aula06_indicadores` com GROUP BY unidade, COUNT(*) e SUM(exames). O aluno confirmou três linhas e as colunas unidade, lotes, total_exames, sem identificadores/custos individuais.

| Unidade | Lotes esperados | Exames esperados |
|---|---:|---:|
| Norte | 3 | 185 |
| Sul | 1 | 80 |
| Leste | 1 | 100 |
| Total | 5 | 365 |

Os totais foram reconciliados na validação final do Lab 7, conforme confirmação do aluno.

### Lab 5 — Inspeção de privilégios

SHOW GRANTS ON SCHEMA, TABLE e VIEW. No esquema apareceu um principal com nome iniciado por _workspace_users, aparentemente grupo do workspace, e privilégios CREATE MODEL, CREATE MATERIALIZED VIEW, CREATE TABLE, CREATE VOLUME, CREATE FUNCTION e USE SCHEMA. Não foi confirmada a natureza do identificador numérico no nome. As saídas da tabela e da view tiveram zero linhas, o que não prova ausência de acesso efetivo: propriedade, heranças e visibilidade dos grants devem ser consideradas.

Não houve concessão real de privilégios nem teste de restrição usando um segundo usuário.

### Lab 6 — Histórico e linhagem

DESCRIBE HISTORY mostrou versão 0, timestamp, identidade e operação CREATE TABLE AS SELECT. Consultas posteriores não criaram novas versões. No Catalog Explorer, o aluno observou a view aula06_indicadores e o notebook no grafo de linhagem; explorou a representação visual, os produtores, a tabela com quatro colunas e a dependência downstream da view. O notebook apareceu upstream e downstream; a relação upstream é compatível com a criação da tabela, mas a causa exata de cada evento não foi verificada independentemente.

### Lab 7 — Validação final e entrevista

A revisão oral de oito perguntas foi concluída. O aluno confirmou a execução da célula final e a mensagem “Validação OK: 5 lotes, 3 unidades, 365 exames”.

### Laboratório complementar — descoberta e registro de arquivos

Notebook separado: [Databricks_Aula_06_Lab_Extra.py](Databricks_Aula_06_Lab_Extra.py). Proposto por causa da comparação com Glue Crawler.

1. Identificar contexto e criar volume governado de prática.
2. Gerar quatro CSVs fictícios em dois diretórios (exames e unidades).
3. Listar os diretórios e agrupá-los explicitamente.
4. Inspecionar o catálogo antes da leitura.
5. Ler os CSVs de cada grupo com Spark e inferir esquema.
6. Verificar que a leitura não criou tabelas no catálogo.
7. Gravar uma tabela Delta por diretório, com nomes exclusivos.
8. Validar duas tabelas, quatro registros de exames, três unidades e 365 exames.

Em 12/12/2026, o aluno confirmou a execução do laboratório complementar, sem problemas relatados. As saídas individuais não foram coletadas diretamente; os números acima são os critérios esperados do roteiro. O exercício não usa Auto Loader, não implementa crawler genérico e grava novos dados Delta, diferentemente de registrar metadados sobre arquivos originais sem regravá-los. Requer permissões de criação de volume e tabela; disponibilidade e cotas da Free Edition podem limitar a prática.

## 10. Governança em produção (slide 15)

### Service Principal e identidade de execução

A discussão diferenciou autoria, identidade de execução e autorização. Um Service Principal é uma identidade não humana, não o código nem o Job. O Job é o mecanismo de orquestração.

Exemplo: execução diária às 3h de um pipeline de exames.

1. Criar ou selecionar identidade de serviço previamente cadastrada.
2. Conceder apenas privilégios necessários, por exemplo leitura Bronze e escrita Silver/Gold, de acordo com as operações reais.
3. Configurar Run as no Job com essa identidade, desde que o configurador tenha autorização para utilizá-la.
4. Configurar agendamento; no horário, o Job executa sob as permissões da identidade selecionada.

A identidade não é recriada a cada execução nem herda automaticamente as permissões do autor. Pode ser reutilizada em Jobs com requisitos compatíveis. Se o autor sair da empresa ou mudar de função, a execução não precisa depender de sua conta, desde que a identidade de serviço continue válida, autorizada e os demais recursos permaneçam disponíveis. O controle de quem configura o Job é distinto da identidade usada durante a execução.

Analogia AWS: IAM Role assumida pelo Glue Job, com política de confiança e permissões de acesso a S3. Os mecanismos não são idênticos, mas compartilham a separação entre a pessoa e a execução automatizada. Discussão conceitual; nenhum Service Principal ou Role foi criado nesta aula. Não presumir que MODIFY permite restringir toda exclusão de linhas: DROP TABLE e DELETE de linhas são operações distintas.

### Operação confiável

Revisão periódica de privilégios, grupos, proteção de dados sensíveis, rastreabilidade, documentação, alertas de falha e validações de qualidade. Em caso de falha, avaliar reprocessamento idempotente e impactos downstream.

Experiência didática não equivale a implantação corporativa. O laboratório foi realmente executado pelo aluno nas etapas confirmadas, mas em ambiente de estudo, com dados fictícios, sem demonstração de volume real, SLA, segurança corporativa ou operação contínua.

Exemplo de apresentação em entrevista: “Tenho experiência prática em projetos de laboratório com Databricks, nos quais implementei pipelines ETL, orquestrei Jobs, validei idempotência e explorei governança no Unity Catalog.”

## 11. Simulação oral de entrevista (slide 16)

As notas abaixo são avaliações formativas atribuídas durante a conversa, não uma certificação. As respostas são sínteses e complementos, não falas literais.

### 1. Qual a diferença entre Lakehouse, Delta Lake e Unity Catalog?

**Resposta do aluno:** Lakehouse organiza dados estruturados e não estruturados; Delta permite versões e rastreabilidade de mudanças; UC controla acesso e linhagem.

**Feedback (9/10):** boa separação. Lakehouse é arquitetura, Delta é tecnologia transacional e UC é governança. Não atribuir histórico de todas as modificações ao UC.

**Resposta consolidada:** Lakehouse combina características de Data Lake e Data Warehouse. Delta Lake fornece ACID, log de transações, versões e Time Travel. Unity Catalog administra metadados, permissões, propriedade e linhagem dos ativos governados.

### 2. Como organizaria Bronze, Silver e Gold e seus acessos?

**Resposta do aluno:** ingestão de dados brutos na Bronze; limpeza, deduplicação, tratamento de nulos e rejeitados na Silver; indicadores conforme negócio na Gold; UC governa acesso e linhagem.

**Feedback (8,5/10):** boa explicação de qualidade e fluxo. Faltou detalhar os perfis e separar auditoria de linhagem.

**Resposta consolidada:** Bronze preserva dados de origem; Silver trata, valida e distingue rejeitados; Gold publica dados adequados ao consumo. Conceder acesso conforme função e menor privilégio, com grupos e views quando necessário. Linhagem mostra dependências, auditoria registra ações.

### 3. Qual a diferença entre tabela externa e gerenciada?

**Resposta inicial:** associação incorreta entre gerenciada e formato Delta; inicialmente 5/10. Na tentativa seguinte, inverteu o efeito de DROP. Depois corrigiu ambos.

**Resposta consolidada (9,5/10 após revisão):** ambas podem ser Delta. Em uma externa, DROP TABLE remove o registro e preserva arquivos; na gerenciada, a plataforma administra o armazenamento e o ciclo de vida, inclusive exclusão conforme retenção/recuperação aplicável. A distinção não exige outro provedor ou serviço de armazenamento.

### 4. Como investigaria erro de permissão ao executar SELECT?

**Resposta inicial (6/10):** examinar logs e mensagens de erro, a partir da experiência da Aula 05.

**Complemento (9/10):** lembrou de SHOW GRANTS depois da discussão; verificar a identidade com current_user(), o catálogo, esquema e objeto, USE CATALOG, USE SCHEMA, SELECT e heranças de grupos e níveis superiores. Em Job, conferir Run as. Corrigir apenas a permissão necessária, sem conceder acesso excessivo.

### 5. Qual a diferença entre linhagem, Time Travel e auditoria?

**Resposta do aluno:** dependências e etapas de processamento; versões Delta; auditoria associada a usuário e permissões.

**Feedback (8/10):** distinguiu linhagem e versionamento. Auditoria não é a lista de permissões.

**Resposta consolidada:** linhagem identifica dependências capturadas; Time Travel consulta estado anterior da tabela Delta se os dados necessários estiverem retidos; auditoria registra ações, identidades, recursos e horários conforme cobertura. Permissão é quem pode acessar; auditoria é quem realizou uma ação registrada.

### 6. Como evitar duplicidades ao reprocessar um lote?

**Resposta inicial (8/10):** sobrescrever o resultado, evitando acumular registros. Em seguida, distinguiu a carga incremental (primeira carga completa, próximas com mudanças) do reprocessamento do mesmo lote e defendeu sobrescrever os dados daquele lote.

**Resposta consolidada (9,5/10):** garantir idempotência, por MERGE com chave e fonte deduplicada, ou sobrescrita seletiva do lote, preservando outros lotes. Se cada lote tiver tabela própria, sobrescrever integralmente sua tabela pode ser válido. Overwrite global só é adequado se o resultado completo for reconstruído; não corrige duplicidades já existentes na fonte. Carga incremental reduz trabalho, mas não garante idempotência sozinha.

Exemplo: lote 1 com 100 registros e lote 2 com 200. Refazer lote 1 substitui seus 100 registros sem afetar os outros 200. Se um pipeline falhar após commits anteriores e for repetido com append, pode duplicar dados. Uma transação Delta individual é atômica; o exemplo de gravação parcial refere-se a múltiplos commits/tarefas, não a uma única transação parcialmente aplicada.

Na Aula 05, a Bronze foi incremental com MERGE; Silver e Gold foram reconstruídas. A repetição do batch 2 manteve 7 registros Bronze, 1 rejeitado, 5 Silver, 3 unidades Gold e 365 exames. Isso comprovou idempotência para o cenário testado, não incrementalidade ponta a ponta.

### 7. Quando usar Spark em vez de Pandas?

**Resposta do aluno (9,5/10):** avaliar conhecimento da equipe e alto volume; Spark distribui dados e tarefas entre workers para processamento paralelo.

**Feedback:** não presumir Spark mais rápido em todo cenário. Coordenação, comunicação e shuffle têm custo.

**Resposta consolidada:** Pandas é apropriado para dados que cabem confortavelmente na memória de uma máquina (ex.: arquivo de 50 MB); Spark para volumes e transformações que justificam execução distribuída (ex.: 500 GB). Spark pode usar disco em certas operações sob pressão de memória, mas ainda exige dimensionamento apropriado. Também considerar custo, experiência da equipe, complexidade e desempenho medido.

### 8. Como monitoraria falhas em um Job incremental?

**Resposta do aluno (8/10):** inspecionar logs do Job e contagens, lembrando que na Aula 05 houve divergência no parâmetro batch e nos resultados. Questionou se linhagem poderia ajudar no monitoramento; depois concluiu que ela indica onde procurar.

**Resposta consolidada:** acompanhar histórico de execução e estado das tarefas, analisar logs, conferir parâmetros e métricas/validações de qualidade, configurar alertas automáticos de falha e usar a linhagem para análise de impacto e investigação. Corrigir a causa e reprocessar de forma idempotente, verificando os resultados.

Exemplo: Job às 3h. Falha técnica na Silver gera alerta; logs mostram causa; lineage indica dependências em Gold. Se a execução terminar tecnicamente com sucesso, ainda pode gerar indicadores errados. Validar contagens, chaves, rejeitados e regras de negócio com testes apropriados.

## 12. Conclusão e próximos passos

- [x] Discussão dos 16 slides.
- [x] Inspeção prática de contexto, tabela, metadados, view, privilégios visíveis, histórico Delta e linhagem (Labs 1–6, conforme relato).
- [x] Simulação oral de oito perguntas, com correções e novas tentativas quando necessário.
- [x] Validação final (Lab 7): 5 lotes, 3 unidades e 365 exames, conforme relato.
- [x] Laboratório complementar de descoberta e registro de CSVs executado com sucesso, conforme relato.
- [ ] Testes com identidades distintas, auditoria efetiva e configuração de Service Principal em ambiente adequado, caso sejam desejados futuramente; não exigidos para a revisão teórica.

Pontos fortes: relacionamento com experiência AWS, interpretação do fluxo Bronze/Silver/Gold, capacidade de investigar logs e discutir estratégias de reprocessamento e processamento distribuído. Pontos a consolidar: tabela gerenciada versus externa, permissões versus auditoria, identidade de execução e alertas.

## Materiais e referências para revisão

- [Slides da Aula 06](Databricks_Aula_06.pptx) e [roteiro](Slides_Aula_06.md).
- [Relatório da Aula 05](../AULA5/Relatorio_Aula_05_Databricks.md).
- [Unity Catalog: gerenciamento de privilégios](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges).
- [Modelo de permissões](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/permissions-concepts).
- [Linhagem](https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage).
- [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/).
- [MERGE](https://docs.databricks.com/aws/en/delta/merge).
- [AWS Glue Crawler](https://docs.aws.amazon.com/glue/latest/dg/add-crawler.html).
- [Auto Loader e inferência de esquema](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema).
- [Limitações da Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

Referências para estudo, reaproveitadas dos materiais das aulas; não representam uma nova verificação de disponibilidade de recursos nesta data.
