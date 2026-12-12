# Relatório da Aula 05 — Pipelines, ETL e orquestração no Databricks

**Aluno:** Silvio Lima  
**Data da prática e conclusão:** 11/12/2026  
**Ambiente:** Databricks Free Edition, PySpark, Delta Lake e Lakeflow Jobs com Serverless Compute.  
**Status:** aula concluída; execução manual, execução orquestrada e reexecução do batch 2 validadas.  
**Material:** [Slides](Databricks_Aula_05.pptx) · [Guia](Guia_Aula_05.md) · [Preparação](00_Preparacao.py) · [Ingestão](01_Ingestao.py) · [Silver](02_Silver.py) · [Gold](03_Gold.py).

Este relatório consolida a teoria, as explicações, as dúvidas, os experimentos intermediários, os erros e as decisões discutidas durante a aula e seu laboratório. O código foi conferido no repositório; os resultados executados foram relatados pelo aluno durante a prática, inclusive após consulta aos logs do Job. Não houve acesso independente ao workspace, captura dos logs originais ou nova execução pelo assistente. Os dados são fictícios, sem informações reais de pacientes. As sugestões de evolução estão identificadas separadamente do que foi implementado.

## 1. Objetivo e fundamentos

A Aula 04 apresentou Bronze, Silver e Gold. A Aula 05 evoluiu o exercício para um pipeline incremental na ingestão, com tratamento de alterações, validação, orquestração e repetibilidade.

| Conceito | Definição e aplicação |
|---|---|
| ETL | Extrair, transformar e carregar. Uma transformação Bronze → Silver pode ser vista como ETL. |
| ELT | Extrair, carregar e transformar no ambiente de destino. O fluxo completo do laboratório segue essa ideia: carregar eventos na Bronze e transformar posteriormente. |
| Pipeline | Conjunto de etapas coordenadas, com entradas, saídas e dependências; não se confunde com um único notebook. |
| Batch | Conjunto de dados processado em uma execução. O widget batch escolhe a entrega simulada. |
| Carga completa | Reconstrói o estado de uma tabela; neste laboratório, Silver e Gold usam overwrite. |
| Carga incremental | Incorpora novidades desde uma carga anterior; aqui, a Bronze recebe apenas eventos novos. |
| Idempotência | Reexecutar a mesma entrada, sob as premissas definidas, preserva o estado lógico resultante. Não significa necessariamente ausência de novas transações Delta. |
| Orquestração | Coordena a sequência, as dependências, os parâmetros e a execução das tarefas. |

Não confundir a arquitetura Medalhão com a ferramenta que a implementa. A Gold não precisa ser sempre agregada; neste exemplo ela contém indicadores por unidade. O pipeline foi dividido em notebooks para explicitar as responsabilidades, facilitar diagnóstico e automatizar a sequência.

## 2. Arquitetura e preparação

```mermaid
flowchart LR
    A[Entrega batch 1 ou 2] --> B[01 Ingestão: MERGE]
    B --> C[(Bronze)]
    C --> D[02 Silver: normalizar e validar]
    D --> E[(Rejeitados)]
    D --> F[Selecionar última versão válida]
    F --> G[(Silver)]
    G --> H[03 Gold: agregar e testar]
    H --> I[(Gold)]
```

O notebook 00_Preparacao cria quatro tabelas Delta: aula05_bronze, aula05_rejeitados, aula05_silver e aula05_gold. A inicialização utiliza CREATE OR REPLACE TABLE e deve ser feita apenas no ambiente de prática, antes da sequência inicial. Não incluir o reset no Job regular: ele apagaria o histórico e invalidaria o teste de reexecução.

Os três notebooks de processamento leem/gravam tabelas persistentes. Isso permite que cada tarefa tenha sessão e recursos próprios, sem depender de DataFrames em memória da tarefa anterior. Usar o mesmo catálogo e esquema em todos os notebooks.

## 3. Ingestão: duas chaves, duas responsabilidades

A chave técnica event_id identifica um evento de origem. A chave de negócio id_lote identifica a entidade que pode receber atualizações. Eventos distintos de um mesmo lote não são necessariamente duplicatas.

### 3.1. Dados simulados

| Batch | event_id | id_lote | Versão | Unidade original | Exames |
|---|---|---|---:|---|---:|
| 1 | b1-001 | E001 | 1 | norte (com espaços) | 120 |
| 1 | b1-002 | E002 | 1 | Sul | 80 |
| 1 | b1-003 | E003 | 1 | Norte | 30 |
| 2 | b2-001 | E001 | 2 | NORTE | 125 |
| 2 | b2-002 | E004 | 1 | Norte | 30 |
| 2 | b2-003 | E005 | 1 | Leste | 100 |
| 2 | b2-003 | E005 | 1 | Leste | 100 |
| 2 | b2-004 | E006 | 1 | Sul | -5 |

O segundo batch entrega cinco linhas, mas quatro eventos distintos. A repetição exata de b2-003 é removida na origem; E001 v2 é um evento legítimo de atualização; E006 é um evento de origem com problema de qualidade, preservado na Bronze.

### 3.2. Validações e MERGE

Antes de gravar, o código verifica event_id ausente, elimina duplicatas equivalentes com dropDuplicates(), bloqueia múltiplos conteúdos para a mesma chave técnica e compara eventos já existentes com a entrada (eqNullSafe). Uma chave técnica não pode ser reaproveitada com payload diferente. Também verifica unicidade da Bronze e calcula novos eventos via left_anti.

```python
entrada_unica.createOrReplaceTempView("entrada_aula05")
```

```sql
MERGE INTO aula05_bronze AS t
USING entrada_aula05 AS s
ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT *
```

Não há WHEN MATCHED UPDATE: a Bronze preserva os eventos anteriores, incluindo as versões antigas de uma entidade. MERGE por si só não garante qualidade ou deduplicação de toda a origem; as validações anteriores são essenciais.

Uma operação que altera uma tabela Delta pode produzir nova versão no log transacional. DESCRIBE HISTORY permite consultar operações; Time Travel permite acessar snapshots anteriores disponíveis, respeitando retenção; Change Data Feed, quando habilitado, permite consultar alterações em nível de linha. Esses conceitos foram discutidos, mas não houve validação independente de CDF ou Time Travel nesta prática.

### 3.3. Experimento: perda da sessão

Ao retomar a aula, executar apenas a última célula de ingestão gerou erro de inexistência de entrada_aula05. A view temporária tinha sido perdida com o encerramento da sessão. A solução foi reexecutar as células anteriores, na ordem, recriando o widget, as variáveis, o DataFrame e a view.

As tabelas Delta persistiram: a nova execução devolveu as mesmas sete linhas da Bronze, conforme observado pelo aluno. DataFrames, variáveis e views temporárias não devem ser tratados como armazenamento persistente.

Também foi observado que, após a expiração da sessão, o widget voltou ao padrão batch=1. Selecionar batch=2 novamente resolveu a incompatibilidade do contexto do exercício.

## 4. Silver: padronização, regras de qualidade e rejeições

O notebook lê a Bronze com spark.table e define um DataFrame normalizado. O encadeamento withColumn retorna novos DataFrames; não modifica o original.

- unidade: F.initcap(F.trim("unidade_raw")) remove espaços das extremidades e padroniza a capitalização. " norte " e "NORTE" passam a "Norte".
- exames: try_cast(exames_raw AS INT) converte texto em inteiro, retornando nulo em entradas não conversíveis.
- motivo: identifica a primeira regra de qualidade violada, conforme a ordem dos when.

| Condição | Motivo |
|---|---|
| id_lote nulo ou vazio | ID ausente |
| versão nula ou menor ou igual a zero | Versão inválida |
| unidade nula ou vazia | Unidade ausente |
| exames nulo após conversão | Quantidade ausente ou inválida |
| exames menor que zero | Quantidade negativa |
| Nenhuma violação | Nulo (registro válido) |

A distinção entre nulo, string vazia e texto não numérico é importante. A versão zero também é inválida de acordo com o código, não apenas versões negativas.

```python
rejeitados = normalizado.filter(F.col("motivo").isNotNull())
validos = normalizado.filter(F.col("motivo").isNull())
```

### 4.1. Resultado observado

Após executar as transformações, o aluno utilizou display(validos) e display(rejeitados): seis registros válidos, um rejeitado, motivo "Quantidade negativa". No código, o evento é b2-004, lote E006, com -5 exames.

**Discussão importante:** não se deve dizer que o registro inválido simplesmente desapareceu ou foi apagado. Ele foi separado e preservado em outro conjunto de dados, contendo as informações originais, as colunas normalizadas e o motivo. A Bronze permanece intacta.

Isso possibilita rastreabilidade, auditoria, análise da origem dos problemas, correção e reprocessamento controlado. Na prática, é melhor incorporar esse cuidado desde o início do projeto do que descobrir posteriormente que os dados descartados eram necessários para investigação.

## 5. Silver: seleção da versão válida mais recente

### 5.1. Prevenir ambiguidades

O código agrupa os registros válidos por id_lote e versao e executa um assert para impedir que dois eventos válidos disputem a mesma versão de um lote. Sem essa condição, row_number poderia escolher arbitrariamente em caso de empate. Em um projeto real, um desempate adicional só deve ser adotado se fizer sentido para a regra de negócio.

```python
conflitos = validos.groupBy("id_lote", "versao").count().filter(F.col("count") > 1)
assert conflitos.count() == 0, "Mais de um evento válido por lote e versão"
w = Window.partitionBy("id_lote").orderBy(F.desc("versao"))
```

### 5.2. O que Window cria?

Pergunta do aluno: Window.partitionBy cria um DataFrame, uma planilha ou outro objeto?

Resposta: cria um WindowSpec, uma especificação de janela. O aluno executou w isoladamente e visualizou a descrição com Partition By id_lote, Order By versao DESC e NULLS LAST. Ela define como separar logicamente os grupos e ordenar as versões, mas ainda não numera registros nem materializa dados. Neste exercício, versões nulas já haviam sido rejeitadas.

A numeração passa a fazer parte da transformação ao usar F.row_number().over(w) dentro de withColumn. O Spark monta o plano; uma ação como display, count ou write demanda processamento. O WindowSpec não é, por si só, uma transformação sobre um DataFrame.

### 5.3. Inspeção intermediária, passo a passo

O aluno inicialmente executou a expressão completa e não encontrou rn: a coluna já tinha sido removida pelo drop. Para entender o algoritmo, foi criado um display temporário, sem modificar o código de produção do notebook:

```python
display(validos.withColumn("rn", F.row_number().over(w)))
```

Resultado observado: seis registros; cinco com rn=1 e um com rn=2. Nenhum registro foi descartado nessa fase.

Depois, aplicou o filtro:

```python
display(
    validos.withColumn("rn", F.row_number().over(w))
           .filter(F.col("rn") == 1)
)
```

Resultado observado: cinco registros, todos com rn=1.

Por último, retirou as duas colunas técnicas:

```python
silver = (
    validos.withColumn("rn", F.row_number().over(w))
           .filter(F.col("rn") == 1)
           .drop("rn", "motivo")
)
display(silver)
```

Resultado observado: cinco registros, sem rn e motivo. O DataFrame validos original continuou contendo seis registros.

**Dúvidas de sintaxe:** o fechamento de over(w) não encerra withColumn; é necessário over(w)).filter(...). No display externo, deve-se fechar também o parêntese do próprio display após o drop. Um drop repetido no experimento intermediário era redundante; no arquivo original do repositório existe apenas um. O drop remove colunas, não registros.

### 5.4. Exemplo concreto: E001, de 120 para 125 exames

| Evento | Lote | Versão | Unidade original | Unidade normalizada | Exames | rn |
|---|---|---:|---|---|---:|---:|
| b1-001 | E001 | 1 | norte (com espaços) | Norte | 120 | 2 |
| b2-001 | E001 | 2 | NORTE | Norte | 125 | 1 |

O aluno identificou que os dois registros representam versões diferentes do mesmo lote, e não uma duplicação exata. A Silver preserva 125 exames, da versão 2. Os 120 exames da versão anterior permanecem na Bronze. Somar ambos produziria 245 exames para E001, um erro de interpretação da atualização.

Outra dúvida surgiu ao encontrar dois eventos de Norte com 30 exames. Conferindo id_lote, verificou-se que E003 e E004 são diferentes. Ambos devem permanecer, mesmo que unidade e quantidade coincidam. Não se deduplica por semelhança casual de valores.

A regra é selecionar a **última versão válida**; se a versão mais alta for rejeitada, a última versão válida pode permanecer ativa. Essa é a política explícita deste laboratório, não uma regra universal de todos os sistemas.

### 5.5. Proposta de melhoria: auditoria de versões superadas (não implementada)

O aluno propôs que, da mesma forma que existe a tabela de rejeitados com um motivo explícito, uma tabela de versões substituídas poderia explicar por que um evento válido deixou de estar ativo na Silver.

Exemplo de registro de auditoria: E001, versão anterior 1, 120 exames, versão selecionada 2, 125 exames, motivo "Substituído por versão mais recente". Pode incluir event_ids e identificação da execução.

Uma forma de identificar candidatos seria selecionar rn > 1 antes de remover a coluna rn e relacioná-los com a versão vencedora. Não misturar esses eventos com rejeitados por erro de qualidade. A tabela adicional foi discutida como melhoria futura, sem implementação durante o laboratório.

### 5.6. Persistência e reconciliação

Silver e rejeitados são gravados como Delta em modo overwrite. O assert verifica que não existe mais de uma linha ativa por id_lote e que Bronze = válidos + rejeitados.

No batch 2:

- Bronze = 7.
- Válidos antes do versionamento = 6.
- Rejeitados = 1.
- Válidos superados = 1.
- Silver ativa = 5.
- Reconciliação: 7 = 1 rejeitado + 1 superado + 5 ativos.

A reconstrução completa das camadas derivadas simplifica a lógica neste exercício, mas não equivale a incrementalidade ponta a ponta.

## 6. Gold: agregação e testes

O notebook 03 usa a Silver persistida, além das tabelas Bronze e rejeitados para a reconciliação.

```python
gold = (
    silver.groupBy("unidade")
          .agg(F.sum("exames").alias("total_exames"),
               F.count("*").alias("qtd_lotes"))
)
```

O aluno identificou que a Gold deixa de apresentar eventos/lotes individuais e passa a mostrar indicadores por unidade. Como a Silver tem uma linha por lote ativo, count(*) corresponde à quantidade de lotes.

### 6.1. Lazy Evaluation e inspeção antes de gravar

A definição de gold prepara o plano lógico; não exige materialização imediata. O aluno sugeriu observar a saída do write/display e executou display(gold) para inspecionar a tabela candidata antes da escrita. As ações count, first e assert baseados em resultados de ações também podem desencadear o processamento antes do write.

O resultado de referência, derivado dos dados e confirmado em total durante a prática, é:

| Unidade | Exames | Lotes |
|---|---:|---:|
| Leste | 100 | 1 |
| Norte | 185 | 3 |
| Sul | 80 | 1 |
| **Total** | **365** | **5** |

Norte = 125 + 30 + 30. Ao comparar os totais oralmente, houve confusão inicial entre 230 e 365 e na leitura do subtotal de Norte. A leitura do dicionário esperados confirmou: 230 pertence ao batch 1 e 365 ao batch 2. O total final observado nos logs foi 365.

### 6.2. Testes antes e depois da persistência

O notebook contém:

```python
esperados = {
    "1": (3, 0, 3, 2, 230),
    "2": (7, 1, 5, 3, 365),
}
```

A tupla representa (Bronze, rejeitados, Silver, Gold/unidades, exames). Antes da gravação, são verificados contagens, total da Silver, soma de qtd_lotes e quantidade de versões válidas superadas. Depois de gravar Gold em overwrite, exceptAll nos dois sentidos compara os resultados calculados com os persistidos, inclusive multiplicidade de linhas, e um assert reconcilia os totais.

Os testes impedem a continuidade normal da execução quando uma expectativa falha. A prática não implementa transação atômica entre Bronze, Silver, rejeitados e Gold. Em produção, convém considerar staging, publicação controlada, verificações por unidade e recuperação de falhas parciais.

## 7. Lakeflow Jobs: da execução manual à orquestração

O aluno criou o Job na interface Jobs & Pipelines → Create Job. Foram adicionadas três tarefas do tipo Notebook, com Source = Workspace. No seletor de Path, a aba Recents permitiu localizar os três notebooks sem navegar manualmente pelas pastas de usuário. Compute = Serverless.

```mermaid
flowchart LR
    A[01_Ingestao] --> B[02_Silver]
    B --> C[03_Gold + testes]
```

A interface exibiu três retângulos conectados em sequência. A Silver depende da ingestão e a Gold depende da Silver. O notebook 00 não foi incluído. Essa organização lembrou ao aluno a experiência anterior com AWS Glue: ambos permitem coordenar etapas de processamento, embora sejam serviços com recursos e modelos próprios.

### 7.1. Parâmetros: tarefa versus Job

Durante a criação, o aluno encontrou parâmetros no nível de cada tarefa. Depois localizou Job details → Job parameters → Edit job parameters, no painel direito.

Configurou a chave batch com valor padrão 1 e posteriormente alterou para 2. Os notebooks 01 e 03 usam dbutils.widgets.dropdown e dbutils.widgets.get("batch"). Um parâmetro de Job de chave/valor pode ser encaminhado às tarefas notebook; assim não é necessário ajustar cada tarefa. O notebook Silver não precisa interpretar esse parâmetro para reconstruir seu estado.

Cada execução usa um valor de batch. É possível reutilizar o mesmo pipeline com entradas diferentes. Na prática, o valor padrão foi editado entre as execuções; também se pode fornecer um valor de execução sem mudar o padrão quando a interface disponibiliza essa opção.

### 7.2. Acompanhamento e logs

Após clicar Run all, a aba Runs inicialmente exibiu "No job runs" e logo foi atualizada. O aluno acompanhou a execução pelos status Running, Waiting e Succeeded, observando as tarefas se tornarem verdes conforme concluíam. A Gold aguardava a etapa anterior e/ou recursos.

Ao abrir o detalhe de uma execução, foi possível clicar na tarefa 03_Gold e inspecionar o notebook executado e as saídas de suas células. A tarefa fornece status, duração e informações operacionais; as saídas e logs permitem verificar as contagens, resultados e mensagens de erro.

O Job executou os mesmos notebooks usados manualmente, sem necessidade de abrir cada um e executar célula por célula. O disparo foi manual pelo Run all, com orquestração automática da sequência; não foi configurado um agendamento por horário ou recorrência nesta prática.

### 7.3. Serverless e independência entre etapas

O aluno observou que, após concluir uma tarefa, recursos computacionais apareciam como Terminating enquanto outras tarefas avançavam. Esse status indica encerramento de recursos da execução, não necessariamente falha da tarefa. Não permite comprovar, isoladamente, que cada tarefa usou um cluster físico diferente.

O ponto central é a separação entre armazenamento e computação: cada tarefa lê as tabelas persistidas pela anterior, de modo que desligar a computação não elimina o estado lógico salvo em Delta. Serverless gerencia recursos sob demanda; Free Edition tem cotas. Não houve medição financeira ou comparação de custo por tarefa.

## 8. Diagnóstico de uma falha real: AssertionError

A primeira execução orquestrada foi disparada com batch=1, após o processamento manual do batch 2. Ingestão e Silver concluíram; a Gold ficou vermelha.

Mensagem observada: AssertionError, "Contagens ou total inesperados".

**Hipótese levantada pelo aluno:** o Job estava processando batch 1 sobre uma Bronze que já continha os sete eventos acumulados.

**Causa identificada:** MERGE apenas insere eventos novos. Reexecutar batch 1 não remove eventos do batch 2, tampouco restaura um snapshot inicial. Portanto, o estado real continuava (7, 1, 5, 3, 365), enquanto o teste de Gold esperava (3, 0, 3, 2, 230).

**Solução aplicada:** editar o parâmetro global para batch=2 e disparar novamente o Job, sem resetar as tabelas. As três tarefas concluíram com sucesso.

**Lição:** o erro não foi ignorado e o assert não foi removido para forçar sucesso. O teste sinalizou uma incompatibilidade real entre a expectativa e o estado acumulado. A sequência prevista no material — batch 1 em ambiente inicializado, batch 2 e repetição do batch 2 — depende de uma preparação controlada. Para reproduzi-la do zero, usar um esquema de teste e o notebook 00 somente após confirmar que se pode apagar as tabelas de prática.

Em produção, testes devem usar invariantes e expectativas adequadas ao estado e ao escopo da execução. Para eventos atrasados ou execução fora de ordem, não se deve presumir que o número do batch representa o estado completo.

## 9. Evidências e idempotência de ponta a ponta

O aluno verificou os logs da tarefa Gold da execução com batch=2 e relatou: batch 2, bronze 7, rejeitados 1, silver 5, gold 3, exames 365. Em seguida, reexecutou o mesmo Job com batch=2 e confirmou os mesmos resultados.

| Indicador | Manual batch 2 | Job batch 2 | Job batch 2 repetido |
|---|---:|---:|---:|
| Bronze (eventos) | 7 | 7 | 7 |
| Rejeitados | 1 | 1 | 1 |
| Silver (lotes ativos) | 5 | 5 | 5 |
| Gold (unidades) | 3 | 3 | 3 |
| Total de exames | 365 | 365 | 365 |

O estado de referência do batch 1 em ambiente vazio é 3/0/3/2/230, conforme o código; não confundir com a execução orquestrada tardia de batch 1, que falhou deliberadamente nas expectativas por conter dados acumulados. Não há log original dessa primeira carga limpa anexado ao relatório.

A repetição bem-sucedida demonstra a idempotência lógica **no cenário testado**, com execução sequencial e mesma entrada. A Bronze não aumenta em contagem; as camadas derivadas permanecem reconciliadas. A igualdade de contagens e totais é evidência consistente, não uma comparação independente de todos os snapshots de ambas as execuções. O código Gold compara o calculado e o persistido a cada execução. Para reforçar uma prova de igualdade entre execuções, poderia salvar snapshots e usar exceptAll nos dois sentidos, ou hashes/controles equivalentes.

Não afirmar que não houve escrita ou nova versão Delta: Silver e Gold são reconstruídas em overwrite.

## 10. Perguntas de revisão e respostas

Estas perguntas consolidam as discussões e os conceitos do guia; não constituem transcrição literal de todas as perguntas feitas durante a aula.

| Pergunta | Resposta |
|---|---|
| ETL ou ELT? | Depende da fronteira considerada; no fluxo completo os eventos são carregados antes da transformação. |
| Por que usar MERGE em vez de append? | Append sem controle repete eventos. MERGE por event_id insere somente os novos após deduplicação e verificação de conflitos. |
| O que acontece se a sessão expirar? | Views temporárias, widgets em estado de sessão e variáveis podem precisar ser recriados; tabelas Delta continuam disponíveis. |
| Rejeitado significa excluído? | Não. Separado com dados originais e motivo, permitindo auditoria e correção. |
| Window.partitionBy cria uma tabela? | Não, cria uma WindowSpec. |
| Quando nasce a coluna rn? | No plano de transformação de withColumn com row_number().over(w); uma ação materializa a saída. |
| Por que desc? | Para selecionar a maior versão válida por lote. |
| Por que não deduplicar por unidade e quantidade? | Lotes diferentes podem ter valores iguais e continuar legítimos. |
| Qual a diferença entre um rejeitado e uma versão superada? | O primeiro viola uma regra de qualidade; o segundo é válido, mas foi substituído por outro evento. |
| Por que verificar antes do write? | Evitar publicar um candidato cujos totais não reconciliam. Também se verifica o que foi persistido após o write. |
| Qual a vantagem de parâmetros no Job? | Reutilizar o mesmo pipeline, mantendo consistência do parâmetro entre tarefas. |
| Por que a primeira execução do Job falhou? | Batch 1 foi solicitado após a Bronze já acumular o batch 2; a expectativa não correspondia ao estado. |
| Como verificar a execução automática? | Aba Runs, detalhe de cada tarefa, status, logs e saídas de células. |
| O que comprova idempotência neste laboratório? | Repetição de batch 2 com o mesmo estado lógico e os mesmos indicadores reportados. |
| Por que a Gold espera a Silver? | Precisa consumir uma tabela derivada válida; a dependência configura a ordem de execução e o bloqueio em caso de falha anterior. |

## 11. Evolução para produção — tópicos discutidos e recomendações

- **Qualidade e governança:** manter regras explícitas, razões de rejeição, histórico de versões, catálogo, permissões mínimas, proteção de dados sensíveis e políticas de retenção.
- **Observabilidade e SLA:** monitorar duração, sucesso, atrasos, volumes e rejeições; criar alertas e registrar identificadores de execução. Um status verde não substitui testes de qualidade.
- **Custos:** avaliar volume, frequência de jobs, recursos serverless e cotas; evitar processamento integral desnecessário em grandes volumes. Não foi calculado custo neste laboratório.
- **Incrementalidade:** Silver pode evoluir para MERGE por id_lote com política de versão; Gold precisa tratar unidades/grupos afetados por correções, sem somar versões antigas.
- **Concorrência e recuperação:** evitar sobreposição de execuções no exemplo. Em produção, definir concorrência, retries, checkpoints/estado, recuperação parcial e publicação consistente.
- **Auditoria de versões superadas:** melhoria sugerida pelo aluno, sem implementação nesta aula.
- **CDC/streaming:** temas futuros, não implementados. Não confundir ingestão incremental de batches simulados com captura contínua de alterações.

## 12. Conclusão e continuidade

A aula foi considerada concluída após a reexecução do Job com batch 2. O aprendizado mais relevante foi compreender o pipeline por inspeção de resultados intermediários, e não apenas executar código: da view temporária ao MERGE, do WindowSpec ao rn, do motivo de rejeição à versão superada, e da Gold candidata à reconciliação nos logs.

A experiência integrou PySpark, Delta Lake, arquitetura Medalhão, engenharia de qualidade, tratamento de versões, idempotência, parametrização, Serverless Compute, orquestração, diagnóstico de falhas e testes. O resultado confirmado foi de sete eventos na Bronze, um rejeitado, cinco lotes ativos na Silver e três unidades/365 exames na Gold.

Próximos estudos combinados: Aula 06 e Aula 07, esta última dedicada à prática de testes A/B no Databricks.

## Referências para revisão

- [Documentação Delta MERGE](https://docs.databricks.com/aws/en/delta/merge)
- [Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/)
- [Parâmetros de Job](https://docs.databricks.com/aws/en/jobs/job-parameters)
- [Limitações da Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Arquitetura Medalhão](https://docs.databricks.com/aws/en/lakehouse/medallion)

Referências de estudo do guia e da prática; não são evidência independente da execução relatada.
