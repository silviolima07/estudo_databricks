# Guia da Aula 05 — Notas de apresentação e revisão

Status: preparado; prática ainda não realizada. Leia as notas em conjunto com os slides. Não consulte as respostas antes de tentar os exercícios.

## Slide 01 — Aula 05

Relembre os 360 exames da aula anterior. A aula 5 usa tabelas independentes e novos dados fictícios. O objetivo é repetir uma carga sem duplicar eventos.

## Slide 02 — O que você deverá dominar

A aula não pretende cobrir streaming ou todos os recursos de Lakeflow. O foco é um pipeline reproduzível e a capacidade de explicá-lo em entrevista.

## Slide 03 — ETL e ELT: qual a diferença?

Os termos dependem da fronteira escolhida. Uma etapa Bronze→Silver isolada pode ser descrita como ETL. Não confundir a arquitetura Medalhão com uma ferramenta.

## Slide 04 — Um pipeline é mais que um notebook

Um pipeline organiza etapas que cooperam. Um notebook pode conter todas elas; um job permite orquestrar tarefas independentes. Gold só deve executar após sucesso da Silver. A validação final deve impedir o consumo de resultados não aprovados; em produção pode existir staging e publicação controlada.

## Slide 05 — Carga completa × incremental

Relembre overwrite da aula 4. Append sem controle pode duplicar dados. Incrementalidade exige conhecer alterações, atrasos, exclusões e ordem. CDC e streaming ficam como tópicos futuros.

## Slide 06 — Duas chaves, duas responsabilidades

Exemplo: b1-001/E001/v1/120 e b2-001/E001/v2/125 são eventos diferentes do mesmo lote. Se dois eventos válidos têm o mesmo lote e versão, este exercício falha. Não decidir arbitrariamente. Rejeição de uma versão inválida não apaga a última versão válida: política explícita do lab.

## Slide 07 — Prepare o ambiente de prática

Os notebooks são arquivos Databricks source. A inicialização é deliberadamente destrutiva apenas para tabelas de prática; confirme o esquema. No Jobs, usar notebooks 01, 02 e 03 com dependências. Não incluir o reset no job regular.

## Slide 08 — Dois lotes de entrada

As entregas são simuladas no notebook, sem depender de URL, volume ou upload. A repetição de E005 tem o mesmo event_id e conteúdo. Execute lote 1 antes do lote 2. Nenhum dado real de paciente.

## Slide 09 — MERGE: inserir apenas eventos novos

No notebook 01, a entrada é validada antes do merge e exposta como view temporária. Se a mesma chave surgir com valores divergentes, o notebook falha. O MERGE não deduplica automaticamente todas as linhas da origem. Reexecução sequencial, sem concorrência, é a premissa.

## Slide 10 — Valide os eventos recebidos

O trecho do slide é ilustrativo: a cadeia completa de withColumn motivo está no notebook 02 e deve ser executada sem placeholders. Use E006 para ver uma rejeição. Relembre que motivo nulo é válido. O notebook preserva eventos de origem na Bronze.

## Slide 11 — Escolha a versão válida mais recente

Window particiona logicamente por lote, ordena por versão decrescente e row_number atribui 1 ao evento mais recente. A seleção é determinística porque o código rejeita conflitos de lote+versão válidos. Aqui escolhemos a última versão válida, não necessariamente o evento mais recente se inválido. Não confundir com SCD2.

## Slide 12 — Reconstrua a Gold e confira

A Gold é reconstruída integralmente, assim como a Silver. A diferença em relação à aula 4 está no mecanismo incremental da Bronze e na regra de escolher versões. O notebook 03 valida as agregações persistidas por unidade e as expectativas do lote.

## Slide 13 — Configure um Lakeflow Job

Na interface Jobs & Pipelines, crie um Job com três tarefas notebook; configure as dependências em cadeia. Passe batch como parâmetro para 01 e 03; use widget/base parameters. Se Jobs não estiver disponível por cota/interface, execute os três notebooks manualmente em sequência. Evite execuções concorrentes. Free Edition usa compute serverless com cotas; documentação consultada em 10/12/2026.

## Slide 14 — Prove a idempotência

O lote 2 tem 5 linhas entregues, mas 4 eventos distintos. Bronze 7 = 1 rejeição + 5 lotes ativos + 1 versão válida superada. Idempotência é sobre estado lógico e não sobre número de versões Delta ou ausência de novas transações. Rodar lote 1 depois do lote 2 não corresponde ao cenário de teste do notebook 03.

## Slide 15 — Resolva antes de consultar o guia

Peça respostas com exemplos, não definições decoradas. Conferir E001 v1 e v2, E006 rejeitado, e 365 exames após repetir lote 2. Explicar por que não basta ter MERGE se origem tem conflitos.

## Slide 16 — O que registrar no GitHub

Os links completos e respostas orientativas estão no README e Guia. Não registrar resultados esperados como se fossem observados. Exportar o notebook ou logs sem dados sensíveis.

## Respostas orientativas

1. event_id é a ocorrência de origem, id_lote é a entidade de negócio. E001 possui v1 e v2, ambas legítimas, mas só v2 fica ativa.
2. `display(spark.table("aula05_bronze").filter("id_lote = 'E001'").orderBy("versao"))` e `display(spark.table("aula05_silver").filter("id_lote = 'E001'"))`.
3. Append repetido insere novamente as linhas; MERGE com chave estável e origem deduplicada evita repetir eventos.
4. Dependências bloqueiam etapas posteriores quando uma anterior falha. Testes verificam as condições esperadas. O job não torna múltiplas tabelas atomicamente consistentes.
5. Silver incremental pode usar MERGE por id_lote, política de versão e mudança de chaves/unidades; Gold incremental precisa recalcular grupos impactados ou usar estratégia equivalente que trate correções. O laboratório não implementa isso.

## Referências oficiais

- https://docs.databricks.com/aws/en/delta/merge
- https://docs.databricks.com/aws/en/jobs/
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/lakehouse/medallion
