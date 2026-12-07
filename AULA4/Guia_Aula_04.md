# Aula 04 — Roteiro docente e guia de revisão

**Status:** material preparado; prática e respostas orais pendentes. Não é relatório de execução. A aula será guiada slide a slide; o aluno responde primeiro e depois recebe feedback.

## Slide 1 — Arquitetura Medalhão

Retome a tabela aula02_exames: a Aula 03 validou quatro registros, 260 exames e o versionamento após Leste. Nesta aula vamos simular uma entrada imperfeita em tabelas novas, sem modificar a anterior.

## Slide 2 — O que você deverá dominar

Ao final, o aluno deve reproduzir o fluxo e responder às questões com exemplos próprios. Não é um teste de desempenho.

## Slide 3 — Uma arquitetura, três responsabilidades

A arquitetura é um padrão lógico, não três bancos obrigatórios. As três tabelas podem ser Delta. Bronze preserva a fonte; Silver refina; Gold atende perguntas de negócio. Valores são referências esperadas.

## Slide 4 — A granularidade define o significado

Faça o aluno recordar count versus sum. Sem chave confiável, deduplicar pode apagar eventos legítimos. Se houver duas versões conflitantes do mesmo ID, o exercício interrompe antes de gravar Silver.

## Slide 5 — Prepare o ambiente de prática

Use o mesmo contexto da aula anterior, se for um esquema de prática. Explique cada variável. O script é para o Databricks com Spark disponível. Não execute em produção.

## Slide 6 — Simule uma chegada de dados brutos

A origem é criada artificialmente para evitar configuração de arquivos. Pergunte quais linhas parecem inválidas. Não revele as saídas finais antes da tentativa.

## Slide 7 — Preserve e persista a entrada

Explique que Bronze facilita rastreabilidade e reprocessamento; não é um relatório para o usuário final. A escrita Delta é explícita; diferente das transformações da Aula 03.

## Slide 8 — Qualidade: o que considerar válido?

O tratamento depende da regra de negócio. Zero é válido nesta simulação. O nome do motivo registra a primeira regra violada; sistemas reais podem guardar múltiplas violações.

## Slide 9 — Normalize e classifique

Mostre o código completo do notebook. O comentário com reticências é apenas uma abreviação visual; não execute o trecho isolado. F.when encadeado retorna nulo quando nenhuma regra é violada.

## Slide 10 — Remova duplicidade e persista

Diferencie duplicidade exata de conflito. dropDuplicates não escolhe a versão correta de registros divergentes; por isso verificamos a unicidade do ID antes da gravação.

## Slide 11 — Entregue um indicador de negócio

Explique por que as duas medidas respondem perguntas diferentes. A Gold também pode alimentar SQL, dashboards ou outros consumidores. Não existe obrigação de Gold ser somente agregações.

## Slide 12 — Reconcilie as três camadas

Execute a célula de validação do notebook. 10 = 4 + 1 + 5. Gold tem três linhas, não cinco. A soma de exames válidos deve ser conservada entre Silver e Gold. Saídas são previstas, ainda não executadas.

## Slide 13 — Reprocessamento, idempotência e versões

Não confundir idempotência de conteúdo com ausência de commits. Uma falha entre escritas pode deixar camadas em estados diferentes; produção necessita controles adicionais. A implementação é didática.

## Slide 14 — Resolva antes de olhar a solução

Deixe o aluno tentar cada item em voz alta. Não forneça o gabarito de imediato. A solução fica no guia separado.

## Slide 15 — Explique com suas próprias palavras

O aluno responde antes de receber feedback, como na Aula 03. Registrar respostas reais e ajustes após a sessão; não atribuir respostas ao aluno antecipadamente.

## Slide 16 — Evidências e próximos passos

O notebook ainda não foi executado no workspace do aluno. Após a aula, publicar dúvidas e resultados. Reforçar que o material é fictício e não contém credenciais.

## Gabarito do desafio (consultar depois da tentativa)

```python
spark.table(REJEITADOS).groupBy('motivo').count().show()
spark.table(GOLD).orderBy(F.desc('total_exames')).show(1)
```

Espera-se: quantidade ausente ou inválida = 2; quantidade negativa = 1; unidade ausente = 1. Norte tem 180 exames. E003 e E004 representam lotes distintos; o ID E005 foi repetido. Append repetido pode duplicar a entrada. Em célula SQL, `SELECT * FROM aula04_gold_exames ORDER BY unidade` deve coincidir com o DataFrame (três unidades). Se usar uma célula Python, anteceda o SQL por `%sql`.

## Respostas orientativas de entrevista

1. Bronze preserva a origem; Silver valida, normaliza e mantém detalhe; Gold atende consumo e indicadores.
2. Preservar origem e rejeições permite investigar, auditar e reprocessar quando regras mudarem.
3. Identificar a chave de negócio e comparar conteúdo; não eliminar linhas iguais em unidade e quantidade quando seus IDs são distintos. Conflitos de ID requerem regra de negócio.
4. Delta Lake é uma camada transacional de tabelas; Medalhão é um padrão de organização e refinamento progressivo. As três camadas podem usar Delta.
5. Verificar contagens, regras de qualidade e reconciliação das medidas, considerando granularidade. Aqui 10 = 4 + 1 + 5 e a soma Silver = Gold = 360.
6. Idempotência significa repetir uma operação sem mudar o resultado lógico desejado. O overwrite isolado é uma simplificação; produção requer ingestão incremental, controle de chaves, observabilidade, tratamento de falhas e estratégias como MERGE conforme o caso.

## Registro da prática (preencher durante ou depois da aula)

- Data e contexto do notebook:
- Resultados reais e diferenças:
- Dúvidas e testes adicionais:
- Respostas orais revisadas:
- Evidências exportadas sem informações sensíveis:
