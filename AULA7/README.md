# Aula 07 — Experimentação e testes A/B no Databricks

**Estado:** material preparado; prática ainda não executada no Databricks.
**Pré-requisitos:** aulas 05 e 06 concluídas; Python, SQL, PySpark e Delta Lake.
**Objetivo:** planejar, implementar, validar e interpretar um experimento de aquisição de clientes com dados inteiramente sintéticos.

## Materiais
- [Roteiro de 16 slides e notas](Slides_Aula_07.md)
- [Notebook Databricks importável](Databricks_Aula_07_Lab.py)
- O relatório final será produzido somente após a execução e discussão da aula.

## Cenário
Comparar duas campanhas, A (controle) e B (tratamento), usando conversão binária por cliente. Definir antes de observar os dados: taxa de referência 8%, efeito mínimo detectável (MDE) de 1,5 ponto percentual, alfa de 5%, poder de 80%, teste bilateral, janela fixa de observação e unidade de randomização cliente. Simular 10 mil clientes por grupo; não usar dados reais ou pessoais. Os valores 800 e 950 conversões são um exemplo de referência independente; a simulação terá contagens próprias.

## Nove laboratórios
| Lab | Atividade | Evidência |
|---|---|---|
| 01 | Protocolo do experimento | Hipóteses, métrica primária e janela |
| 02 | Tamanho da amostra | n mínimo por grupo e justificativa |
| 03 | Randomização reproduzível | 20 mil IDs, 10 mil por grupo |
| 04 | Bronze | Eventos simulados persistidos em Delta |
| 05 | Silver | Validação, unicidade, rejeitados e reconciliação |
| 06 | Gold | SQL, taxas por grupo e checagem de totais |
| 07 | Inferência | Teste z bilateral, p-valor e IC de 95% |
| 08 | Decisão | Uplift absoluto/relativo, relevância econômica e limitações |
| 09 | Comunicação | Gráfico, desafio, perguntas de entrevista |

## Execução
Importe o .py como notebook no workspace Databricks Free Edition. Use um catálogo e esquema próprios, graváveis. O notebook utiliza o catálogo/esquema corrente e tabelas com prefixo aula07_ab_; confirme que esses nomes são exclusivos deste laboratório antes de executar, pois o modo overwrite substitui essas tabelas. Execute uma célula por vez. Usa NumPy, Matplotlib e funções estatísticas da biblioteca padrão Python, sem instalação obrigatória de Statsmodels. O uso de Statsmodels é uma extensão opcional para conferência.
A edição gratuita usa compute serverless e possui limites de cota. Não há dependência de MLflow, clusters dedicados ou serviços externos.

## Critérios de conclusão
- 20.000 clientes únicos e 10.000 por braço no cenário limpo; nenhuma rejeição.
- Bronze = Silver + rejeitados; Silver = soma dos grupos Gold.
- Teste z e IC calculados com as contagens observadas; não inventar resultados.
- Explicar p-valor sem tratá-lo como probabilidade de H0.
- Distinguir significância estatística de valor de negócio, reconhecer que não rejeitar H0 não prova igualdade e não parar o teste por observar significância antecipada.
- Registrar saídas reais do notebook no relatório, incluindo erros e correções.

## Desafio
Reexecutar com p_B = p_A e depois com um efeito menor, sem mudar a semente à procura de significância. Explicar por que um teste pode dar falso positivo e por que amostras pequenas têm baixo poder. Simular uma alocação independente 55/45 e verificar sample ratio mismatch (SRM) por qui-quadrado; o laboratório principal usa alocação balanceada fixa, portanto a contagem 50/50 é garantida por construção. Discutir efeitos de exclusões pós-randomização e análise por intenção de tratar.

## Fontes oficiais
- [Databricks Free Edition — limitações](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Statsmodels — teste z de proporções](https://www.statsmodels.org/stable/generated/statsmodels.stats.proportion.proportions_ztest.html)
- [Statsmodels — poder para duas proporções](https://www.statsmodels.org/stable/generated/statsmodels.stats.proportion.power_proportions_2indep.html)
- [Statsmodels — intervalos para duas proporções](https://www.statsmodels.org/stable/generated/statsmodels.stats.proportion.confint_proportions_2indep.html)
