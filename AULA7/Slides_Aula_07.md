# Aula 07 — roteiro de apresentação (16 slides)
Formato Markdown, com notas para explicação oral. Todos os dados são simulados.

## 01 — Do pipeline à decisão
- Experimentação como ponte entre engenharia e ciência de dados.
- Pergunta: mudar a campanha aumenta conversões?
> Nota: retomar Bronze/Silver/Gold e ETL das aulas anteriores; um modelo preditivo não é automaticamente um experimento causal.

## 02 — O que é teste A/B
- A: controle; B: tratamento.
- Unidade: cliente; desfecho: conversão 0/1 em janela fixa.
> Nota: alterar apenas o fator de interesse e manter as demais condições comparáveis.

## 03 — Protocolo antes dos dados
- Métrica primária: clientes convertidos / clientes atribuídos.
- Definir população elegível, janela, MDE e guardrails (custo, reclamações).
> Nota: não trocar métrica ou janela após ver o resultado.

## 04 — Hipóteses
- H0: p_B − p_A = 0.
- H1: p_B − p_A ≠ 0 (bilateral).
- Alfa = 5%.
> Nota: um teste bilateral permite detectar piora também.

## 05 — Erros e poder
- Tipo I: rejeitar H0 verdadeira; tipo II: não rejeitar H0 falsa.
- Poder = 1 − beta; meta 80%.
> Nota: p-valor não mede a probabilidade de cometer erro após observar os dados.

## 06 — Dimensionamento
- Baseline 8%, MDE 1,5 pp, alfa 5%, poder 80%, alocação 1:1.
- Calcular n antes do experimento.
> Nota: taxas mais raras e efeitos menores podem exigir amostras maiores.

## 07 — Randomização
- 20 mil IDs únicos; sorteio com semente fixa; 10 mil em cada braço.
- Uma única atribuição por cliente.
> Nota: semente para reprodução didática; em produção, alocação persistida e auditável.

## 08 — Arquitetura Medalhão
- Bronze: atribuições e conversões brutas.
- Silver: validação e deduplicação auditável.
- Gold: indicadores por braço.
> Nota: manter atribuições originais; não excluir não convertidos, nem filtrar por comportamento pós-tratamento.

## 09 — Qualidade e reconciliação
- Verificar IDs, domínio A/B, desfechos binários, duplicatas.
- Conferir totais Bronze/Silver/rejeitados e Gold.
> Nota: contaminação, ausência de dados e perdas seletivas podem invalidar causalidade; abortar a análise se houver rejeitados neste cenário.

## 10 — Métricas
- Exemplo: A = 800/10.000 = 8%; B = 950/10.000 = 9,5%.
- Diferença: +1,5 pp; uplift relativo: +18,75%.
> Nota: exemplo fixo; resultados sorteados no notebook podem ser diferentes.

## 11 — Teste z de duas proporções
- Comparar diferença observada com erro padrão sob H0.
- Usar proporção combinada sob H0; aproximação normal com contagens suficientes.
> Nota: estatística z padroniza a diferença; pressupõe unidades independentes.

## 12 — p-valor
- Probabilidade, sob H0 e pressupostos, de uma estatística tão ou mais extrema.
- Se p < alfa, rejeitar H0; caso contrário, não rejeitar.
> Nota: não significa probabilidade de H0 verdadeira nem prova ausência de efeito.

## 13 — Intervalo de confiança
- IC 95% aproximado da diferença com erro padrão não combinado.
- Exibir efeito em pontos percentuais e intervalo.
> Nota: em repetições, 95% dos intervalos construídos pelo procedimento cobrem o parâmetro, sob pressupostos.

## 14 — Decisão de negócio
- Significância, magnitude, incerteza, custo e guardrails.
- Benefício incremental estimado = diferença × público × margem − custo incremental.
> Nota: uma diferença estatística pode ser economicamente irrelevante; MDE é parâmetro de planejamento, não necessariamente limiar de decisão.

## 15 — Dashboard e limitações
- Mostrar contagens, taxas, efeito, IC e p-valor.
- Evitar peeking, múltiplas comparações não ajustadas e vazamento entre braços.
> Nota: não extrapolar a simulação para clientes reais; avaliar SRM em randomização não balanceada fixa.

## 16 — Revisão e entrevistas
1. Por que randomizar por cliente?
2. Como definir tamanho da amostra?
3. Qual a diferença entre p-valor e IC?
4. Por que não interromper o teste quando p < 0,05?
5. O que fazer se B melhora conversão mas piora margem?
6. Como auditar a qualidade Bronze/Silver/Gold?
> Nota: pedir explicações com palavras próprias; relatório será escrito após a aula.
