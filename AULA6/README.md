# Aula 06 — Unity Catalog, governança de dados e entrevista técnica

**Status:** material preparado; laboratório e revisão oral pendentes.
**Pré-requisitos:** aulas 01–05. Continuação do cenário fictício da rede de laboratórios.

## Materiais
- [Apresentação PowerPoint — 16 slides](Databricks_Aula_06.pptx)
- [Roteiro de 16 slides com notas](Slides_Aula_06.md)
- [Notebook importável no Databricks](Databricks_Aula_06_Lab.py)

## Objetivos
- Entender metastore, catálogo, esquema, tabela, view e volume.
- Distinguir governança (acesso, propriedade, descoberta, linhagem e auditoria) de armazenamento e processamento.
- Inspecionar metadados, histórico Delta, permissões visíveis e linhagem.
- Aplicar minimização de dados com uma view de indicadores.
- Consolidar as aulas anteriores em uma simulação de entrevista.

## Laboratório
Importe o arquivo .py como notebook e execute célula por célula no Databricks Free Edition, em um esquema de prática gravável do Unity Catalog. O laboratório é independente da aula 05; cria apenas objetos de nomes aula06_*, com dados fictícios. Antes de executar, confirme que esses nomes não pertencem a outro projeto. Não exige criação de contas, grupos, catálogos ou concessão efetiva de privilégios.

| Lab | Atividade | Evidência esperada |
|---|---|---|
| 1 | Contexto e namespace | Catálogo, esquema e usuário atuais |
| 2 | Criar tabela gerenciada de exemplo | 5 linhas e 365 exames |
| 3 | Metadados e descoberta | DESCRIBE, SHOW TABLES, comentários |
| 4 | View com dados minimizados | 3 unidades e 365 exames |
| 5 | Privilégios e menor acesso | SHOW GRANTS e matriz conceitual |
| 6 | Linhagem e histórico | Tabela → view; histórico Delta |
| 7 | Validação e entrevista | Reconciliação e respostas orais |

A view de exemplo omite identificadores de lotes e custos. Isso não constitui isolamento efetivo se o consumidor também tiver acesso à tabela base. Na Free Edition, disponibilidade de funções e cotas podem variar; a inspeção de permissões e linhagem depende do acesso existente. Não se deve conceder privilégios reais a grupos fictícios. Um teste efetivo de autorização requer outro principal autorizado e configuração apropriada. O notebook não foi executado no workspace: registre resultados, erros e correções durante a aula.

## Critérios de conclusão
- Explicar o nome de três níveis e distinguir tabela gerenciada de externa.
- Reconciliar a tabela base e os indicadores da view.
- Explicar a diferença entre SELECT, USE CATALOG, USE SCHEMA e MODIFY.
- Distinguir histórico de versão Delta, linhagem e auditoria de acessos.
- Responder às perguntas de entrevista sem confundir simulação com experiência profissional.

## Referências oficiais
- [Unity Catalog: gerenciamento de privilégios](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges)
- [Modelo de permissões](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/permissions-concepts)
- [Information schema](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-information-schema)
- [Linhagem](https://docs.databricks.com/aws/pt/data-governance/unity-catalog/data-lineage)
- [Limitações da Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)

O relatório de perguntas, respostas e resultados observados será produzido após a prática, como nas aulas anteriores.
