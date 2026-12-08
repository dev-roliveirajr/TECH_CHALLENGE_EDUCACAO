# Camada Gold

O job `aggregate_gold_layer.py` lê o snapshot curado de alunos em
`silver/alunos_curado/` e a dimensão municipal enriquecida em
`silver/dim_municipio/`. Calcula indicadores ponderados por município, UF e
Brasil. Os indicadores são agregados pela chave analítica de negócio, sem
separar os registros pelo valor de proveniência `_source`. A Silver mantém a
proveniência dos registros ativos após os upserts.

## Cálculo dos indicadores

São considerados alunos com proficiência e peso amostral informados. Para cada
grupo, a taxa recalculada é:

`100 * soma(peso_aluno dos alfabetizados) / soma(peso_aluno)`

`total_alunos_alfabetizados` conta, nesse mesmo conjunto de alunos avaliados,
as linhas cujo campo `alfabetizado` é `"Sim"`, `"1"` ou `"true"`.

Os dados oficiais usados na validação cruzada municipal vêm de
`taxa_alfabetizacao_municipio` em `silver_dim_municipio`; essa métrica não é
duplicada em cada linha de `silver_alunos_curado`.

Os indicadores descritivos preservam as redes existentes. Para o comparativo
público de UF e Brasil, o job agrega as redes Estadual (`"2"`) e Municipal
(`"3"`) a partir dos microdados e identifica o resultado como rede `"5"`.
Assim, a taxa combinada é recalculada sobre os pesos dos alunos, não como média
simples das taxas das redes.

## Comparação com metas anuais

Cada resultado é comparado com a coluna da meta correspondente ao seu ano
(`meta_alfabetizacao_YYYY`), à geografia e à rede. A rede `"Municipal"` das metas
municipais é normalizada para `"3"`; `"Pública"` e
`"Pública (Estadual e Municipal)"` nas metas de UF/Brasil correspondem a `"5"`.
O código `"6"`, que inclui Federal, não é intercambiável com `"5"`.

As metas não têm granularidade de série. Por isso, o join usa apenas ano, rede
e geografia, sem incluir série ou `_source`. Cada série mantém sua própria taxa,
gap e status contra a mesma meta. A proveniência não é uma chave de negócio:
metas atualizadas por upsert continuam válidas para os indicadores da mesma
geografia, rede e ano. Metas duplicadas para essa chave interrompem o
processamento para evitar multiplicação de linhas.

O campo `ano` da linha Silver também faz parte da chave do join. Uma linha de
meta com `ano = 2024` não atende a um indicador de 2025, mesmo que contenha
`meta_alfabetizacao_2025`; para comparar 2025, é necessário um registro de meta
com `ano = 2025`, além da geografia e rede correspondentes.

`gold_indicadores_municipais` também inclui as metas anuais e de 2030, os gaps
em pontos percentuais (`taxa_alfabetizacao_recalculada - meta`) e os status
correspondentes: `meta_alfabetizacao_ano`, `meta_alfabetizacao_2030`,
`gap_meta_ano_pp`, `status_meta_ano`, `gap_meta_2030_pp` e
`status_meta_2030`. Metas e gaps são preenchidos para a rede municipal
(`rede = "3"`); nas demais redes ficam nulos. Os status são calculados para
todas as redes a partir da taxa e da meta: sem taxa resulta em
`"Sem Resultado Calculado"`; com taxa e sem meta, em `"Sem Meta Cadastrada"`.
`total_alunos_alfabetizados` é mantido para todas as redes.

Não há fallback para uma meta fixa, para a meta de 2030 ou para a taxa publicada.
Se a tabela for lida corretamente, mas não houver meta para a chave/ano, a meta
fica nula. Uma falha ao ler qualquer uma das três tabelas Silver de metas
interrompe o job com erro explícito.

`gap_para_meta` é calculado como
`taxa_alfabetizacao_recalculada - meta_ano_vigente` somente quando ambos os
valores existem. `status_meta` distingue:

- `"Sem Resultado Calculado"`: taxa recalculada nula;
- `"Sem Meta Cadastrada"`: taxa presente e meta ausente;
- `"Atingiu a Meta"`: taxa maior ou igual à meta;
- `"Não Atingiu a Meta"`: taxa menor que a meta.

O manifesto Gold registra, por município, UF e Brasil, as linhas de metas lidas,
as linhas comparadas, as correspondências e as linhas sem meta correspondente.

## Separação entre features e resultados

As tabelas `gold_desempenho_vs_metas*` guardam as saídas analíticas da
comparação, incluindo taxa, meta, gap e `status_meta`. As tabelas
`gold_features_*` preservam chaves e variáveis descritivas, mas não incluem
taxa recalculada, meta, gap, status ou `rotulo_alvo`. Isso evita publicar o
resultado da comparação dentro da mesma tabela de features.

A Fase 2 armazena os datasets Gold para uso futuro na Fase 3. Ela não desloca
registros para `t-1`, não descarta anos por falta de histórico e não monta
exemplos de treino. A seleção de features, a estratégia temporal e o dataset
individual de modelagem ficam para a Fase 3.

## Saídas Gold

Cada dataset é gravado em Parquet no S3 e registrado no Glue Data Catalog:

| Tabela | Prefixo S3 | Conteúdo |
|---|---|---|
| `gold_indicadores_municipais` | `gold/gold_indicadores_municipais/` | Indicadores por município, ano, rede e série |
| `gold_indicadores_uf` | `gold/gold_indicadores_uf/` | Indicadores por UF, ano, rede e série |
| `gold_indicadores_brasil` | `gold/gold_indicadores_brasil/` | Indicadores nacionais por ano, rede e série |
| `gold_desempenho_vs_metas` | `gold/gold_desempenho_vs_metas/` | Comparativo municipal com a meta do ano |
| `gold_desempenho_vs_metas_uf` | `gold/gold_desempenho_vs_metas_uf/` | Comparativo de UF para a rede `"5"` |
| `gold_desempenho_vs_metas_brasil` | `gold/gold_desempenho_vs_metas_brasil/` | Comparativo nacional para a rede `"5"` |
| `gold_features_alfabetizacao` | `gold/gold_features_alfabetizacao/` | Features descritivas municipais, sem resultados de comparação |
| `gold_features_alfabetizacao_uf` | `gold/gold_features_alfabetizacao_uf/` | Features descritivas por UF, sem resultados de comparação |
| `gold_features_alfabetizacao_brasil` | `gold/gold_features_alfabetizacao_brasil/` | Features descritivas nacionais, sem resultados de comparação |

O manifesto em `auditoria/gold/` registra a versão da transformação
(`2026-12-municipal-indicator-status-fallback-v7`), as contagens, a validação cruzada
e os prefixos publicados. Uma mudança nessa versão força a reconstrução dos
datasets e a atualização das definições no Glue Data Catalog, mesmo quando a
Silver estiver inalterada. A atualização do catálogo preserva os arquivos
Parquet nos respectivos prefixos S3.
