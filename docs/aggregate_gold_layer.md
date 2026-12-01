# Camada Gold (Atualizado - Metas Dinâmicas por Ano, Proveniência e 3 Estados)

O job `aggregate_gold_layer.py` lê o snapshot curado de alunos em
`silver/alunos_curado/` e calcula taxas ponderadas usando `peso_aluno`.
Os indicadores são produzidos por município, UF e Brasil, agrupados por ano,
rede, série e pela proveniência do dado (`_source`), garantindo a separação entre
dados oficiais (`basedosdados_bigquery`) e eventos simulados (`streaming_event`).

## Regra de cálculo

São considerados alunos com proficiência e peso amostral informados. Para cada
grupo, a taxa recalculada é:

`100 * soma(peso_aluno dos alfabetizados) / soma(peso_aluno)`

Os valores de `rede` permanecem conforme o dicionário oficial:

- `"2"`: Estadual
- `"3"`: Municipal
- `"5"`: Pública (Estadual e Municipal)

Os indicadores descritivos mantêm todas as redes que existirem nos dados. Nos
comparativos municipal, estadual e nacional, a rede `"3"` representa
`Municipal`; para comparar com a meta `Pública` de UF e Brasil, o job combina
os microdados das redes `"2"` (Estadual) e `"3"` (Municipal), soma os pesos e
os pesos dos alfabetizados e identifica o resultado derivado como rede `"5"`.
Assim, a taxa combinada é recalculada sobre os microdados e não é uma média
simples das taxas das redes.

## Meta Dinâmica e Variável-Alvo em 3 Estados

A comparação de desempenho deixou de utilizar um valor estático de 2030 e passou
a correlacionar a taxa recalculada diretamente com a **meta pactuada do ano vigente**
(`meta_alfabetizacao_YYYY` lida das tabelas `silver/metas_*`):

- **Meta do Ano (`meta_ano_vigente`)**:
  - `2024` → `meta_alfabetizacao_2024`
  - `2025` → `meta_alfabetizacao_2025`
  - `...`
  - `2030` → `meta_alfabetizacao_2030` (80.0%)

- **Cálculo do Gap**: `gap_para_meta = taxa_alfabetizacao_recalculada - meta_ano_vigente`

- **Status da Meta (`status_meta`) em 3 Estados**:
  1. `"Atingiu a Meta"`: quando `taxa_alfabetizacao_recalculada >= meta_ano_vigente`
  2. `"Não Atingiu a Meta"`: quando `taxa_alfabetizacao_recalculada < meta_ano_vigente`
  3. `"Sem Resultado Calculado"` ou `"Sem Meta Cadastrada"`: quando a taxa recalculada ou a meta do ano forem `NULL`.

As Feature Stores expõem `rotulo_alvo` com esse status derivado em 3 estados e incluem a coluna `_source` para suportar o treinamento de modelos preditivos com proveniência de dados.

## Saídas Gold

Cada dataset é gravado em Parquet no S3 e registrado no Glue Data Catalog:

| Tabela | Prefixo S3 | Conteúdo |
|---|---|---|
| `gold_indicadores_municipais` | `gold/gold_indicadores_municipais/` | Indicadores por município, ano, rede, série e `_source` |
| `gold_indicadores_uf` | `gold/gold_indicadores_uf/` | Indicadores por UF, ano, rede, série e `_source` |
| `gold_indicadores_brasil` | `gold/gold_indicadores_brasil/` | Indicadores nacionais por ano, rede, série e `_source` |
| `gold_desempenho_vs_metas` | `gold/gold_desempenho_vs_metas/` | Comparativo municipal com a meta do ano vigente |
| `gold_desempenho_vs_metas_uf` | `gold/gold_desempenho_vs_metas_uf/` | Comparativo estadual para a rede `"5"` com meta do ano |
| `gold_desempenho_vs_metas_brasil` | `gold/gold_desempenho_vs_metas_brasil/` | Comparativo nacional para a rede `"5"` com meta do ano |
| `gold_features_alfabetizacao` | `gold/gold_features_alfabetizacao/` | Feature Store municipal |
| `gold_features_alfabetizacao_uf` | `gold/gold_features_alfabetizacao_uf/` | Feature Store estadual |
| `gold_features_alfabetizacao_brasil` | `gold/gold_features_alfabetizacao_brasil/` | Feature Store nacional |

O manifesto em `auditoria/gold/` registra contagens totais e por nível, a versão da transformação (`2026-11-dynamic-target-3state-v2`) e os prefixos gerados.
