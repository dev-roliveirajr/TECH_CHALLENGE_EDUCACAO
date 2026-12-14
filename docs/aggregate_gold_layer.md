# Camada Gold

O job `aggregate_gold_layer.py` lê o snapshot curado de alunos em `silver/alunos_curado/`, a dimensão municipal enriquecida em `silver/dim_municipio/` e a dimensão estadual em `silver/dim_uf/`. Calcula indicadores ponderados, compara-os com as metas pactuadas por município, UF e Brasil, e publica a Feature Store em nível de aluno. Os indicadores são agregados pela chave analítica de negócio, sem separar os registros pelo valor de proveniência `_source`. A Silver mantém a proveniência dos registros ativos após os upserts.

## Elegibilidade e cálculo dos indicadores

São considerados alunos avaliados aqueles com `proficiencia` e `peso_aluno` informados. Além disso, aplicam-se regras obrigatórias de elegibilidade por granularidade de desempenho:

* **`gold_desempenho_municipios`:** exige `ano`, `id_municipio` e `rede` preenchidos (não nulos e não vazios).
* **`gold_desempenho_ufs`:** exige `ano`, `sigla_uf` e `rede` preenchidos.
* **`gold_desempenho_brasil`:** exige `ano` e `rede` preenchidos.
* **`gold_alunos_features`:** exige aluno avaliado (`proficiencia` e `peso_aluno` não nulos) com `ano`, `id_municipio`, `sigla_uf` e `rede` preenchidos.

Para cada grupo agregado, a taxa recalculada é:

`100 * soma(peso_aluno dos alfabetizados) / soma(peso_aluno)`

`total_alunos_alfabetizados` conta, nesse mesmo conjunto de alunos avaliados, as linhas cujo campo `alfabetizado` é `"Sim"`, `"1"` ou `"true"`.

Os valores de referência publicados pelo Inep (`taxa_alfabetizacao_oficial_inep`) vêm de `taxa_alfabetizacao_municipio` em `silver_dim_municipio` (nível municipal) e `taxa_alfabetizacao_uf` em `silver_dim_uf` (nível estadual); essas métricas não são duplicadas na tabela `silver_alunos_curado`.

A validação cruzada (`check_cross_validation` em `_validate_indicators`) compara `taxa_alfabetizacao_recalculada` contra `taxa_alfabetizacao_oficial_inep` no nível municipal com tolerância máxima de `2.0%` e `raise_on_failure=True`, **bloqueando a gravação Gold** em caso de divergência acima do limiar.

Para o comparativo público de UF e Brasil, o job agrega as redes Estadual (`"2"`) e Municipal (`"3"`) a partir dos microdados e identifica o resultado como rede `"5"` (`rede_descricao = "Pública"`). Assim, a taxa combinada é recalculada sobre os pesos dos alunos, não como média simples das taxas das redes.

## Comparação com metas anuais

Cada resultado é comparado com a coluna da meta correspondente ao seu ano (`meta_alfabetizacao_YYYY`), à geografia e à rede. A rede `"Municipal"` das metas municipais é normalizada para `"3"`; `"Pública"` e `"Pública (Estadual e Municipal)"` nas metas de UF/Brasil correspondem a `"5"`. O código `"6"`, que inclui Federal, não é intercambiável com `"5"`.

As metas não têm granularidade de série. Por isso, o join usa apenas ano, rede e geografia, sem incluir série ou `_source`. Metas duplicadas para essa chave interrompem o processamento para evitar multiplicação de linhas.

O campo `ano` da linha Silver também faz parte da chave do join. Uma linha de meta com `ano = 2024` não atende a um indicador de 2025, mesmo que contenha `meta_alfabetizacao_2025`; para comparar 2025, é necessário um registro de meta com `ano = 2025`, além da geografia e rede correspondentes.

As tabelas `gold_desempenho_municipios`, `gold_desempenho_ufs` e `gold_desempenho_brasil` expõem as descrições nominais (`rede_descricao`, `serie_descricao`) no lugar dos códigos numéricos e incluem:

`meta_alfabetizacao_ano`, `meta_alfabetizacao_2030`, `gap_meta_ano_pp`, `gap_meta_2030_pp`, `status_meta_ano` e `status_meta_2030`.

Não há fallback para uma meta fixa, para a meta de 2030 ou para a taxa publicada. Se a tabela for lida corretamente, mas não houver meta para a chave/ano, `meta_alfabetizacao_ano` e `gap_meta_ano_pp` ficam nulos. Uma falha ao ler qualquer uma das três tabelas Silver de metas interrompe o job com erro explícito.

Os campos `status_meta_ano` e `status_meta_2030` distinguem quatro estados:

* `"Sem Resultado Calculado"`: taxa recalculada nula;
* `"Sem Meta Cadastrada"`: taxa presente e meta ausente;
* `"Atingiu a Meta"`: taxa maior ou igual à meta;
* `"Não Atingiu a Meta"`: taxa menor que a meta.

O manifesto Gold registra, por município, UF e Brasil, as linhas de metas lidas, as linhas comparadas, as correspondências e as linhas sem meta correspondente.

## Separação entre features e resultados (`gold_alunos_features`)

As tabelas `gold_desempenho_*` guardam as saídas analíticas agregadas da comparação, incluindo taxa, meta, gap e status. A tabela `gold_alunos_features` preserva o grão individual do aluno elegível com chaves, variáveis descritivas e indicadores contextuais de município/UF (`taxa_alfabetizacao_municipio`, `media_portugues_municipio`, `taxa_alfabetizacao_uf`, `media_portugues_uf`), sem incluir `taxa_alfabetizacao_recalculada`, metas, gaps ou status. Isso evita publicar o resultado da comparação dentro da mesma tabela de features.

A Fase 2 armazena os datasets Gold para uso futuro na Fase 3. Ela não desloca registros para `t-1`, não descarta anos por falta de histórico e não monta exemplos de treino. A seleção de features, a estratégia temporal e o dataset individual de modelagem ficam para a Fase 3.

## Saídas Gold

Cada dataset é gravado em Parquet no S3 e registrado no Glue Data Catalog:

| Tabela | Prefixo S3 | Conteúdo |
| :--- | :--- | :--- |
| `gold_desempenho_municipios` | `gold/gold_desempenho_municipios/` | Indicadores e comparativos municipais com `rede_descricao` e `serie_descricao` |
| `gold_desempenho_ufs` | `gold/gold_desempenho_ufs/` | Indicadores e comparativos estaduais com `rede_descricao` e `serie_descricao` |
| `gold_desempenho_brasil` | `gold/gold_desempenho_brasil/` | Indicadores e comparativos nacionais com `rede_descricao` e `serie_descricao` |
| `gold_alunos_features` | `gold/gold_alunos_features/` | Feature Store em nível de aluno elegível enriquecida com indicadores municipais e estaduais, sem resultados de comparação |

Os orquestradores locais (`pipeline_batch.py` e `pipeline_events.py`) sincronizam esses quatro datasets para `data/*.parquet` (arquivos ignorados no `.gitignore`).

O manifesto em `auditoria/gold/` registra a versão da transformação (`2026-12-gold-desempenho-alunos-features-v9`), as contagens (`output_rows_by_dataset`), a validação cruzada e os prefixos publicados. Uma mudança nessa versão força a reconstrução dos datasets e a atualização das definições no Glue Data Catalog (`DROP TABLE IF EXISTS` + `CREATE TABLE IF EXISTS`), mesmo quando a Silver estiver inalterada.
