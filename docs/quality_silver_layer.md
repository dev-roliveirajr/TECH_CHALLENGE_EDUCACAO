# Camada Silver

Este documento descreve o processamento das entidades Bronze, as transformações da Camada Silver e os contratos de entrada e saída do job AWS Glue `quality_silver_layer.py`.

## Entradas

O job lê o manifesto Bronze mais recente em `auditoria/bronze/ingestion_date=*/run_id=*/manifest.json`. O manifesto precisa ter status `SUCCEEDED`, registrar as oito entidades esperadas e apontar para prefixos no bucket configurado:

* `alunos`
* `uf`
* `municipio`
* `meta_alfabetizacao_brasil`
* `meta_alfabetizacao_uf`
* `meta_alfabetizacao_municipio`
* `dicionario`
* `diretorios_brasil_municipio`

Entidades com status `SUCCEEDED` ou `SKIPPED (Already Up-to-Date)` são aceitas. O job lê somente os prefixos informados no manifesto. Manifesto ausente, inválido ou incompleto, e falhas de acesso ou leitura interrompem a execução.

## Processamento

Para cada entidade, o job registra schema, uma amostra limitada a cinco linhas, volume, nulos por coluna e duplicidades exatas e por chave de negócio. O cálculo dos nulos é feito em uma agregação por tabela. Quando existem duplicidades por chave, aplica `deduplicate_by_window` de `quality_lib.py`, ordenando por `_ingested_at` e `proficiencia` quando essas colunas estão disponíveis. Duplicidades em `diretorios_brasil_municipio` bloqueiam o job; as linhas de `dicionario` são preservadas para detectar mapeamentos conflitantes.

As chaves usadas para identificar duplicidades são:

| Entidade | Chaves |
| :--- | :--- |
| `alunos` | `id_aluno`, `id_municipio`, `id_escola`, `ano`, `rede`, `serie` |
| `municipio` | `id_municipio`, `ano`, `rede`, `serie` |
| `uf` | `sigla_uf`, `ano`, `rede`, `serie` |
| `meta_alfabetizacao_brasil` | `ano`, `rede` |
| `meta_alfabetizacao_uf` | `sigla_uf`, `ano`, `rede` |
| `meta_alfabetizacao_municipio` | `id_municipio`, `ano`, `rede` |
| `dicionario` | `id_tabela`, `nome_coluna`, `chave` |
| `diretorios_brasil_municipio` | `id_municipio` |

O job realiza as seguintes transformações e padronizações:

1. **Atributos Territoriais:** `sigla_uf` e os nomes territoriais são obtidos do cadastro de diretórios, enriquecido por `id_municipio`.

2. **Preservação de Linhagem (`_source`):** A coluna de rastreabilidade nativa `_source` (`basededados_bigquery` para lote oficial vs. `streaming_event` para streaming) é estritamente mantida no dataset curado de alunos, garantindo a filtragem e segregação segura de fontes.

3. **Dimensão Municipal (`silver_dim_municipio`):** Padroniza `rede_descricao` e `serie_descricao` via dicionário e faz um `LEFT JOIN` entre `municipio` e `diretorios_brasil_municipio` por `id_municipio`. A dimensão de diretórios precisa ter no máximo uma linha por código municipal; duplicidades bloqueiam o job para impedir multiplicação de linhas. A coluna `amazonia_legal` é convertida para `boolean` (`1` → `true`, `0` → `false`, preservando nulos) e a data de referência é gravada em `_source_date_ref`. O resultado enriquecido é publicado em `silver/dim_municipio/`.

| Campo enriquecido / padronizado | Campo de origem | Tipo |
| :--- | :--- | :--- |
| `rede_descricao` | `rede` + `dicionario` | string |
| `serie_descricao` | `serie` + `dicionario` | string |
| `nome_municipio` | `nome` | string |
| `capital_uf` | `capital_uf` | long |
| `ddd` | `ddd` | string |
| `sigla_uf` | `sigla_uf` | string |
| `nome_uf` | `nome_uf` | string |
| `nome_regiao` | `nome_regiao` | string |
| `amazonia_legal` | `amazonia_legal` (`1`/`0`) | boolean |
| `centroide` | `centroide` | string |
| `_source_date_ref` | `ref_ano`, `ref_mes`, `ref_dia` | date |

4. **Dimensão Estadual (`silver_dim_uf`):** Padroniza `rede_descricao` (com alias `"Pública"` → `"5"`) e `serie_descricao` via dicionário, enriquece `nome_uf` e `nome_regiao` a partir de `diretorios_brasil_municipio` e publica o resultado em `silver/dim_uf/` com `_ingested_at`, `_source`, `_source_date_ref` e `_processed_silver_at`.

5. **Alunos Curados (`silver_alunos_curado`):** Faz `LEFT JOIN` dos alunos com o lookup geográfico da dimensão municipal por `id_municipio`, acrescentando `sigla_uf` e `nome_municipio`. A saída mantém somente as colunas do contrato documentado abaixo; indicadores municipais/estaduais e metas ficam nas respectivas tabelas Silver, não são replicados em cada aluno.

6. **Padronização pelo Dicionário:** Usa `dicionario` para preservar a chave numérica e acrescentar a descrição nominal em `rede_descricao`, `serie_descricao`, `presenca_descricao`, `preenchimento_caderno_descricao` e `alfabetizado_descricao`. Valores não nulos sem correspondência ou mapeamentos ambíguos interrompem a execução.

7. **Preservação de Metas Brutas:** Mantém intactas as colunas anuais (`meta_alfabetizacao_2024` a `2030`) nas tabelas Silver de metas, acrescentando `_source_date_ref` (derivada de `ref_ano`, `ref_mes` e `ref_dia`), `_source` e `_processed_silver_at`. A comparação dinâmica ano a ano e o cálculo do estado `"Sem Meta Cadastrada"` ficam na Camada Gold. Valores nulos de proficiência e peso do aluno (esperados para alunos ausentes) são preservados.

8. **Quality Gates (Travas Bloqueantes em `quality_report.json`):** O relatório de qualidade é persistido em `auditoria/silver/ingestion_date=<data>/run_id=<execução>/quality_report.json` antes de qualquer gravação Silver. Se qualquer regra bloqueante falhar (`status == "FAIL"`), a publicação é interrompida com `ValueError`:

* `SILVER-MUNICIPALITY-MATCH-RATIO`: proporção de alunos com correspondência na dimensão municipal (limiar `JOIN_MATCH_THRESHOLD`, padrão `95.0%`).
* `SILVER-JOIN-CARDINALITY`: garante que os joins dimensionais não multipliquem linhas de alunos.
* `SILVER-STUDENTS-UNIQUENESS`: valida zero duplicidades na chave de upsert `(id_aluno, ano)`.
* `SILVER-STUDENTS-NULL-THRESHOLD`: valida `0.0%` de nulos nas colunas estruturais (`id_aluno`, `ano`, `serie`, `alfabetizado`) e até `1.0%` em `id_municipio` e `rede`.
* `SILVER-OFFICIAL-TARGET-CONTRACT`: garante o contrato e o mapeamento de dicionário das tabelas de metas oficiais.

## Saídas e execução sem alterações

O conjunto curado é gravado em `s3://<bucket>/silver/alunos_curado/`, no formato Delta Lake e registrado como `silver_alunos_curado`. O esquema da saída tem exatamente estas colunas:

| Coluna | Tipo |
| :--- | :--- |
| `ano` | int |
| `id_aluno` | string |
| `id_municipio` | string |
| `id_escola` | string |
| `rede` | int |
| `rede_descricao` | string |
| `serie` | int |
| `serie_descricao` | string |
| `caderno` | int |
| `presenca` | int |
| `presenca_descricao` | string |
| `preenchimento_caderno` | int |
| `preenchimento_caderno_descricao` | string |
| `alfabetizado` | int |
| `alfabetizado_descricao` | string |
| `proficiencia` | decimal(10,2) |
| `peso_aluno` | decimal(12,6) |
| `sigla_uf` | string |
| `nome_municipio` | string |
| `_source_date_ref` | date |
| `_source` | string |
| `_ingested_at` | timestamp |
| `_processed_silver_at` | timestamp |

`_source_date_ref` é montada a partir de `ref_ano`, `ref_mes` e `ref_dia` no fato de alunos, nas dimensões municipal e estadual e nas três tabelas de metas oficiais (`silver_metas_municipio`, `silver_metas_uf` e `silver_metas_brasil`).

Se o esquema Delta existente divergir do contrato, o job o regrava com o snapshot oficial da Bronze e substitui os registros que estavam no destino; quando o esquema já estiver alinhado, atualiza os alunos por `id_aluno` e `ano`. O processador de eventos também projeta os registros para esse mesmo contrato.

As dimensões enriquecidas são gravadas em Delta Lake e registradas no Glue Data Catalog como `silver_dim_municipio` (`silver/dim_municipio/`) e `silver_dim_uf` (`silver/dim_uf/`).

As metas oficiais também são gravadas em Delta e registradas no catálogo: `silver_metas_municipio` (`silver/metas_municipio/`), `silver_metas_uf` (`silver/metas_uf/`) e `silver_metas_brasil` (`silver/metas_brasil/`).

### Unicidade da chave do upsert

O `MERGE` de alunos exige no máximo uma linha ativa por `id_aluno + ano`. Essa unicidade é validada automaticamente pelo gate bloqueante `SILVER-STUDENTS-UNIQUENESS` a cada execução batch e pode ser auditada no Athena com a consulta agregada abaixo:

```sql
WITH key_counts AS (
    SELECT id_aluno, ano, COUNT(*) AS row_count
    FROM "tc-alfabetizacao_db"."silver_alunos_curado"
    GROUP BY id_aluno, ano
),
duplicate_stats AS (
    SELECT
        COALESCE(SUM(CASE WHEN row_count > 1 THEN 1 ELSE 0 END), 0) AS duplicate_key_groups,
        COALESCE(SUM(CASE WHEN row_count > 1 THEN row_count - 1 ELSE 0 END), 0) AS excess_rows,
        COALESCE(MAX(CASE WHEN row_count > 1 THEN row_count ELSE 0 END), 0) AS max_rows_per_duplicate_key
    FROM key_counts
),
null_stats AS (
    SELECT COUNT(*) AS rows_with_null_key
    FROM "tc-alfabetizacao_db"."silver_alunos_curado"
    WHERE id_aluno IS NULL OR ano IS NULL
)
SELECT *
FROM duplicate_stats
CROSS JOIN null_stats;
```

Quando todas as entidades Bronze estão como `SKIPPED (Already Up-to-Date)`, o destino Delta existe e `SILVER_TRANSFORM_VERSION` (`2026-12-dimensional-student-contract-v6`) não mudou, o job mantém a Silver sem ler as tabelas e grava um manifesto com status `SKIPPED (Already Up-to-Date)`. Nos demais casos, grava o manifesto de sucesso em `auditoria/silver/ingestion_date=<data>/run_id=<execução>/manifest.json`.

Falhas ao registrar a tabela no catálogo ou gravar o manifesto são propagadas como falhas do job. Os módulos `src/common/manifest_lib.py` e `src/common/quality_lib.py` são distribuídos ao Glue junto aos demais arquivos Python usados pelo job.
