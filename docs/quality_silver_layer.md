# Camada Silver

Este documento descreve o processamento das entidades Bronze, as transformações da Camada Silver e os contratos de entrada e saída do job AWS Glue `quality_silver_layer.py`.

## Entradas
O job lê o manifesto Bronze mais recente em `auditoria/bronze/ingestion_date=*/run_id=*/manifest.json`. O manifesto precisa ter status `SUCCEEDED`, registrar as sete entidades esperadas e apontar para prefixos no bucket configurado:
* `alunos`
* `uf`
* `municipio`
* `meta_alfabetizacao_brasil`
* `meta_alfabetizacao_uf`
* `meta_alfabetizacao_municipio`
* `dicionario`

Entidades com status `SUCCEEDED` ou `SKIPPED (Already Up-to-Date)` são aceitas. O job lê somente os prefixos informados no manifesto. Manifesto ausente, inválido ou incompleto, e falhas de acesso ou leitura interrompem a execução.

## Processamento
Para cada entidade, o job registra schema, uma amostra limitada a cinco linhas, volume, nulos por coluna e duplicidades exatas e por chave de negócio. O cálculo dos nulos é feito em uma agregação por tabela. Quando existem duplicidades por chave, aplica `deduplicate_by_window` de `quality_lib.py`, ordenando por `_ingested_at` e `proficiencia` quando essas colunas estão disponíveis.

As chaves usadas para identificar duplicidades são:

| Entidade | Chaves |
| :--- | :--- |
| `alunos` | `id_aluno`, `id_municipio`, `ano`, `rede`, `serie` |
| `municipio` | `id_municipio`, `ano`, `rede`, `serie` |
| `uf` | `sigla_uf`, `ano`, `rede`, `serie` |
| `meta_alfabetizacao_brasil` | `ano`, `rede` |
| `meta_alfabetizacao_uf` | `sigla_uf`, `ano`, `rede` |
| `meta_alfabetizacao_municipio` | `id_municipio`, `ano`, `rede` |
| `dicionario` | `id_tabela`, `nome_coluna`, `chave` |

O job realiza as seguintes transformações e padronizações:
1. **Derivação Territorial:** Deriva `sigla_uf` dos dois primeiros dígitos de `id_municipio` caso a coluna não esteja presente.
2. **Preservação de Linhagem (`_source`):** A coluna de rastreabilidade nativa `_source` (`batch_bigquery` para lote oficial vs. `streaming_event` para streaming) é estritamente mantida no dataset curado de alunos, garantindo a filtragem e segregação segura de fontes.
3. **Padronização de Chave (`rede`):** Aplica um de-para padronizador na dimensão `meta_alfabetizacao_municipio` convertendo rótulos em texto (`"Municipal"`, `"Estadual"`, `"Federal"`, `"Pública"`) nos respectivos códigos numéricos do Inep/Saeb (`"3"`, `"2"`, `"1"`, `"7"`), corrigindo o alinhamento relacional no `LEFT JOIN`.
4. **Preservação de Metas Brutas:** Remove metadados das dimensões e realiza junções à esquerda (`LEFT JOIN`). Mantém intactas todas as colunas brutas de metas anuais (`meta_alfabetizacao_2024` a `2030`) sem aplicar classificações de status na Silver, transferindo a comparação dinâmica ano a ano e o cálculo do terceiro estado (`"Sem Meta Cadastrada"`) para a Camada Gold. Valores nulos de proficiência e peso do aluno são preservados conforme regras do Saeb.
5. **Quality Gate (Trava Bloqueante):** A taxa de correspondência municipal é calculada a partir de uma coluna auxiliar vinda da dimensão municipal. O limiar é configurado por `JOIN_MATCH_THRESHOLD` (padrão `95.0%`). Caso a taxa fique abaixo do limiar, `BLOCK_ON_QUALITY_FAILURE` (padrão `true`) lança uma exceção `ValueError`, interrompendo o pipeline e impedindo a publicação de dados inconsistentes.

## Saídas e execução sem alterações
O conjunto curado é gravado em `s3://<bucket>/silver/alunos_curado/`, no formato Delta Lake. Se o destino Delta já existir, o job executa **`MERGE INTO` (Upsert por `id_aluno` e `ano`)**; caso contrário, cria a tabela inicial. O dataset é registrado como `silver_alunos_curado` no Glue Data Catalog, no banco configurado por `GLUE_DATABASE_NAME`.

Quando todas as entidades Bronze estão como `SKIPPED (Already Up-to-Date)` e o destino Delta existe, o job mantém a Silver sem ler as tabelas e grava um manifesto com status `SKIPPED (Already Up-to-Date)`. Nos demais casos, grava um manifesto de sucesso em `auditoria/silver/ingestion_date=<data>/run_id=<execução>/manifest.json`, com contagens de entrada e saída, quantidade de correspondências municipais, taxa de correspondência, status do gate de qualidade e caminho de saída.

Falhas ao registrar a tabela no catálogo ou gravar o manifesto são propagadas
como falhas do job. O módulo `src/common/manifest_lib.py` é distribuído ao Glue
junto aos demais arquivos Python usados pelo job.
