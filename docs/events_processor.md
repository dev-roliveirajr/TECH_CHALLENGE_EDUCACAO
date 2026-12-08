### Processador de eventos streaming (events_processor.py)
O `events_processor.py` consome arquivos NDJSON enviados diretamente à landing zone de eventos no S3 (`bronze/events_raw_landing/`). Essa entrada opera via Spark Structured Streaming com `trigger(availableNow=True)`, checkpoints independentes por domínio e mecanismo avançado de **Quarentena / DLQ (Dead Letter Queue)** para isolar eventos com dados incorretos ou faltantes sem interromper o pipeline.

#### Contrato de entrada e geradores
Os geradores (`generate_alunos_events.py` e `generate_metas_events.py`) produzem payloads NDJSON marcados com a proveniência `_source = "streaming_event"`, particionados por `ref_ano`, `ref_mes` e `ref_dia`:

| Prefixo na landing | Domínio | Chave territorial | rede aceita | Proveniência (`_source`) |
| ------ | ------ | ------ | ------ | ------ |
| alunos/ | Alunos | id_municipio | Código oficial textual de "0" a "6" | `streaming_event` |
| meta_municipio/ | Município | id_municipio | "Municipal" | `streaming_event` |
| meta_uf/ | UF | sigla_uf | "Pública" | `streaming_event` |
| meta_brasil/ | Brasil | pais="Brasil" | "Pública" | `streaming_event` |

Eventos de meta devem usar `event_type="META_UPDATE"` e `meta_alfabetizacao_2030=80.0`. Os geradores gravam arquivos JSON Lines sob `bronze/events_raw_landing/{alunos|meta_municipio|meta_uf|meta_brasil}/`.

#### Pré-checagem, resiliência e quarentena (DLQ)
Antes de criar o contexto Spark, o processador verifica se há arquivos `.json` na landing zone. Quando não há arquivos novos, grava um manifesto `SKIPPED (No New Events)` e encerra com custo mínimo.

Com dados presentes, a leitura streaming utiliza a opção `mode("PERMISSIVE")` para evitar exceções fatais na desserialização do JSON. Em cada micro-lote (`foreachBatch`), os eventos passam por validação estrita de contrato:
* **Eventos Válidos de alunos:** São deduplicados por `id_aluno` e `ano`, ordenando por `event_time` decrescente e usando `event_id` decrescente como desempate; depois são normalizados pelo dicionário Bronze, enriquecidos com `sigla_uf` e `nome_municipio` da dimensão Silver e aplicados por `MERGE INTO` (upsert) no Delta Lake.
* **Eventos Válidos de metas:** São deduplicados e atualizados pelas chaves `id_municipio + ano + rede` (município), `sigla_uf + ano + rede` (UF) ou `ano + rede` (Brasil). A ordenação também usa `event_time` e, em caso de empate, `event_id`.
* **Eventos Inválidos (DLQ):** Registros com chaves nulas, ausência de proficiência/peso ou valores fora de domínio são isolados e gravados em Parquet na pasta de quarentena:
  * `s3://<bucket>/quarentena/eventos_invalidos/alunos/`
  * `s3://<bucket>/quarentena/eventos_invalidos/metas_{domain}/`
  Cada registro em quarentena recebe as colunas de auditoria `_quarantine_reason` e `_quarantined_at`.

#### Persistência na Silver Unificada
* **Alunos:** Eventos válidos são consolidados diretamente na tabela Delta Lake unificada `silver/alunos_curado/`, preservando `_source = "streaming_event"` e o contrato de colunas de [`silver_alunos_curado`](./quality_silver_layer.md#saídas-e-execução-sem-alterações). `sigla_uf` e `nome_municipio` vêm de `silver_dim_municipio`; as descrições categóricas vêm do dicionário Bronze. O processador mede a latência real de trânsito (`ingested_at - event_time`) e grava estatísticas (média, mínima e máxima em segundos).
* **Metas:** Eventos válidos são persistidos nas tabelas Delta harmonizadas da Silver:
  * `silver/metas_municipio/`
  * `silver/metas_uf/`
  * `silver/metas_brasil/`
  O `ano` é parte da chave de negócio da meta. A Gold associa uma meta apenas
  ao indicador do mesmo ano; colunas de metas futuras carregadas em um evento
  com `ano=2024` não criam, por si só, registros de meta para 2025 ou 2026.

#### Auditoria e Governança
Cada execução grava dois relatórios de auditoria na nuvem em `auditoria/events/ingestion_date=YYYY-MM-DD/run_id=.../`:
1. `manifest.json`: Registra a volumetria lida, contagens de eventos válidos e enviados para quarentena, métricas de latência e o status final do job (`SUCCEEDED`).
2. `quality_report.json`: Registra o resultado da regra `EVENTS-SCHEMA-CONTRACT-DLQ` e a taxa de isolamento em quarentena.

Quando há novos eventos válidos integrados à Silver, o job atualiza também o manifesto em `auditoria/silver/` para ativar a re-agregação incremental na Camada Gold.
