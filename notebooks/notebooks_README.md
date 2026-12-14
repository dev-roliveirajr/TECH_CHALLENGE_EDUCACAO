# Notebooks de inspeção e análise exploratória

Os notebooks incluem a simulação e validação das camadas Bronze e Silver no S3, a inspeção dos schemas Parquet da camada Bronze e a análise exploratória dos datasets Gold sincronizados para `data/`.

## Notebooks disponíveis

- `01_bronze_ingestion.ipynb`: executa e valida a ingestão Bronze das 8 entidades do BigQuery (`basedosdados.br_inep_avaliacao_alfabetizacao` + `basedosdados.br_bd_diretorios_brasil.municipio`), rotulagem `_source = 'basededados_bigquery'`, FinOps Multi-Cloud e inspeção Parquet no S3.
- `02_silver_processing.ipynb`: reproduz o processamento Silver com Delta Lake, preparando `silver_dim_municipio` (com `amazonia_legal` booleano e `_source_date_ref`), `silver_dim_uf`, `silver_alunos_curado` e os *Quality Gates* bloqueantes (`check_join_ratio`, `check_uniqueness` e `check_null_threshold`).
- `inspect_bronze_schemas.ipynb`: imprime o schema das oito entidades Bronze diretamente dos prefixos S3 e mede a correspondência e chaves duplicadas dos joins da Silver.
- `gold_analytics.ipynb`: análise exploratória dos quatro datasets Gold sincronizados em `data/`.

> **Ambiente:** utilize o kernel `.venv` do projeto com as credenciais AWS e o bucket configurados no `.env`.

## Como executar `gold_analytics.ipynb`

1. Execute a pipeline batch para gerar e sincronizar os datasets em `data/` (arquivos `.parquet` ignorados pelo `.gitignore`):

```bash
python src/pipeline_batch.py
```

2. Abra o notebook:

```bash
jupyter notebook notebooks/gold_analytics.ipynb
```

## Conteúdo de `gold_analytics.ipynb`

1. Carregamento separado dos comparativos Gold (`gold_desempenho_municipios.parquet`, `gold_desempenho_ufs.parquet`, `gold_desempenho_brasil.parquet`) e da Feature Store em nível de aluno (`gold_alunos_features.parquet`).
2. Status municipal em relação à meta pactuada do próprio ano (`status_meta_ano`).
3. Ranking de UFs na rede `"Pública"` com taxas recalculadas e metas anuais (`meta_alfabetizacao_ano`).
4. Evolução nacional das taxas e metas anuais disponíveis.
5. Distribuição municipal do gap para a meta anual (`gap_meta_ano_pp`).
6. Correlação entre variáveis descritivas em nível de aluno elegível (`proficiencia`, `peso_aluno`, indicadores municipais e estaduais), validando a ausência de colunas de meta/gap/status na Feature Store.

## Regras e limitações

- A taxa de alfabetização é calculada como média ponderada por `peso_aluno`.
- As metas variam por ano e geografia (`meta_alfabetizacao_YYYY`); 80% é exclusivamente a meta pactuada de 2030 (`meta_alfabetizacao_2030`).
- A meta pública de UF/Brasil compara com a taxa agregada das redes Estadual (`"2"`) e Municipal (`"3"`), identificada como rede `"5"` (`rede_descricao = "Pública"`).
- Metas são compartilhadas entre séries, mas taxa, gap e status permanecem separados por série.
- `_source` é mantido na Silver para rastreabilidade. A Gold agrega os registros ativos por chave analítica, sem separar taxas ou comparativos por proveniência; após um upsert, eventos válidos participam dos mesmos agregados.
- `gold_alunos_features` contém apenas alunos elegíveis (`proficiencia` e `peso_aluno` preenchidos, além de `ano`, `id_municipio`, `sigla_uf` e `rede` válidos). O notebook não constrói o dataset de treino nem define as features do modelo da Fase 3.
