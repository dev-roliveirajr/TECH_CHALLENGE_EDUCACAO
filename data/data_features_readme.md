# 📂 Datasets Analíticos e Feature Store — Camada Gold

Esta pasta armazena localmente os conjuntos de dados consolidados da **Camada Gold**, sincronizados sob demanda a partir do Amazon S3 pelos orquestradores (`src/pipeline_batch.py` e `src/pipeline_events.py`).

> **Nota sobre versionamento (`.gitignore`):** Os arquivos `.parquet` gravados diretamente em `data/` (especialmente `gold_alunos_features.parquet`, que ultrapassa 100 MB por conter os microdados em nível de aluno) são **artefatos gerados e ignorados pelo Git** via `.gitignore`. A fonte persistente dos dados fica no Amazon S3 (`s3://<bucket>/gold/`), sendo populada localmente ao executar a pipeline.

Os dados são persistidos em arquivo único no formato **Apache Parquet (Snappy)**, otimizados para leitura em Pandas, PySpark, Polars ou DuckDB.

---

## 📊 Datasets Disponíveis

### Comparativos de Desempenho vs. Metas Oficiais

* `gold_desempenho_municipios.parquet`: indicadores ponderados e comparativos por município (`id_municipio`, `sigla_uf`, `ano`, `rede_descricao`, `serie_descricao`).
* `gold_desempenho_ufs.parquet`: indicadores ponderados e comparativos por UF (`sigla_uf`, `ano`, `rede_descricao`, `serie_descricao`), incluindo a rede consolidada `"Pública"` (Estadual + Municipal).
* `gold_desempenho_brasil.parquet`: indicadores ponderados e comparativos nacionais (`ano`, `rede_descricao`, `serie_descricao`), incluindo a rede consolidada `"Pública"`.

Os comparativos contêm `meta_alfabetizacao_ano`, `meta_alfabetizacao_2030`, `gap_meta_ano_pp`, `gap_meta_2030_pp`, `status_meta_ano` e `status_meta_2030`, calculados contra a meta pactuada anual (`meta_alfabetizacao_YYYY`) e a meta de 2030. A meta de 80% refere-se exclusivamente a 2030, não sendo aplicada como valor fixo para anos anteriores.

### Feature Store em Nível de Aluno (Machine Learning)

* `gold_alunos_features.parquet`: variáveis descritivas e chaves em nível de estudante elegível (`ano`, `id_aluno`, `id_municipio`, `id_escola`, `rede`, `serie`, `caderno`, `presenca`, `preenchimento_caderno`, `proficiencia`, `peso_aluno`, `taxa_alfabetizacao_municipio`, `media_portugues_municipio`, `taxa_alfabetizacao_uf`, `media_portugues_uf`, `alfabetizado`), **sem colunas de resultado de metas ou gaps**. Contém apenas alunos elegíveis (`proficiencia` e `peso_aluno` não nulos, além de `ano`, `id_municipio`, `sigla_uf` e `rede` preenchidos — 5.320.756 registros na execução de 2026-12-14).

As tabelas Gold agregam os registros ativos da Silver por chave analítica sem separar por `_source`. A proveniência continua registrada na Silver.

---

## 💻 Exemplo de Consumo no Python

### Usando Pandas (Ideal para Machine Learning)

```python
import pandas as pd

# Carregar a Feature Store de ML em nível de aluno
df_features = pd.read_parquet("data/gold_alunos_features.parquet")
print(f"Volume: {df_features.shape[0]:,} linhas x {df_features.shape[1]} colunas")
df_features.head()
```

### Usando PySpark

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("AnaliseGold").getOrCreate()
df_features = spark.read.parquet("data/gold_alunos_features.parquet")
df_features.printSchema()
```
