# Especificação Técnica de Ingestão — Camada Bronze (Raw Data)

Este documento apresenta a arquitetura e as decisões de engenharia do pipeline de ingestão da **Camada Bronze**. O pipeline extrai dados sobre alfabetização e diretórios territoriais da **Base dos Dados (GCP BigQuery)** e os persiste no **Amazon S3** por meio do **AWS Glue**.

---

## 1. Visão Geral e Propósito da Camada Bronze

No modelo de **Arquitetura Medalhão**, a **Camada Bronze (Raw Data)** recebe os dados de origem no Data Lake sem aplicar transformações de negócio. As gravações são particionadas pela data de modificação da tabela; uma nova gravação na mesma data substitui essa partição, enquanto partições de outras datas são mantidas.

O pipeline consome sete entidades do dataset `basedosdados.br_inep_avaliacao_alfabetizacao` e também a tabela `basedosdados.br_bd_diretorios_brasil.municipio`:
*   **Microdados Individuais de Alunos (alunos)**: Registros no nível de estudante contendo proficiência, presença, preenchimento de caderno, indicador de alfabetizado e peso amostral.
*   **Indicadores Territoriais e de Rede (municipio e uf)**: Desempenho e taxa de alfabetização agregados por município, estado, ano, série e rede de ensino.
*   **Trajetórias e Metas de Alfabetização (meta_alfabetizacao_brasil, meta_alfabetizacao_uf e meta_alfabetizacao_municipio)**: Séries históricas e pactuações anuais de metas (2024 a 2030) nos âmbitos federal, estadual e municipal.
*   **Dicionário de Dados e Categóricos (dicionario)**: Mapeamento oficial e de-para de códigos, redes de ensino, condições de presença e variáveis categóricas das avaliações do Inep.
*   **Diretórios territoriais (`diretorios_brasil_municipio`)**: Cadastro de municípios ingerido separadamente dos indicadores municipais do Inep. A amostra exibe identificadores municipais e territoriais, nome do município, informação de capital, códigos e nomes de divisões territoriais, DDD, dados da UF (`id_uf`, `sigla_uf`, `nome_uf`), indicador `amazonia` e campo `centroide` com valores apresentados como `POINT(...)`. Os cabeçalhos da imagem estão truncados; os nomes completos, tipos e semântica das colunas devem ser confirmados no esquema do BigQuery.

O script mantém um nome lógico de entidade distinto do identificador completo da tabela BigQuery. Assim, a tabela de diretórios é gravada em `bronze/diretorios_brasil_municipio/`, enquanto os indicadores permanecem em `bronze/municipio/`.

##### Rotulagem Nativa de Linhagem e Convenção Contratual (_source)
Para garantir a rastreabilidade nativa de dados entre cargas em lote e eventos em tempo real sem a necessidade de criar tabelas separadas ou redundâncias na arquitetura, o script injeta em cada registro lido do BigQuery a coluna nativa `_source` com o valor padronizado:
*   `_source = 'basededados_bigquery'`: Identifica todos os registros oriundos da ingestão em lote da Base dos Dados no BigQuery.
*   `_source = 'streaming_event'`: Identifica os registros simulados via eventos em tempo real oriundos da Landing Zone de streaming.

---

## 2. Arquitetura de Ingestão e Fluxo Multi-Cloud (GCP ➔ AWS)

A solução integra serviços do **Google Cloud Platform (GCP)** e da **Amazon Web Services (AWS)**. O BigQuery fornece a origem dos dados e o AWS Glue executa o processamento e grava os resultados no Amazon S3.

```text
+-----------------------------------------------------------------------------------+
|                            ORIGEM: GCP BIGQUERY                                   |
| basedosdados.br_inep_avaliacao_alfabetizacao (7 tabelas)                         |
| basedosdados.br_bd_diretorios_brasil.municipio                                    |
| [alunos] [municipio] [uf] [meta_brasil] [meta_uf] [meta_municipio] [dicionario] |
| [diretorios_brasil_municipio]                                                    |
+-----------------------------------------------------------------------------------+
                                          |
                                          | Spark BigQuery Connector (RAM / Base64)
                                          v
+-----------------------------------------------------------------------------------+
|                            PROCESSAMENTO: AWS GLUE 4.0                            |
|  * AWS Secrets Manager: Recuperação de credenciais JSON In-Memory (RAM)           |
|  * PySpark + AQE: Leitura paralela em memória e cálculo dinâmico de partições     |
|  * Métricas FinOps Multi-Cloud: Cálculo BQ Scan + Egress GCP -> AWS              |
|  * Rastreabilidade: Injeção do rótulo nativo _source='basededados_bigquery'      |
|  * Checagem de Idempotência: Comparação table_meta.modified vs. S3 Prefix         |
|  * Trava Anti-Colisão: Verificação preventiva de atributos de auditoria           |
+-----------------------------------------------------------------------------------+
                                          |
                                          +-----------------------------------------+
                                          |                                         |
                                  v Gravação Parquet                           v Publicação JSON
+--------------------------------------------------+ +------------------------------+
|             DESTINO: AMAZON S3 BRONZE            | |     AUDITORIA & GOVERNANÇA   |
| s3://tc-alfabetizacao.../bronze/<entidade>/...   | | s3://.../auditoria/bronze/  |
|                                                  | | manifest.json                |
+--------------------------------------------------+ +------------------------------+
                                          |
                                          | Telemetria CloudWatch Logs & CLI Streaming
                                          v
+-----------------------------------------------------------------------------------+
|                    RELATÓRIOS DE EXECUÇÃO E CUSTOS                                |
|  Relatórios Markdown salvos em reports/job_executions/report_01_bronze_...md       |
|  Seção 2: Custo Total de Execução do Job (Glue + GCP Scan + Egress)               |
|  Seção 5: Tabela Comparativa com _source e Custos FinOps (USD) por Tabela        |
+-----------------------------------------------------------------------------------+
```

### Justificativa de Engenharia e Análise de Trade-Offs

As opções de ingestão envolvem custos de consulta, transferência e processamento:

| Dimensão de Análise | Estratégia Adotada | Justificativa e Mitigação |
| :--- | :--- | :--- |
| **Origem dos Dados** | GCP BigQuery (Base dos Dados) | Permite acesso direto aos dados atualizados via SDK/Connector On-Demand, dispensando o gerenciamento de *downloads* manuais de dumps compactados. Os custos de varredura (US$ 6,25/TB) e egress inter-nuvens (US$ 0,12/GB) são monitorados dinamicamente via `.env`. |
| **Transferência de Dados** | Conexão direta Spark Connector | Consultas e transferências geram custos calculados no FinOps do pipeline. |
| **Processamento** | AWS Glue ETL 4.0 | Execução sob demanda com Worker Type G.1X e dois workers, conforme configuração do job. |
| **Formato de armazenamento** | Apache Parquet (Snappy) | Formato colunar usado para os dados no S3 e as consultas no Amazon Athena. |
| **Manifesto de ingestão** | `manifest.json` | Registra os dados da execução e custos FinOps consumidos pelas camadas seguintes. |

---

## 3. Segurança e autenticação

As credenciais do GCP são obtidas do AWS Secrets Manager e usadas durante a execução sem gravar arquivos de chave em disco. Para execução local, o fallback para `gcp-key.json` ou `gcp_key.json` só é usado quando `GCP_CREDENTIALS_LOCAL_FALLBACK=true`; esse fallback não é aceito quando o script é iniciado com `--JOB_NAME`.

### Carregamento de credenciais

A chave de conta de serviço (*Service Account*) do GCP fica armazenada de forma criptografada no **AWS Secrets Manager** sob o identificador `pipeline-educacao/gcp/bigquery`. Durante a execução do Job no Glue, as credenciais são lidas diretamente para a memória RAM do container Python, convertidas em Base64 e injetadas na sessão Spark sem gravar qualquer arquivo temporário em `/tmp`.

```text
[AWS Secrets Manager] --(encrypted)--> [boto3 client] --(RAM)--> [Base64 String] --(SparkConf)--> [BigQuery Connector]
```

### Segurança e tratamento de falhas

* **Carregamento de credenciais**:
    A execução depende da Secret configurada. Erros de acesso ou conteúdo inválido interrompem o job. Não há fallback automático para credenciais padrão do BigQuery.
* **Permissões S3 do Glue Role**:
    A role precisa ler e gravar marcadores em `auditoria/bronze/source_versions/`, gravar manifestos e dados Bronze e listar os prefixos Bronze para verificar os arquivos da versão registrada.
* **Criptografia em trânsito e em repouso**:
    O bucket S3 `s3://tc-alfabetizacao-869769158828-us-east-1` utiliza criptografia de servidor **SSE-S3 (AES256)**.
* **Bloqueio de Acesso Público**:
    O bucket possui a configuração **Block All Public Access** ativada (`BlockPublicAcls`, `IgnorePublicAcls`, `BlockPublicPolicy`, `RestrictPublicBuckets`).
* **Object Ownership**:
    Configurado como **BucketOwnerEnforced**, desabilitando ACLs legadas e centralizando a governança via políticas de IAM.

---

## 4. Idempotência, Incrementalidade e Auditoria com Manifestos (`manifest.json`)

Para evitar leituras completas desnecessárias, o pipeline consulta os metadados da tabela no BigQuery e compara `modified`, a contagem de linhas, o tamanho em bytes e o identificador completo `table_id` com um marcador de conclusão salvo no S3 para cada entidade. A tabela só é lida pelo conector quando não há marcador, a origem configurada mudou, a versão do BigQuery é mais recente ou os arquivos esperados não estão disponíveis no prefixo registrado.

O marcador fica em `auditoria/bronze/source_versions/<entidade>.json` e só é atualizado depois que a gravação Parquet termina. Ele registra também o `table_id` de origem; um marcador sem esse campo ou associado a outra tabela não corresponde à configuração atual e provoca uma nova leitura. Se o job falhar antes da atualização do marcador, a próxima execução tenta novamente. Nas execuções seguintes, sem mudança na origem ou na versão BigQuery, a tabela não é lida pelo conector.

```text
                       +-----------------------------------+
                       | Checar data da última modificação |
                       |    na tabela do GCP BigQuery      |
                       |       (table_meta.modified)       |
                       +-----------------------------------+
                                         |
                                         v
                       +-----------------------------------+
                       | Comparar com a versão confirmada |
                       | no marcador de estado S3         |
                       +-----------------------------------+
                                         |
                                         v
                       +-----------------------------------+
                       | A versão atual já está no S3?    |
                       +-----------------------------------+
                                  /         \
                             Sim /           \ Não
                                /             \
                               v               v
                +--------------------+   +---------------------+
                |  Manter estado     |   | Executar ingestão   |
                |  Sem leitura       |   | Ler BigQuery        |
                |  completo recente  |   | Gravar partição     |
                +--------------------+   +---------------------+
                                                   |
                                                   v
                                         +---------------------+
                                         | Gerar e publicar    |
                                         | auditoria/bronze/   |
                                         | manifest.json       |
                                         +---------------------+
```

### Regras de Engenharia para Preservação e Linhagem de Dados

1.  **Checagem Leve de Metadados**:
    Antes de ler qualquer registro do BigQuery, o script consulta o método `bq_client.get_table(table_id)` e recupera a data/hora de modificação da tabela (`modified`), além da contagem oficial de linhas (`num_rows`) e do tamanho em bytes (`num_bytes`).
2.  **Particionamento Hive**:
    Os dados são gravados no S3 seguindo a convenção Hive Partitioning:
    `s3://<bucket>/bronze/<entidade>/ref_ano=YYYY/ref_mes=MM/ref_dia=DD/`
3.  **Substituição da partição alterada**:
    A escrita usa overwrite dinâmico do Spark. Somente a partição da data de modificação processada é substituída; as demais partições da entidade são preservadas.
4.  **Trava Anti-Colisão de Colunas**:
    Antes do enriquecimento, o script valida proativamente se o esquema de origem contém atributos com nomes idênticos às colunas de auditoria (`_ingested_at`, `_source`, `ref_ano`, `ref_mes`, `ref_dia`).
5.  **Contrato de Lote via Manifesto de Auditoria Enriquecido (`manifest.json`)**:
    Ao término do processamento, o Glue salva o manifesto em: `s3://<bucket>/auditoria/bronze/ingestion_date=YYYY-MM-DD/run_id=<JOB_RUN_ID>/manifest.json`. As métricas de cada entidade incluem seu `table_id` BigQuery, identificando precisamente a origem mesmo quando tabelas de datasets distintos têm o mesmo nome.

---

#### 5. Otimização de Performance: Particionamento Dinâmico e AQE
O job habilita o Adaptive Query Execution (AQE) do Spark e calcula um limite de partições com base no tamanho informado pelos metadados do BigQuery.

```python
# 1. Ativação do AQE na Spark Session (AWS Glue 4.0 / Spark 3.3+)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

# 2. Definição do Tamanho Alvo de Bloco Parquet no S3
TARGET_FILE_SIZE_MB = 128.0

# 3. Estimativa do número de partições a partir dos metadados
num_bytes = getattr(table_meta, "num_bytes", 0) or 0
size_mb = num_bytes / (1024.0 * 1024.0)
target_partitions = max(1, math.ceil(size_mb / TARGET_FILE_SIZE_MB))

# 4. Aplicação do Coalesce Inteligente
if target_partitions < df.rdd.getNumPartitions():
    df_writer = df_bronze.coalesce(target_partitions)
```

---

## 6. Logs, streaming e custos FinOps Multi-Cloud

O orquestrador apresenta logs do AWS Glue no terminal e mantém relatórios de execução detalhados.

### 6.1 Cálculo do Custo FinOps de Origem e Egress (GCP ➔ AWS)

O cálculo financeiro da ingestão na nuvem GCP é parametrizado via variáveis de ambiente no arquivo `.env`:
*   `FINOPS_GCP_BQ_SCAN_COST_USD_PER_TB=6.25`: Custo por Terabyte escaneado no Google BigQuery On-Demand.
*   `FINOPS_GCP_EGRESS_COST_USD_PER_GB=0.12`: Custo por Gigabyte de tráfego de rede inter-nuvens (GCP ➔ AWS Egress).

$$\text{Custo FinOps GCP (USD)} = \left(\frac{\text{Bytes}}{1024^4} \times 6.25\right) + \left(\frac{\text{Bytes}}{1024^3} \times 0.12\right)$$

### 6.2 Custo Computacional AWS Glue

$$\text{Custo Computacional AWS Glue (USD)} = \left(\frac{\text{DPUSeconds}}{3600}\right) \times 0.44$$

### 6.3 Custo Total de Execução da Pipeline / Camada Bronze

Para documentar com transparência 100% dos custos envolvidos para rodar a pipeline, o relatório de execução consolida no cabeçalho (Seção 2) e na Seção 5 o valor total:

$$\text{Custo Total da Camada (USD)} = \text{Custo Computacional AWS Glue} + \text{Custo FinOps GCP (Scan + Egress)}$$

---

## 7. Entidades processadas

O job processa oito entidades. As sete primeiras vêm de `basedosdados.br_inep_avaliacao_alfabetizacao`; a última vem de `basedosdados.br_bd_diretorios_brasil`:

| Entidade | Conteúdo |
|---|---|
| `alunos` | Registros de estudantes, proficiência, presença e peso amostral. |
| `municipio` | Indicadores agregados por município, ano, série e rede. |
| `uf` | Indicadores agregados por estado. |
| `meta_alfabetizacao_brasil` | Metas nacionais de alfabetização. |
| `meta_alfabetizacao_uf` | Metas estaduais de alfabetização. |
| `meta_alfabetizacao_municipio` | Metas municipais de alfabetização. |
| `dicionario` | Descrições de variáveis e códigos categóricos. |
| `diretorios_brasil_municipio` | Cadastro territorial municipal, com informações de município, divisões regionais, UF, DDD, indicador `amazonia` e centroide geográfico (`centroide`). |

---

## 8. Resumo do processamento

* As oito entidades são particionadas pela data de modificação da respectiva tabela de origem.
* Metadados do BigQuery são comparados com marcadores de ingestão no S3 antes da leitura dos dados.
* Um manifesto JSON registra o resultado da ingestão para consumo pelas camadas seguintes.
* As credenciais do GCP são obtidas do AWS Secrets Manager durante a execução.
* Relatórios de execução são salvos em `reports/job_executions/`.
