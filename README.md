# Pipeline de Dados de Alfabetização

Pipeline de dados em arquitetura medalhão para ingerir dados públicos do Saeb/Inep, curá-los e publicar indicadores e Feature Stores analíticas. A ingestão e o processamento distribuído são executados no AWS Glue; os dados são armazenados no Amazon S3 em Parquet e Delta Lake.

## Vídeo explicativo - https://youtu.be/xt8si9XHE9M

## Sumário

- [Contexto e objetivo](#contexto-e-objetivo)
- [Arquitetura implementada](#arquitetura-implementada)
- [Tecnologias utilizadas](#tecnologias-utilizadas)
- [Decisões arquiteturais e trade-offs](#decisões-arquiteturais-e-trade-offs)
- [Mapa dos artefatos](#mapa-dos-artefatos)
- [Pré-requisitos e configuração](#pré-requisitos-e-configuração)
- [Deploy na AWS](#deploy-na-aws)
- [Execução das pipelines](#execução-das-pipelines)
- [Qualidade, histórico e auditoria](#qualidade-histórico-e-auditoria)
- [Monitoramento e resposta a falhas](#monitoramento-e-resposta-a-falhas)
- [FinOps: medições e projeção](#finops-medições-e-projeção)
- [Aplicação em IA e prevenção de target leakage](#aplicação-em-ia-e-prevenção-de-target-leakage)
- [Limitações conhecidas e próximos passos](#limitações-conhecidas-e-próximos-passos)
- [Evidências e reprodutibilidade](#evidências-e-reprodutibilidade)
- [Documentação complementar](#documentação-complementar)

## Contexto e objetivo

O **Compromisso Nacional Criança Alfabetizada** estabelece o objetivo de garantir a alfabetização das crianças ao final do 2º ano do Ensino Fundamental. O desafio utiliza a avaliação Saeb/Inep e seu indicador de alfabetização; no contexto do projeto, a classificação de alfabetizado considera o ponto de corte de **743 pontos de proficiência**.

A pipeline preserva o indicador `alfabetizado` recebido da fonte para os dados oficiais e usa `peso_aluno` para calcular taxas ponderadas. Ela não reclassifica os microdados oficiais a partir da proficiência. O gerador de eventos sintéticos, por sua vez, simula a regra de 743 pontos para produzir dados de teste.

O projeto publica indicadores e comparativos por município, UF e Brasil (`gold_desempenho_municipios`, `gold_desempenho_ufs`, `gold_desempenho_brasil`) e a Feature Store em nível de aluno elegível (`gold_alunos_features`) em Parquet. Os comparativos da camada Gold utilizam a **trajetória anual pactuada oficial (`meta_alfabetizacao_YYYY`, de 2024 a 2030)** proveniente das tabelas Silver de metas (`metas_municipio`, `metas_uf` e `metas_brasil`), selecionando a meta correspondente ao `ano` de cada registro e mantendo `meta_alfabetizacao_2030` (80% para a rede pública) como coluna de referência complementar. O compromisso amplo de universalização (100%) não é tratado como uma segunda meta numérica nos comparativos.

## Arquitetura implementada

O diagrama representa os caminhos executados pelo código. O fluxo chamado de “eventos” é **file-based e acionado sob demanda**: os produtores escrevem NDJSON no S3 e o Glue consome os arquivos disponíveis com `availableNow=True`; não há um broker ou serviço de streaming contínuo.

```mermaid
flowchart LR
BQ["Base dos Dados<br/>GCP BigQuery"]
GEN["Geradores de teste<br/>alunos e metas<br/>NDJSON"]
LAND["S3<br/>bronze/events_raw_landing/"]
ORCHB["Orquestrador local<br/>pipeline_batch.py"]
ORCHE["Orquestrador local<br/>pipeline_events.py"]
J1["Glue 01<br/>bronze_ingestion"]
J2["Glue 02<br/>silver_processing"]
J3["Glue 03<br/>gold_aggregation"]
J4["Glue 04<br/>events_processor"]
BRONZE["S3 Bronze<br/>Parquet particionado"]
SILVER["S3 Silver<br/>Delta Lake"]
GOLD["S3 Gold<br/>Parquet"]
CATALOG["Glue Data Catalog"]
AUDIT["S3 auditoria/<br/>manifestos JSON"]
LOCAL["data/<br/>Parquets locais (.gitignore)"]
CW["CloudWatch<br/>Logs, dashboard e alarms"]

BQ --> J1 --> BRONZE --> J2 --> SILVER --> J3 --> GOLD
ORCHB -. inicia e monitora .-> J1
ORCHB -. sequência após sucesso .-> J2
ORCHB -. sequência após sucesso .-> J3
GEN --> LAND --> J4 --> SILVER
ORCHE -. inicia e monitora .-> J4
ORCHE -. após sucesso .-> J3
J3 --> LOCAL
J1 --> AUDIT
J2 --> AUDIT
J3 --> AUDIT
J4 --> AUDIT
J1 --> CATALOG
J2 --> CATALOG
J3 --> CATALOG
J1 --> CW
J2 --> CW
J3 --> CW
J4 --> CW
```

### Fluxo batch

1. `01_bronze_ingestion` consulta metadados das oito entidades do BigQuery e lê pelo conector Spark BigQuery quando detecta uma versão nova ou dados ausentes.
2. `02_silver_processing` lê os prefixos validados pelo manifesto Bronze, aplica padronização pelo dicionário, deduplicação e travas bloqueantes de qualidade (`quality_report.json`), publicando as dimensões enriquecidas (`silver/dim_municipio/` e `silver/dim_uf/`), as metas (`silver/metas_*`) e o fato curado de alunos em `silver/alunos_curado/`.
3. `03_gold_aggregation` aplica filtros de elegibilidade por granularidade, agrega indicadores municipais, de UF e nacionais, executa validação cruzada bloqueante, constrói comparativos com metas anuais (`gold_desempenho_*`) e a Feature Store individual (`gold_alunos_features`), registrando as quatro tabelas Gold no Glue Data Catalog.
4. O orquestrador baixa e consolida os quatro arquivos Gold diretamente em `data/` (arquivos `.parquet` ignorados pelo Git via `.gitignore`) para análise local.

### Fluxo de eventos

1. Os geradores criam **dados sintéticos** e os enviam como arquivos NDJSON para `bronze/events_raw_landing/`; eles não passam pela ingestão batch Bronze.
2. `04_events_processor` valida o contrato e processa arquivos disponíveis com Spark Structured Streaming, checkpoints S3 e `trigger(availableNow=True)`.
3. Eventos de alunos atualizam `silver/alunos_curado/`; eventos de metas são padronizados e gravados nos destinos Silver próprios de município, UF e Brasil. Registros fora do contrato são isolados em `quarentena/eventos_invalidos/`.
4. Após o processador, o orquestrador de eventos executa a Gold e sincroniza os Parquets locais em `data/`.

## Tecnologias utilizadas

| Tecnologia | Uso implementado |
|---|---|
| Python e boto3 | Orquestração local, interação com AWS, relatórios e sincronização dos Parquets |
| AWS Glue 4.0 e PySpark | Execução distribuída dos quatro jobs de dados |
| GCP BigQuery e Spark BigQuery Connector | Leitura da fonte pública Base dos Dados |
| Amazon S3 | Landing de eventos, camadas Bronze/Silver/Gold, quarentena DLQ e manifestos |
| Parquet com Snappy | Formato colunar dos datasets Bronze e Gold |
| Delta Lake | Atualizações por chave no conjunto curado de alunos e nos destinos de metas de eventos |
| AWS Glue Data Catalog | Catálogo das tabelas Silver/Gold registradas pelos jobs |
| Amazon CloudWatch | Logs, dashboard e alarmes para métricas de erro dos jobs Glue |
| AWS Secrets Manager | Armazenamento da credencial de serviço do GCP usada pelo Glue |
| pandas, PyArrow, Matplotlib e Seaborn | Leitura local dos Parquets e notebooks de análise |
| pytest | Testes automatizados do projeto |

## Decisões arquiteturais e trade-offs

| Tema | Implementação e justificativa | Custo, limite ou alternativa |
|---|---|---|
| BigQuery nativo vs. download manual | O Glue lê o dataset `basedosdados.br_inep_avaliacao_alfabetizacao` e `basedosdados.br_bd_diretorios_brasil.municipio` pelo Spark BigQuery Connector. A escolha evita gerenciar dumps locais e usa o `modified`, a contagem de linhas e `num_bytes` dos metadados para pular versões sem alteração. | O projeto mede e registra dinamicamente o volume de varredura do BigQuery (US$ 6,25/TB) e o tráfego de egress GCP➔AWS (US$ 0,12/GB) via `.env`, consolidando todos os custos no FinOps. |
| Batch vs. eventos | Batch processa e valida o conjunto Bronze completo/incremental. O caminho de eventos consome arquivos S3 em uma execução sob demanda (`availableNow`), adequada ao teste incremental sem manter workers ativos. | A latência inclui geração, espera pelo acionamento e execução Glue; não é streaming contínuo. Para SLA de segundos ou minutos, avaliar broker e consumidores contínuos, com custo operacional maior. |
| Duplicidade e entrega de eventos | O processamento usa checkpoints e upsert Delta por chave. Duplicatas dentro do micro-lote são reduzidas pelo evento mais recente (desempate por `event_id`); a chave de upsert evita inserir novamente a mesma entidade/ano. A semântica operacional deve ser tratada como **at-least-once**, não como exactly-once ponta a ponta. | Eventos inválidos são isolados em quarentena/DLQ e registrados no relatório de qualidade; eventos válidos do mesmo lote continuam sendo processados. A rotina de reenvio seletivo da quarentena não é automatizada. |
| Data Lake vs. Data Warehouse | S3 é o armazenamento durável em camadas, usando Parquet/Delta; Glue Catalog registra schemas e locais; Athena pode consultar os dados catalogados. | O Glue Catalog não é um Data Warehouse. Um warehouse como Redshift não foi implantado e só deve ser considerado se houver necessidade de workloads SQL concorrentes, baixa latência ou serving analítico dedicado. |
| Bronze e preservação histórica | Bronze é particionada por `ref_ano`, `ref_mes` e `ref_dia`. O Spark usa `partitionOverwriteMode=DYNAMIC`: sobrescreve as partições escritas, preservando as demais. Marcadores `source_versions` evitam reler entidades sem mudança. | A retenção de eventos brutos é diferente: a regra Lifecycle do S3 expira `bronze/events_raw_landing/` após o prazo configurado (padrão 7 dias). |
| Multi-cloud | BigQuery/GCP é a origem publicada já disponível; AWS Glue e S3 são o ambiente de processamento e destino. A chave de serviço GCP é mantida no Secrets Manager para o job. | Todos os custos envolvidos (AWS Glue + GCP Scan + Egress + S3 Storage) são consolidados no monitoramento e na seção FinOps. |

## Mapa dos artefatos

```text
.
├── README.md
├── .env_example                         # Modelo sem credenciais válidas
├── requirements.txt
├── Makefile
├── data/
│   ├── *.parquet                        # Parquets Gold sincronizados localmente (ignorado pelo Git; ver data_features_readme.md)
│   ├── data_features_readme.md          # Documentação dos datasets Gold em data/
│   ├── events_landing/                  # Landing local para testes
│   └── auditoria/                       # Manifestos de execuções locais
├── docs/
│   ├── ingestion_bronze_layer.md
│   ├── quality_silver_layer.md
│   ├── aggregate_gold_layer.md
│   ├── events_processor.md
│   ├── deploy_aws_setup.md
│   └── evidences/                       # Capturas de telas da AWS
├── notebooks/
│   ├── 01_bronze_ingestion.ipynb
│   ├── 02_silver_processing.ipynb
│   ├── gold_analytics.ipynb
│   ├── inspect_bronze_schemas.ipynb
│   └── notebooks_README.md
├── reports/job_executions/              # Relatórios gerados localmente (ignorado pelo Git)
├── src/
│   ├── common/                          # Regras de qualidade, agregação e manifestos
│   ├── generators/                      # Geradores NDJSON de alunos e metas
│   ├── infra/                           # Deploy e verificações de infraestrutura
│   ├── monitor/                         # Métricas e relatórios
│   ├── scripts/                         # Jobs Glue 01, 02, 03 e 04
│   ├── pipeline_batch.py                # Orquestrador batch
│   └── pipeline_events.py               # Orquestrador de eventos e Gold
└── tests/                               # Testes pytest
```

## Pré-requisitos e configuração

- Python 3.10+ (o ambiente usado para a análise local foi Python 3.12).
- Conta AWS com permissões para S3, Glue, Glue Data Catalog, CloudWatch, Secrets Manager e STS; role que possa ser assumida pelos jobs Glue.
- Credencial de uma conta de serviço GCP com acesso de leitura ao dataset Base dos Dados no BigQuery e faturamento habilitado conforme as regras do GCP.
- Conectividade de rede para AWS, BigQuery e download do Spark BigQuery Connector no deploy.
- Para abrir os notebooks: ambiente local com Jupyter/IPykernel, pandas, PyArrow, Matplotlib e Seaborn (incluídos em `requirements.txt`).

### Variáveis e credenciais

1. Autentique-se na AWS pelo mecanismo Boto3/AWS CLI aprovado no seu ambiente.
2. Copie `.env_example` para `.env`, preencha `AWS_ACCOUNT_ID` com o ID da conta retornado pelo STS e revise as demais configurações.
3. Disponibilize a chave JSON da conta de serviço GCP em um caminho local indicado por `GOOGLE_APPLICATION_CREDENTIALS`. O deploy a lê e grava seu conteúdo no AWS Secrets Manager; não faça commit do arquivo.

O repositório ignora `.env` e `gcp_key.json`/`gcp-key.json`; esses arquivos não fazem parte dos artefatos versionados. O `AWS_ACCOUNT_ID` é necessário porque o orquestrador batch sempre monta o bucket como `<S3_BUCKET_NAME>-<AWS_ACCOUNT_ID>-<AWS_DEFAULT_REGION>`. Use um nome base sem esses sufixos para que deploy e execução apontem para o mesmo bucket; o deploy acrescenta conta e região quando o ID da conta ainda não aparece no nome. Os prefixos padrão (`bronze/`, `silver/`, `gold/`, `auditoria/`) e os nomes dos jobs são convenções do código, não valores totalmente parametrizáveis por ambiente.

```bash
git clone <URL_DO_REPOSITORIO>
cd TECH_CHALLENGE_EDUCACAO
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
cp .env_example .env
# Edite .env e disponibilize a credencial GCP local no caminho configurado.
aws sts get-caller-identity
```

As variáveis operacionais principais são `AWS_DEFAULT_REGION`, `AWS_ACCOUNT_ID`, `S3_BUCKET_NAME` (nome base), `AWS_GLUE_ROLE_ARN`, `GOOGLE_APPLICATION_CREDENTIALS`, `GCP_BIGQUERY_KEY_SECRET_NAME`, `LIFECYCLE_RULES_EXPIRATION_DAYS`, `JOIN_MATCH_THRESHOLD`, `BLOCK_ON_QUALITY_FAILURE`, `GLUE_POLLING_INTERVAL` e, opcionalmente, as variáveis SMTP para e-mail do orquestrador local.

## Deploy na AWS

> O deploy cria ou atualiza recursos AWS; não é uma simulação nem possui rollback automático. Confira a conta, a região, os nomes e as permissões antes de executá-lo.

```bash
python src/infra/test_connections.py   # Opcional: testar credenciais/conexões
python src/infra/deploy_aws_setup.py
```

O script cria/atualiza o bucket S3, aplica bloqueio de acesso público, SSE-S3 e a Lifecycle Rule da landing de eventos; carrega a credencial GCP no Secrets Manager; envia os scripts/libs e o conector; cria o database Glue `{S3_BUCKET_NAME}_db` e os jobs; e configura dashboard e alarmes CloudWatch. A role Glue e o projeto GCP devem estar previamente autorizados.

Detalhes e comportamento em falhas parciais: [docs/deploy_aws_setup.md](docs/deploy_aws_setup.md).

## Execução das pipelines

### Batch (Bronze → Silver → Gold)

```bash
python src/pipeline_batch.py
```

O processo local dispara os jobs Glue em sequência, consulta seu status e logs e interrompe o fluxo se uma etapa falhar. Ao final, sincroniza os quatro datasets Gold (`gold_desempenho_municipios`, `gold_desempenho_ufs`, `gold_desempenho_brasil` e `gold_alunos_features`) para `data/` (arquivos `.parquet` ignorados pelo `.gitignore` devido ao volume de `gold_alunos_features.parquet`, superior a 100 MB). A primeira execução lê as oito entidades no BigQuery; nas execuções seguintes, os marcadores de versão permitem ignorar tabelas inalteradas.

### Eventos e reprocessamento Gold

Os geradores abaixo criam exemplos sintéticos; escolha quantidades pequenas para teste:

```bash
python src/generators/generate_alunos_events.py --quantity 100
python src/generators/generate_metas_events.py --domain municipio --quantity 1
python src/generators/generate_metas_events.py --domain uf --quantity 1
python src/generators/generate_metas_events.py --domain brasil --quantity 1
python src/pipeline_events.py
```

`pipeline_events.py` verifica a landing, executa `04_events_processor`, executa `03_gold_aggregation` após sucesso e sincroniza a Gold em `data/`. A execução de eventos não aciona o pipeline batch Bronze/Silver. O acesso é controlado pelos checkpoints no S3 e pelos upserts; não apague checkpoints ou dados para “reprocessar do zero” sem planejar o impacto.

### Notebooks e testes

```bash
jupyter notebook notebooks/gold_analytics.ipynb
pytest
```

O notebook `gold_analytics.ipynb` usa os Parquets sincronizados localmente em `data/` (gerados após rodar `pipeline_batch.py` ou `pipeline_events.py`, pois os `.parquet` ficam no `.gitignore`). No snapshot atual, 2023, 2024 e 2025 refletem os dados oficiais do BigQuery; eventos sintéticos são identificados pela coluna `_source = "streaming_event"` na camada Silver. Consulte [notebooks/notebooks_README.md](notebooks/notebooks_README.md).

## Qualidade, histórico e auditoria

- **Regras informativas:** a Silver registra diagnósticos de schema, nulos, volume e duplicidades das entidades de entrada; duplicidades são tratadas conforme as chaves de negócio configuradas.
- **Travas bloqueantes (Silver):** o relatório `quality_report.json` é gravado no S3 antes da publicação e interrompe o job (`BLOCK_ON_QUALITY_FAILURE=true`) se qualquer regra bloqueante falhar:
  - `SILVER-MUNICIPALITY-MATCH-RATIO`: proporção de alunos com correspondência em `dim_municipio` (limiar padrão `JOIN_MATCH_THRESHOLD=95.0`).
  - `SILVER-JOIN-CARDINALITY`: impede multiplicação de linhas nos joins dimensionais.
  - `SILVER-STUDENTS-UNIQUENESS`: exige zero duplicidades na chave `(id_aluno, ano)`.
  - `SILVER-STUDENTS-NULL-THRESHOLD`: exige `0,0%` de nulos em `id_aluno`, `ano`, `serie` e `alfabetizado`, e tolera até `1,0%` em `id_municipio` e `rede`.
  - `SILVER-OFFICIAL-TARGET-CONTRACT`: valida contrato e dicionário das tabelas de metas.
- **Indicador Gold e validação cruzada bloqueante:** taxa ponderada `100 × soma(peso_aluno dos alfabetizados) / soma(peso_aluno)`. A validação cruzada municipal (`check_cross_validation` com `raise_on_failure=True`) compara a taxa recalculada com a taxa oficial do Inep e bloqueia a gravação Gold caso a divergência média exceda `2%` (na execução de 2026-12-14, a divergência média observada foi **0,024%**).
- **Meta:** comparativos Gold utilizam a **meta pactuada anual (`meta_alfabetizacao_YYYY`)** correspondente ao ano, rede e geografia de cada indicador, mantendo `meta_alfabetizacao_2030` (80% para a rede pública) como referência complementar e preservando o terceiro estado (`Sem Meta Cadastrada` / `Sem Resultado Calculado`). Não se aplica meta aspiracional de 100%.
- **Manifestos e relatórios:** cada job registra status, identificadores, entradas/saídas e métricas em `s3://<bucket>/auditoria/{bronze|silver|gold|events}/.../manifest.json`. O processador de eventos também grava um manifesto de atualização em `auditoria/silver/` para invalidar o skip da Gold. Os relatórios Markdown gerados em `reports/job_executions/` ficam no `.gitignore`; eles não são automaticamente publicados no repositório.

Consulte [Bronze](docs/ingestion_bronze_layer.md), [Silver e qualidade](docs/quality_silver_layer.md), [Gold](docs/aggregate_gold_layer.md) e [eventos](docs/events_processor.md).

## Monitoramento e resposta a falhas

### “Em produção, quem descobre que a pipeline quebrou, e em quanto tempo?”

- **Com o orquestrador local ativo:** `pipeline_batch.py` e `pipeline_events.py` consultam o estado do job Glue via polling a cada `GLUE_POLLING_INTERVAL` segundos (padrão **10 s**), acompanham CloudWatch Logs e interrompem a sequência em status de falha. Com SMTP configurado, tentam enviar e-mail de falha ao endereço `NOTIFICATION_EMAIL`.
- **Sem o orquestrador local:** os alarmes CloudWatch monitoram `Glue/glue.error.ALL` em períodos de **300 s** com uma avaliação. A equipe identifica o estado `ALARM` no console/dashboard; a configuração atual **não associa SNS nem e-mail aos alarmes**.
- O período do alarme dá uma janela nominal de até 5 minutos após a métrica de erro estar disponível, não um SLA garantido de notificação. Falhas de credencial, execução local/parada do orquestrador ou indisponibilidade SMTP podem impedir a notificação por e-mail.
- A latência calculada nos eventos é `ingested_at - event_time`. Na execução de validação de 2026-12-14 (`jr_035b4241d98c75b7d47fc40142e01ca6673a67294b3fa4540a8d3ce2129bd2c3`), a latência medida entre a geração do lote e a ingestão foi de **434,856 s**. É uma medição daquela execução, não uma garantia de latência ponta a ponta para eventos futuros.

Capturas disponíveis: [dashboard](docs/evidences/dashboard_aws_observabilidade.jpg), [alarme](docs/evidences/alarme_cloudwatch.jpg), [jobs Glue](docs/evidences/jobs_aws_glue.jpg), [execuções](docs/evidences/jobs_executions_aws.jpg), [notificação de falha batch](docs/evidences/notificacao_falha_pipeline_batch.jpg) e [notificação de falha de eventos](docs/evidences/notificacao_falha_pipeline_events.jpg).

## FinOps: medições e projeção

#### Fontes de Precificação Oficial & URLs de Consulta

Para garantir transparência, auditabilidade e reprodutibilidade nos cálculos de FinOps Multi-Cloud, as tarifas vigentes dos provedores de nuvem são consultadas diretamente na documentação oficial:

* **GCP BigQuery On-Demand Scan Pricing**: [https://cloud.google.com/bigquery/pricing](https://cloud.google.com/bigquery/pricing) (*Tarifa base: US$ 6,25 por TB escaneado*)
* **GCP Network Egress Pricing (GCP ➔ AWS)**: [https://cloud.google.com/vpc/network-pricing](https://cloud.google.com/vpc/network-pricing) (*Tarifa base: US$ 0,12 por GB de tráfego inter-nuvens*)
* **Amazon S3 Standard Storage (`us-east-1`)**: [https://aws.amazon.com/s3/pricing/](https://aws.amazon.com/s3/pricing/) (*Tarifa base: US$ 0,023 por GB-mês*)

#### Parametrização via Variáveis de Ambiente (`.env`)

Os valores das tarifas são parametrizados no arquivo `.env`:

```bash
FINOPS_GCP_BQ_SCAN_COST_USD_PER_TB=6.25
FINOPS_GCP_EGRESS_COST_USD_PER_GB=0.12
FINOPS_S3_STORAGE_COST_USD_PER_GB=0.023
```

#### Fórmula de Cálculo Multi-Cloud (Camada Bronze)

$$\text{Custo FinOps GCP (USD)} = \left(\frac{\text{Bytes Escaneados}}{1024^4} \times 6.25\right) + \left(\frac{\text{Bytes Transferidos}}{1024^3} \times 0.12\right)$$

$$\text{Custo Total de Execução do Job (USD)} = \text{Custo Computacional AWS Glue} + \text{Custo FinOps GCP (Scan + Egress)}$$

#### Tabela Consolidada de Execução Real e Projeção

As medições abaixo consolidam os custos reais medidos na execução completa de **2026-12-14 UTC** em AWS Glue (2 DPUs G.1X a US$ 0,44/DPU-h), combinados com o cálculo Multi-Cloud da Camada Bronze (GCP BigQuery Scan + Egress) e o armazenamento no Amazon S3 (medido por `python src/monitor/metrics_fetcher.py` ou `aws s3 ls s3://<SEU_BUCKET> --recursive --summarize`).

| Serviço / Camada | Unidade | Quantidade medida por execução | Preço unitário usado | Custo FinOps Est. (USD) | Projeção mensal (30 ciclos) |
|---|---|---|---|---|---|
| GCP BigQuery (Ingestão Bronze) | TB / GB | 409,46 MB (8 tabelas) | US$ 6,25/TB + US$ 0,12/GB Egress | **US$ 0,050425** *(Scan US$ 0,002441 + Egress US$ 0,047984)* | US$ 1,51 |
| Glue `01_bronze_ingestion` | DPU-h | 0,0756 DPU-h (136 s) | US$ 0,44/DPU-h | **US$ 0,033244** | US$ 1,00 |
| Glue `02_silver_processing` | DPU-h | 0,2078 DPU-h (374 s) | US$ 0,44/DPU-h | **US$ 0,091422** | US$ 2,74 |
| Glue `03_gold_aggregation` — ciclo batch | DPU-h | 0,1639 DPU-h (295 s) | US$ 0,44/DPU-h | **US$ 0,072111** | US$ 2,16 |
| Glue `04_events_processor` | DPU-h | 0,1133 DPU-h (204 s) | US$ 0,44/DPU-h | **US$ 0,049867** | US$ 1,50 |
| Glue `03_gold_aggregation` — após eventos | DPU-h | 0,1611 DPU-h (290 s) | US$ 0,44/DPU-h | **US$ 0,070889** | US$ 2,13 |
| **Amazon S3 (Armazenamento Bronze/Silver/Gold/Auditoria)** | GB-mês | `0,3805` GB ocupados no bucket | US$ 0,023 / GB-mês | — *(custo contínuo)* | **US$ 0,0088 / mês** |
| **CUSTO TOTAL DE EXECUÇÃO DO JOB (CAMADA BRONZE FULL)** | — | **0,0756 DPU-h + 409,46 MB BQ/Egress** | — | **US$ 0,083669 / ciclo** | **US$ 2,51 / mês** |
| **CUSTO TOTAL DE EXECUÇÃO DO PIPELINE COMPLETO (CICLO)** | — | **0,7217 DPU-h + 409,46 MB BQ/Egress** | — | **US$ 0,367958 / ciclo** | **US$ 11,05 / mês** *(US$ 11,04 execuções + US$ 0,0088 S3)* |

## Aplicação em IA e prevenção de target leakage

A Gold persiste os dados para a Fase 3 em saídas distintas: `gold_alunos_features` contém variáveis descritivas e chaves em nível de aluno elegível (enriquecidas com contexto municipal e estadual, sem resultados de comparação); `gold_desempenho_municipios`, `gold_desempenho_ufs` e `gold_desempenho_brasil` concentram taxa recalculada, meta anual/2030, gap em pontos percentuais e status para análise. As tabelas `gold_desempenho_*` não devem ser usadas diretamente como matriz `X`.

A Fase 2 não cria exemplos de treino, não desloca variáveis para `t-1` e não define o alvo do modelo. Na Fase 3, o alvo individual `alfabetizado`, a seleção de features, a política temporal e a validação do modelo serão definidos no dataset de modelagem, evitando incluir como preditores resultados do próprio período previsto.

## Limitações conhecidas e próximos passos

- Os eventos de alunos/metas são sintéticos e voltados a validar o mecanismo. Eles não representam resultados oficiais nem atualização oficial das metas.
- O consumidor é acionado sob demanda sobre arquivos no S3; não há mensageria contínua, SLA de baixa latência ou escalonamento automático de consumidores.
- Eventos inválidos são isolados em quarentena/DLQ; a rotina de reenvio seletivo da quarentena ainda não é automatizada.
- A camada Gold consome as tabelas Silver de metas oficiais por município, UF e Brasil; atualizações de metas precisam estar presentes nesses destinos Silver para participarem dos comparativos.
- A leitura de fonte oficial é via BigQuery. Bytes escaneados, custo/egress GCP e atualização automática quando a fonte oficial muda precisam ser acompanhados no faturamento da origem.
- Alarmes CloudWatch não enviam SNS/e-mail. A notificação por SMTP pertence ao orquestrador local e depende de ele estar ativo e configurado.
- O job Silver batch registra as dimensões e tabelas de metas no Glue Catalog. O processador de eventos atualiza os destinos Delta correspondentes; a consulta dessas tabelas deve usar a versão de Athena compatível com Delta Lake.
- A Feature Store não é um pipeline de ML completo nem impõe sozinha prevenção de target leakage.

## Evidências e reprodutibilidade

### Validação ponta a ponta (Batch do zero + Eventos + Gold) — 2026-12-14 UTC

| Etapa | Job | Run ID | Duração | Custo Total | Resultado observado |
|---|---|---|---:|---:|---|
| Batch | `01_bronze_ingestion` | `jr_456da08e94270db2a3bc836175d720c2e1cebafd8e7da0c39d36cbbcf9d2a26b` | 136 s | US$ 0.083669 | `SUCCEEDED`; 8 entidades ingeridas (`6.090.791` alunos, `5.571` diretórios); FinOps BQ `US$ 0.002441` + Egress `US$ 0.047984` + Glue `US$ 0.0332` |
| Batch | `02_silver_processing` | `jr_4f0c70b84232210f11a37385aaaae012cc116c72ddfcf744a38a156d19e500ce` | 374 s | US$ 0.091422 | `SUCCEEDED`; `6.090.791` alunos curados; Match Ratio **99,99%**; 0 duplicidades; `silver_dim_municipio`, `silver_dim_uf` e `silver_metas_*` publicados |
| Batch | `03_gold_aggregation` | `jr_7cff7439698315c3998c75e9a05300b82a0b7dd23fdb2cc32de2590ad54de071` | 295 s | US$ 0.072111 | `SUCCEEDED`; validação cruzada **0,024%** (`18.977` pares); 4 tabelas Gold publicadas e catalogadas |
| Eventos | `04_events_processor` | `jr_035b4241d98c75b7d47fc40142e01ca6673a67294b3fa4540a8d3ce2129bd2c3` | 204 s | US$ 0.049867 | `SUCCEEDED`; **9** eventos lidos (**4** válidos via `MERGE INTO`: 2 alunos, 1 meta município, 1 meta Brasil; **5** em Quarentena/DLQ); latência média **434,856 s** |
| Pós-eventos | `03_gold_aggregation` | `jr_4a0489f7914f5ffc06348d3f75b936d70753faa87a5af7f6378af538bc3c6f32` | 290 s | US$ 0.070889 | `SUCCEEDED`; `6.090.793` linhas Silver lidas; metas `municipio=10.705`, `uf=81`, `brasil=3` (sem duplicação de chaves); divergência **0,024%** |

| Tabela Gold / Silver | Batch (linhas) | Pós-eventos (linhas) |
|---|---:|---:|
| `silver_alunos_curado` | 6.090.791 | 6.090.793 |
| `gold_desempenho_municipios` | 18.991 | 18.992 |
| `gold_desempenho_ufs` | 224 | 225 |
| `gold_desempenho_brasil` | 10 | 10 |
| `gold_alunos_features` | 5.320.756 | 5.320.758 |

### Snapshot de execução AWS (histórico — 2026-11-03 UTC)

Os identificadores abaixo registram o snapshot inicial de referência no AWS Glue.

| Job | Run ID | Resultado observado |
|---|---|---|
| `01_bronze_ingestion` | `jr_93d03c617a1d58f7f495ad4db9032ece3cf7b362cbe0093f041e67557a797d44` | `SUCCEEDED`; 3.867.999 alunos nos metadados da origem |
| `02_silver_processing` | `jr_2fdf42280493ad2b8a5b6d690010b93c0606c604894b4a3f5ec6c7d872c4ee17` | `SUCCEEDED`; carga inicial curada |
| `04_events_processor` | `jr_7b322e417fc2b4a3e93d7fa6661f72ae8379acc93436a2441054dd66bc1c8a8f` | `SUCCEEDED`; 100 eventos de alunos + 3 eventos de metas |
| `03_gold_aggregation` pós-eventos | `jr_107a78d671a202995528b53cd1d93849cf3de24b362d453ff6cab21ee2d81397` | `SUCCEEDED`; 3.868.099 linhas Silver lidas; divergência média 0,037% |

### Validação de eventos e contrato Gold — 2026-12-04 UTC

| Job | Run ID | Resultado observado |
|---|---|---|
| `04_events_processor` | `jr_1b7967763f579cf6deebfbd911fecd20982d4dace9141b556fdf082149817ec1` | `SUCCEEDED`; 71 eventos de alunos e 11 eventos de metas válidos; 0 em quarentena |
| `03_gold_aggregation` pós-eventos | `jr_967cb3a9dfff8043b8f77aba3683202b85bdab2eae8270556ce698cb89048fc2` | `SUCCEEDED`; 3.868.069 linhas Silver lidas; divergência média 0,042% |

As Feature Stores locais foram conferidas sem colunas de taxa, meta, gap, status ou `_source`. Os comparativos usaram a coluna anual correspondente; eventos com `ano=2024` atualizaram as comparações de 2024 para as chaves com indicadores correspondentes. A unicidade da chave Silver `id_aluno + ano` foi verificada após a execução, sem duplicatas ou chaves nulas.

Os manifestos correspondentes ficam no bucket configurado nos prefixos `auditoria/bronze/`, `auditoria/silver/`, `auditoria/events/` e `auditoria/gold/`, organizados por `ingestion_date` e `run_id`. Os relatórios Markdown locais são emitidos em `reports/job_executions/`, mas o diretório é ignorado pelo Git; mantenha os IDs e evidências publicados ou registre os relatórios em armazenamento apropriado para auditoria durável.

Capturas de evidência: [bucket S3](docs/evidences/buckets_s3.jpg), [jobs Glue](docs/evidences/jobs_aws_glue.jpg), [execuções](docs/evidences/jobs_executions_aws.jpg), [atualização Silver](docs/evidences/atualizacoes_silver_alunos_curado.jpg) e [dashboard](docs/evidences/dashboard_aws_observabilidade.jpg).

Para reproduzir em uma conta de teste:

1. Clone o repositório, instale os requisitos e configure `.env`, credenciais AWS e credencial GCP conforme [Pré-requisitos e configuração](#pré-requisitos-e-configuração).
2. Revise bucket, região, role, Secret e permissões; execute `python src/infra/deploy_aws_setup.py`.
3. Execute `python src/pipeline_batch.py`; confira status dos jobs, logs, manifestos e tabelas Silver/Gold no catálogo.
4. Gere lotes pequenos e identificáveis com os scripts em `src/generators/`; execute `python src/pipeline_events.py`.
5. Compare `COUNT(*)`, schemas e amostras das tabelas catalogadas com os relatórios/manifestos; use `data/` e o notebook `notebooks/gold_analytics.ipynb` para validações locais.

As contagens deste README são um snapshot e podem mudar após novas cargas/eventos; para um ambiente recém-criado, o resultado depende das versões atuais da fonte e das configurações da conta.

## Documentação complementar

- [Ingestão Bronze](docs/ingestion_bronze_layer.md)
- [Qualidade e processamento Silver](docs/quality_silver_layer.md)
- [Agregação Gold](docs/aggregate_gold_layer.md)
- [Processador de eventos](docs/events_processor.md)
- [Deploy AWS](docs/deploy_aws_setup.md)
- [Notebook de análise](notebooks/notebooks_README.md)
- [Datasets Gold em data/](data/data_features_readme.md)
