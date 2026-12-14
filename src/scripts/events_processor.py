"""
===============================================================================
JOB AWS GLUE / PYSPARK - PROCESSADOR DE EVENTOS STREAMING (src/scripts/events_processor.py)
===============================================================================
Descrição: Consumo de eventos em tempo quase real (Landing Zone NDJSON) via
Spark Structured Streaming com checkpointLocation e trigger(availableNow=True).
Métricas de latência real de trânsito (ingested_at - event_time), tratamento
multi-domínio (alunos e metas), isolamento da origem (_source = "streaming_event"),
mecanismo de Quarentena / DLQ (Dead Letter Queue) para registros inválidos e
Upsert idempotente via Delta Lake (MERGE INTO) em destinos harmonizados na Silver.
===============================================================================
"""

import sys
import os
import json
import datetime

try:
    import boto3

    HAS_BOTO3 = True
except ImportError:
    boto3 = None
    HAS_BOTO3 = False

try:
    from pyspark.sql import SparkSession
    import pyspark.sql.functions as F
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )
    from pyspark.sql.window import Window

    HAS_PYSPARK = True

    # Contrato explícito dos eventos de alunos (NDJSON).
    EVENTOS_ALUNOS_SCHEMA = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("id_aluno", StringType(), True),
            StructField("id_municipio", StringType(), True),
            StructField("id_escola", StringType(), True),
            StructField("ano", IntegerType(), True),
            StructField("serie", StringType(), True),
            StructField("rede", StringType(), True),
            StructField("caderno", StringType(), True),
            StructField("presenca", StringType(), True),
            StructField("preenchimento_caderno", StringType(), True),
            StructField("alfabetizado", StringType(), True),
            StructField("proficiencia", DoubleType(), True),
            StructField("peso_aluno", DoubleType(), True),
            StructField("_source", StringType(), True),
            StructField("_ingested_at", StringType(), True),
        ]
    )

    EVENTOS_METAS_SCHEMA = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("domain", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("ano", IntegerType(), True),
            StructField("rede", StringType(), True),
            StructField("taxa_alfabetizacao_pactuada", DoubleType(), True),
            StructField("meta_alfabetizacao_2024", DoubleType(), True),
            StructField("meta_alfabetizacao_2025", DoubleType(), True),
            StructField("meta_alfabetizacao_2026", DoubleType(), True),
            StructField("meta_alfabetizacao_2027", DoubleType(), True),
            StructField("meta_alfabetizacao_2028", DoubleType(), True),
            StructField("meta_alfabetizacao_2029", DoubleType(), True),
            StructField("meta_alfabetizacao_2030", DoubleType(), True),
            StructField("percentual_participacao", DoubleType(), True),
            StructField("_source", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("id_municipio", StringType(), True),
            StructField("sigla_uf", StringType(), True),
            StructField("pais", StringType(), True),
        ]
    )
except ImportError:
    SparkSession = None
    HAS_PYSPARK = False

# Tenta carregar bibliotecas específicas do AWS Glue se disponíveis
try:
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from delta.tables import DeltaTable

    HAS_GLUE = True
except ImportError:
    HAS_GLUE = False

# 1. Resolve o nome do job sem iniciar o contexto pesado do Spark.
if HAS_GLUE:
    try:
        args = getResolvedOptions(sys.argv, ["JOB_NAME"])
        job_name = args["JOB_NAME"]
    except Exception:
        job_name = "04_events_processor"
else:
    job_name = "04_events_processor"

# 2. Resolução do Run ID e Variáveis de Ambiente
run_id = os.getenv("GLUE_RUN_ID", os.getenv("JOB_RUN_ID", None))
if not run_id:
    for i, arg in enumerate(sys.argv):
        if arg in ["--JOB_RUN_ID", "--job-run-id"] and i + 1 < len(sys.argv):
            run_id = sys.argv[i + 1]
            break
if not run_id:
    run_id = (
        f"evt_{datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    )

ingestion_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
STUDENT_REFERENCE_CACHE = None
if not S3_BUCKET and HAS_GLUE:
    try:
        args_s3 = getResolvedOptions(sys.argv, ["S3_BUCKET_NAME"])
        S3_BUCKET = args_s3["S3_BUCKET_NAME"]
    except Exception:
        pass

# Fallback local se não estiver na AWS
LOCAL_MODE = False
if not S3_BUCKET:
    LOCAL_MODE = True
    S3_BUCKET = "local-environment"
    EVENTS_LANDING_BASE = "data/events_landing/"
    SILVER_PATH = "data/silver/"
    AUDIT_PATH = "data/auditoria/events/"
    CHECKPOINT_BASE = "data/checkpoints/events/"
    QUARANTINE_PATH = "data/quarentena/eventos_invalidos/"
else:
    EVENTS_LANDING_BASE = f"s3://{S3_BUCKET}/bronze/events_raw_landing/"
    SILVER_PATH = f"s3://{S3_BUCKET}/silver/"
    AUDIT_PATH = f"s3://{S3_BUCKET}/auditoria/events/"
    CHECKPOINT_BASE = f"s3://{S3_BUCKET}/checkpoints/events/"
    QUARANTINE_PATH = f"s3://{S3_BUCKET}/quarentena/eventos_invalidos/"

print("=" * 75)
print(" INICIANDO PROCESSADOR DE EVENTOS STREAMING (EVENTS PROCESSOR)")
print(f"   Bucket / Target : {S3_BUCKET}")
print(f"   Run ID          : {run_id} | Data: {ingestion_date}")
print(f"   Modo de Operação: {'LOCAL' if LOCAL_MODE else 'AWS GLUE'}")
print("   Engine          : Spark Structured Streaming (Quarantine DLQ Enabled)")
print("=" * 75)


def check_s3_events_exist(bucket_name, prefix):
    """Retorna se há arquivos NDJSON no prefixo, propagando erros de acesso ao S3."""
    if not HAS_BOTO3:
        raise RuntimeError("boto3 é necessário para verificar eventos no S3.")

    s3_client = boto3.client("s3")
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
        if any(obj["Key"].endswith(".json") for obj in page.get("Contents", [])):
            return True
    return False


def check_local_events_exist(base_dir):
    """Executa pré-checagem local de arquivos NDJSON."""
    if not os.path.exists(base_dir):
        return False
    for root, _, files in os.walk(base_dir):
        if any(f.endswith(".json") for f in files):
            return True
    return False


def check_events_path_exists(path):
    """Verifica se um caminho contém arquivos JSON antes de iniciar o streaming."""
    if LOCAL_MODE:
        return check_local_events_exist(path)

    prefix = path.replace(f"s3://{S3_BUCKET}/", "", 1)
    return check_s3_events_exist(S3_BUCKET, prefix)


spark = None
processed_alunos_valid_count = 0
processed_alunos_quarantine_count = 0
processed_metas_valid_count = 0
processed_metas_quarantine_count = 0
processed_metas_by_domain = {"municipio": 0, "uf": 0, "brasil": 0}
latency_stats = {"avg_sec": 0.0, "min_sec": 0.0, "max_sec": 0.0}

if __name__ == "__main__":
    # 3. Pré-checagem de Eventos (verificação prévia de dados)
    events_exist = False
    if LOCAL_MODE:
        events_exist = check_local_events_exist(EVENTS_LANDING_BASE)
    else:
        prefix_check = "bronze/events_raw_landing/"
        events_exist = check_s3_events_exist(S3_BUCKET, prefix_check)

    if not events_exist:
        print("\n" + "=" * 75)
        print(
            " [SEM DADOS NOVOS] Nenhum novo evento localizado no Landing Zone (Status SKIPPED)."
        )
        print(
            "Processamento de eventos ignorado: não há arquivos novos na landing zone."
        )
        print("=" * 75)

        # Grava manifesto de auditoria SKIPPED
        manifest_data = {
            "job_name": job_name,
            "run_id": run_id,
            "ingestion_date": ingestion_date,
            "status": "SKIPPED (No New Events)",
            "processed_events_count": 0,
            "message": "Nenhum arquivo NDJSON localizado no buffer de landing zone.",
        }

        if not LOCAL_MODE and HAS_BOTO3:
            s3_client = boto3.client("s3")
            manifest_key = f"auditoria/events/ingestion_date={ingestion_date}/run_id={run_id}/manifest.json"
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=manifest_key,
                Body=json.dumps(manifest_data, indent=2),
                ContentType="application/json",
            )
            print(
                f" [Auditoria Eventos] Manifesto SKIPPED salvo no S3: s3://{S3_BUCKET}/{manifest_key}"
            )
        else:
            os.makedirs(AUDIT_PATH, exist_ok=True)
            with open(os.path.join(AUDIT_PATH, f"manifest_{run_id}.json"), "w") as f:
                json.dump(manifest_data, f, indent=2)
            print(f" [Auditoria Eventos] Manifesto salvo localmente em: {AUDIT_PATH}")

        sys.exit(0)

    # 1. Inicializa Spark somente quando há arquivos para processar.
    if HAS_GLUE:
        sc = SparkContext()
        glueContext = GlueContext(sc)
        spark = glueContext.spark_session
    elif HAS_PYSPARK:
        spark = (
            SparkSession.builder.appName("04_events_processor")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.streaming.schemaInference", "true")
            .getOrCreate()
        )
    else:
        spark = None

    if spark:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.conf.set("spark.sql.streaming.schemaInference", "true")
    else:
        raise RuntimeError(
            "PySpark/AWS Glue não está disponível para processar os arquivos de eventos."
        )

    # 4. Leitura e Processamento dos Micro-lotes via Spark Structured Streaming
    print(
        "\n 4. Lendo micro-lotes via Spark Structured Streaming (checkpointLocation)..."
    )

    alunos_landing = (
        os.path.join(EVENTS_LANDING_BASE, "alunos")
        if LOCAL_MODE
        else f"{EVENTS_LANDING_BASE}alunos/"
    )
    checkpoint_alunos = (
        os.path.join(CHECKPOINT_BASE, "alunos")
        if LOCAL_MODE
        else f"{CHECKPOINT_BASE}alunos/"
    )


def _student_contract_helpers():
    try:
        from quality_lib import (
            build_municipality_geography_lookup,
            project_curated_students,
            standardize_dictionary_fields,
        )
    except ImportError:
        from common.quality_lib import (
            build_municipality_geography_lookup,
            project_curated_students,
            standardize_dictionary_fields,
        )

    return (
        build_municipality_geography_lookup,
        project_curated_students,
        standardize_dictionary_fields,
    )


def _load_student_reference_data():
    global STUDENT_REFERENCE_CACHE
    if STUDENT_REFERENCE_CACHE is not None:
        return STUDENT_REFERENCE_CACHE

    if LOCAL_MODE:
        dictionary_path = os.path.join("data", "bronze", "dicionario")
        municipality_path = os.path.join(SILVER_PATH, "dim_municipio")
    else:
        dictionary_path = f"s3://{S3_BUCKET}/bronze/dicionario/"
        municipality_path = f"{SILVER_PATH}dim_municipio/"

    try:
        dictionary = spark.read.option("basePath", dictionary_path).parquet(
            dictionary_path
        )
        municipality = spark.read.format("delta").load(municipality_path)
    except Exception as error:
        raise RuntimeError(
            "Não foi possível carregar o dicionário Bronze e a dimensão "
            "silver_dim_municipio necessários para enriquecer eventos de alunos."
        ) from error

    build_geography_lookup, _, _ = _student_contract_helpers()
    municipality_geography = build_geography_lookup(municipality)
    valid_rede_codes = [
        row["chave"]
        for row in dictionary.filter(
            (F.col("id_tabela") == F.lit("alunos"))
            & (F.col("nome_coluna") == F.lit("rede"))
        )
        .select(F.trim(F.col("chave").cast("string")).alias("chave"))
        .filter(F.col("chave").isNotNull())
        .distinct()
        .collect()
    ]
    STUDENT_REFERENCE_CACHE = (dictionary, municipality_geography, valid_rede_codes)
    return STUDENT_REFERENCE_CACHE


def process_alunos_batch(df_batch, batch_id):
    """Callback para cada micro-lote de alunos consumido via Structured Streaming com Quarentena/DLQ."""
    global processed_alunos_valid_count, processed_alunos_quarantine_count

    total_batch_raw = df_batch.count()
    if total_batch_raw == 0:
        print(f"  └─  Micro-lote {batch_id} vazio; nenhum registro para processar.")
        return

    print(
        f"\n  └─  Micro-lote {batch_id} (Alunos): {total_batch_raw:,} registros lidos da Landing Zone."
    )

    _, project_students, standardize_fields = _student_contract_helpers()
    dictionary, municipality_geography, valid_rede_codes = (
        _load_student_reference_data()
    )

    # -------------------------------------------------------------------------
    # ISOLAMENTO DE REGISTROS INVÁLIDOS (SISTEMA DE QUARENTENA / DLQ)
    # -------------------------------------------------------------------------
    invalid_condition = (
        F.col("event_id").isNull()
        | (F.trim(F.col("event_id")) == "")
        | F.col("event_time").isNull()
        | (F.trim(F.col("event_time")) == "")
        | F.to_timestamp(F.col("event_time")).isNull()
        | F.col("id_aluno").isNull()
        | (F.trim(F.col("id_aluno")) == "")
        | F.col("id_municipio").isNull()
        | (F.trim(F.col("id_municipio")) == "")
        | F.col("id_escola").isNull()
        | (F.trim(F.col("id_escola")) == "")
        | F.col("ano").isNull()
        | F.col("serie").isNull()
        | (F.trim(F.col("serie")) == "")
        | F.col("rede").isNull()
        | (~F.trim(F.col("rede").cast("string")).isin(valid_rede_codes))
        | F.col("alfabetizado").isNull()
        | (~F.col("alfabetizado").isin("0", "1"))
        | F.col("proficiencia").isNull()
        | F.col("peso_aluno").isNull()
    )

    df_invalid = df_batch.filter(invalid_condition)
    df_valid = df_batch.filter(~invalid_condition)

    quarantine_count = df_invalid.count()
    valid_count = df_valid.count()

    if quarantine_count > 0:
        print(
            f"  ⚠️  [QUARENTENA / DLQ] {quarantine_count:,} registros de alunos inválidos identificados."
        )
        alunos_quarantine_target = (
            os.path.join(QUARANTINE_PATH, "alunos")
            if LOCAL_MODE
            else f"{QUARANTINE_PATH}alunos/"
        )
        df_quarantine = df_invalid.withColumn(
            "_quarantine_reason",
            F.lit("Campos obrigatórios ausentes ou fora do domínio do contrato"),
        ).withColumn("_quarantined_at", F.current_timestamp())

        df_quarantine.write.mode("append").parquet(alunos_quarantine_target)
        print(f"     └─ Eventos descartados isolados em: {alunos_quarantine_target}")

    processed_alunos_quarantine_count += quarantine_count

    if valid_count == 0:
        print(
            f"  └─ Micro-lote {batch_id}: 0 registros válidos restantes após quarentena."
        )
        return

    print(
        f"  └─ Micro-lote {batch_id}: {valid_count:,} registros válidos em processamento."
    )

    # Garantia do rótulo de proveniência de streaming
    df_valid = df_valid.withColumn(
        "_source", F.coalesce(F.col("_source"), F.lit("streaming_event"))
    )

    # Deduplicação por janela dentro do micro-lote (último evento por aluno + ano)
    event_window = Window.partitionBy("id_aluno", "ano").orderBy(
        F.col("event_time").desc(),
        F.col("event_id").desc(),
    )
    df_valid = (
        df_valid.withColumn("_event_rank", F.row_number().over(event_window))
        .filter(F.col("_event_rank") == 1)
        .drop("_event_rank")
    )

    # Timestamp de ingestão em UTC
    df_valid = df_valid.withColumn("_ingested_at_ts", F.current_timestamp()).withColumn(
        "_event_time_ts", F.to_timestamp(F.col("event_time"))
    )

    # Cálculo da Latência Real de Trânsito (ingested_at - event_time)
    df_valid = df_valid.withColumn(
        "latencia_segundos",
        F.round(
            F.col("_ingested_at_ts").cast(DoubleType())
            - F.col("_event_time_ts").cast(DoubleType()),
            3,
        ),
    )

    # Métricas estatísticas de latência
    lat_metrics = df_valid.select(
        F.avg("latencia_segundos").alias("avg_lat"),
        F.min("latencia_segundos").alias("min_lat"),
        F.max("latencia_segundos").alias("max_lat"),
    ).collect()[0]

    latency_stats["avg_sec"] = round(float(lat_metrics["avg_lat"] or 0.0), 3)
    latency_stats["min_sec"] = round(float(lat_metrics["min_lat"] or 0.0), 3)
    latency_stats["max_sec"] = round(float(lat_metrics["max_lat"] or 0.0), 3)

    print("  └─  Latência Real Medida (ingested_at - event_time):")
    print(f"     ├─ Média : {latency_stats['avg_sec']} segundos")
    print(f"     ├─ Mínima: {latency_stats['min_sec']} segundos")
    print(f"     └─ Máxima: {latency_stats['max_sec']} segundos")

    # Adicionar Colunas de Partição e Controle do Ingestion
    if "_ingested_at" not in df_valid.columns:
        if "event_time" in df_valid.columns:
            df_valid = df_valid.withColumn("_ingested_at", F.col("event_time"))
        else:
            df_valid = df_valid.withColumn(
                "_ingested_at",
                F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
            )
    else:
        df_valid = df_valid.withColumn(
            "_ingested_at", F.coalesce(F.col("_ingested_at"), F.col("event_time"))
        )

    df_valid = (
        df_valid.withColumn("_processed_silver_at", F.current_timestamp())
        .withColumn("ref_ano", F.year(F.col("_event_time_ts")).cast("int"))
        .withColumn("ref_mes", F.month(F.col("_event_time_ts")))
        .withColumn("ref_dia", F.dayofmonth(F.col("_event_time_ts")))
    )

    df_valid = standardize_fields(
        df_valid,
        dictionary,
        source_table="alunos",
        columns=[
            "rede",
            "serie",
            "alfabetizado",
            "preenchimento_caderno",
            "presenca",
        ],
    )
    df_valid = df_valid.join(
        municipality_geography,
        on="id_municipio",
        how="left",
    )
    df_valid = project_students(df_valid)

    # Operação de MERGE INTO (Upsert) no Delta Lake Silver Unificado
    silver_target_path = f"{SILVER_PATH}alunos_curado/"
    print(f" Executando MERGE INTO no Delta Lake Silver: {silver_target_path}")

    if HAS_GLUE:
        is_delta = DeltaTable.isDeltaTable(spark, silver_target_path)

        if is_delta:
            delta_target = DeltaTable.forPath(spark, silver_target_path)
            target_cols = set(delta_target.toDF().schema.names)
            update_cols = [
                c
                for c in df_valid.columns
                if c in target_cols
                and c not in ["_ingested_at_ts", "_event_time_ts", "latencia_segundos"]
            ]

            update_set = {c: f"source.{c}" for c in update_cols}
            insert_values = {c: f"source.{c}" for c in update_cols}

            delta_target.alias("target").merge(
                source=df_valid.alias("source"),
                condition="target.id_aluno = source.id_aluno AND target.ano = source.ano",
            ).whenMatchedUpdate(set=update_set).whenNotMatchedInsert(
                values=insert_values
            ).execute()

            print("  MERGE INTO de alunos executado com sucesso no Delta Lake.")
        else:
            df_valid.drop(
                "_ingested_at_ts", "_event_time_ts", "latencia_segundos"
            ).write.format("delta").mode("append").save(silver_target_path)
            print("  Tabela Delta Silver criada ou atualizada por append de eventos.")
    else:
        df_valid.drop(
            "_ingested_at_ts", "_event_time_ts", "latencia_segundos"
        ).write.mode("append").parquet(silver_target_path)
        print("  Eventos gravados na Silver em modo fallback.")

    processed_alunos_valid_count += valid_count


def _get_meta_domain_config(domain):
    """Retorna as chaves e regras de negócio específicas de cada domínio."""
    configurations = {
        "municipio": {
            "territory_key": "id_municipio",
            "expected_rede": "Municipal",
            "business_keys": ["id_municipio", "ano", "rede"],
        },
        "uf": {
            "territory_key": "sigla_uf",
            "expected_rede": "Pública",
            "business_keys": ["sigla_uf", "ano", "rede"],
        },
        "brasil": {
            "territory_key": None,
            "expected_rede": "Pública",
            "business_keys": ["ano", "rede"],
        },
    }
    if domain not in configurations:
        raise ValueError(f"Domínio de meta não suportado: {domain}")
    return configurations[domain]


def _build_meta_invalid_condition(domain, config):
    """Monta a expressão Spark que identifica eventos de meta inválidos."""
    invalid_condition = (
        F.col("event_id").isNull()
        | (F.trim(F.col("event_id")) == "")
        | F.col("event_type").isNull()
        | (F.col("event_type") != "META_UPDATE")
        | F.col("domain").isNull()
        | (F.col("domain") != domain)
        | F.col("event_time").isNull()
        | (F.trim(F.col("event_time")) == "")
        | F.to_timestamp(F.col("event_time")).isNull()
        | F.col("ano").isNull()
        | F.col("rede").isNull()
        | (F.col("rede") != config["expected_rede"])
        | F.col("meta_alfabetizacao_2030").isNull()
        | (F.col("meta_alfabetizacao_2030") != 80.0)
    )
    territory_key = config["territory_key"]
    if territory_key:
        invalid_condition = (
            invalid_condition
            | F.col(territory_key).isNull()
            | (F.trim(F.col(territory_key)) == "")
        )
    return invalid_condition


def _quarantine_invalid_meta_events(df_invalid, domain):
    """Persiste eventos inválidos na DLQ e atualiza o contador global."""
    global processed_metas_quarantine_count
    quarantine_count = df_invalid.count()
    if quarantine_count == 0:
        return 0

    print(
        f"  ⚠️  [QUARENTENA / DLQ] {quarantine_count:,} eventos de metas ({domain}) inválidos isolados."
    )
    target = (
        os.path.join(QUARANTINE_PATH, f"metas_{domain}")
        if LOCAL_MODE
        else f"{QUARANTINE_PATH}metas_{domain}/"
    )
    quarantine = df_invalid.withColumn(
        "_quarantine_reason",
        F.lit(f"Evento de meta inválido para o domínio '{domain}'"),
    ).withColumn("_quarantined_at", F.current_timestamp())
    quarantine.write.mode("append").parquet(target)
    print(f"     └─ Eventos descartados isolados em: {target}")
    processed_metas_quarantine_count += quarantine_count
    return quarantine_count


def _prepare_valid_meta_events(df_valid, business_keys):
    """Aplica proveniência, padronização de rede, deduplicação e timestamps aos eventos válidos."""
    df_valid = (
        df_valid.withColumn(
            "_source", F.coalesce(F.col("_source"), F.lit("streaming_event"))
        )
        .withColumn("rede_descricao", F.col("rede"))
        .withColumn(
            "rede",
            F.when(F.col("rede") == "Municipal", F.lit("3"))
            .when(F.col("rede") == "Pública", F.lit("5"))
            .otherwise(F.col("rede")),
        )
    )
    event_window = Window.partitionBy(*business_keys).orderBy(
        F.col("event_time").desc(), F.col("event_id").desc()
    )
    return (
        df_valid.withColumn("_event_rank", F.row_number().over(event_window))
        .filter(F.col("_event_rank") == 1)
        .drop("_event_rank")
        .withColumn(
            "_ingested_at", F.coalesce(F.col("_ingested_at"), F.col("event_time"))
        )
        .withColumn("_source_date_ref", F.to_date(F.to_timestamp(F.col("event_time"))))
        .withColumn("_processed_silver_at", F.current_timestamp())
    )


def _merge_meta_events(df_valid, domain, business_keys):
    """Persiste o lote de metas via MERGE Delta ou append de fallback."""
    target_path = f"{SILVER_PATH}metas_{domain}/"
    print(f"  └─  Persistindo eventos de metas na Camada Silver: {target_path}")
    if not HAS_GLUE:
        df_valid.write.mode("append").parquet(target_path)
        print("  Eventos de metas gravados na Silver em modo fallback.")
        return

    if not DeltaTable.isDeltaTable(spark, target_path):
        df_valid.write.format("delta").mode("append").save(target_path)
        print("  Eventos de metas gravados por append na Silver.")
        return

    delta_target = DeltaTable.forPath(spark, target_path)
    target_cols = set(delta_target.toDF().schema.names)
    missing_keys = set(business_keys) - target_cols
    if missing_keys:
        raise ValueError(
            f"A tabela Delta {target_path} não contém as chaves "
            f"de negócio esperadas: {sorted(missing_keys)}."
        )
    merge_cols = [column for column in df_valid.columns if column in target_cols]
    update_cols = [column for column in merge_cols if column not in business_keys]
    merge_condition = " AND ".join(
        f"target.{column} = source.{column}" for column in business_keys
    )
    (
        delta_target.alias("target")
        .merge(source=df_valid.alias("source"), condition=merge_condition)
        .whenMatchedUpdate(set={column: f"source.{column}" for column in update_cols})
        .whenNotMatchedInsert(
            values={column: f"source.{column}" for column in merge_cols}
        )
        .execute()
    )
    print("  MERGE INTO de metas executado com sucesso no Delta Lake Silver.")


def process_metas_batch(df_batch, batch_id, domain):
    """Valida e aplica o micro-lote de metas na Silver com Quarentena/DLQ."""
    global processed_metas_valid_count

    config = _get_meta_domain_config(domain)
    if df_batch.count() == 0:
        return

    invalid_condition = _build_meta_invalid_condition(domain, config)
    df_invalid = df_batch.filter(invalid_condition)
    df_valid = df_batch.filter(~invalid_condition)
    _quarantine_invalid_meta_events(df_invalid, domain)

    valid_count = df_valid.count()
    if valid_count == 0:
        return

    print(
        f"  └─  Eventos de metas válidos ({domain}, micro-lote {batch_id}): "
        f"{valid_count:,} registros em processamento."
    )
    df_valid = _prepare_valid_meta_events(df_valid, config["business_keys"])
    _merge_meta_events(df_valid, domain, config["business_keys"])

    # Mantém a métrica de válidos baseada nos registros válidos recebidos,
    # antes da deduplicação intralote, preservando o contrato anterior.
    processed_metas_valid_count += valid_count
    processed_metas_by_domain[domain] += valid_count


def process_student_stream():
    """Consome o lote disponível de eventos de alunos."""
    if check_events_path_exists(alunos_landing):
        try:
            print(f"  └─  Processando eventos encontrados em: {checkpoint_alunos}")
            read_stream_alunos = spark.readStream.schema(EVENTOS_ALUNOS_SCHEMA).option(
                "mode", "PERMISSIVE"
            )
            if not LOCAL_MODE:
                read_stream_alunos = read_stream_alunos.option(
                    "recursiveFileLookup", "true"
                )

            df_stream_alunos = read_stream_alunos.json(alunos_landing)

            query_alunos = (
                df_stream_alunos.writeStream.format("delta" if HAS_GLUE else "memory")
                .option("checkpointLocation", checkpoint_alunos)
                .trigger(availableNow=True)
                .foreachBatch(process_alunos_batch)
                .start()
            )

            query_alunos.awaitTermination()
        except Exception as e_alunos:
            print(f"   Falha no processamento streaming de alunos: {e_alunos}")
            raise
    else:
        print(" ├─ [Domínio: Alunos] Sem arquivos JSON; processamento ignorado.")


def _meta_landing_paths():
    """Retorna os diretórios de landing de eventos de metas por domínio."""
    domains = ("municipio", "uf", "brasil")
    return [
        (
            domain,
            (
                f"{EVENTS_LANDING_BASE}meta_{domain}/"
                if not LOCAL_MODE
                else os.path.join(EVENTS_LANDING_BASE, f"meta_{domain}")
            ),
        )
        for domain in domains
    ]


def process_meta_streams():
    """Consome os lotes disponíveis de eventos de metas por domínio."""
    for domain, meta_path in _meta_landing_paths():
        if not check_events_path_exists(meta_path):
            print(f"  └─  Caminho de metas sem arquivos JSON; ignorando: {meta_path}")
            continue

        print(f"  └─  Processando eventos encontrados em: {meta_path}")
        try:
            read_metas = spark.readStream.schema(EVENTOS_METAS_SCHEMA).option(
                "mode", "PERMISSIVE"
            )
            if not LOCAL_MODE:
                read_metas = read_metas.option("recursiveFileLookup", "true")

            df_stream_metas = read_metas.json(meta_path)
            checkpoint_meta_path = (
                os.path.join(CHECKPOINT_BASE, f"metas_{domain}")
                if LOCAL_MODE
                else f"{CHECKPOINT_BASE}metas_{domain}/"
            )

            q_metas = (
                df_stream_metas.writeStream.option(
                    "checkpointLocation", checkpoint_meta_path
                )
                .trigger(availableNow=True)
                .foreachBatch(
                    lambda df_batch, batch_id: process_metas_batch(
                        df_batch, batch_id, domain
                    )
                )
                .start()
            )

            q_metas.awaitTermination()
        except Exception as e_metas:
            print(
                f"   Falha no processamento do caminho de metas "
                f"'{meta_path}': {e_metas}"
            )
            raise


if __name__ == "__main__":
    if HAS_PYSPARK and spark:
        # -----------------------------------------------------------------------------
        # 4.1 Processamento de Eventos de ALUNOS e METAS (Structured Streaming)
        # -----------------------------------------------------------------------------
        process_student_stream()
        process_meta_streams()

        # -----------------------------------------------------------------------------
        # 5. Manifesto de Auditoria e Relatório de Qualidade de Eventos
        # -----------------------------------------------------------------------------
        total_valid = processed_alunos_valid_count + processed_metas_valid_count
        total_quarantine = (
            processed_alunos_quarantine_count + processed_metas_quarantine_count
        )
        total_processed = total_valid + total_quarantine

        print("\n" + "=" * 75)
        print(
            f" PROCESSAMENTO DE EVENTOS DE ALUNOS: {processed_alunos_valid_count:,} válidos | {processed_alunos_quarantine_count:,} em quarentena."
        )
        print(
            f" PROCESSAMENTO DE EVENTOS DE METAS : {processed_metas_valid_count:,} válidos | {processed_metas_quarantine_count:,} em quarentena."
        )
        print(
            f"Concluído. Total lido: {total_processed:,} | Válidos salvos na Silver: {total_valid:,}."
        )
        print("=" * 75)

        manifest_data = {
            "job_name": job_name,
            "run_id": run_id,
            "ingestion_date": ingestion_date,
            "status": "SUCCEEDED",
            "total_events_processed": total_processed,
            "valid_events_count": total_valid,
            "quarantined_events_count": total_quarantine,
            "alunos_events_valid_count": processed_alunos_valid_count,
            "alunos_events_quarantine_count": processed_alunos_quarantine_count,
            "metas_events_valid_count": processed_metas_valid_count,
            "metas_events_quarantine_count": processed_metas_quarantine_count,
            "metas_events_by_domain": processed_metas_by_domain,
            "latency_metrics_seconds": latency_stats,
            "quarantine_s3_prefix": QUARANTINE_PATH,
            "streaming_engine": "Spark Structured Streaming (Trigger AvailableNow + DLQ Quarantine)",
            "message": "Eventos streaming processados com resiliência via DLQ e integrados à Camada Silver.",
        }

        # Relatório formal de qualidade da esteira de eventos
        quality_report_data = {
            "run_id": run_id,
            "layer": "events_streaming",
            "status": "APPROVED",
            "checks": [
                {
                    "rule_id": "EVENTS-SCHEMA-CONTRACT-DLQ",
                    "scope": "streaming_events",
                    "status": "PASS",
                    "blocking": False,
                    "observed_valid": total_valid,
                    "observed_quarantine": total_quarantine,
                    "quarantine_ratio_percent": round(
                        (
                            (total_quarantine / float(total_processed) * 100.0)
                            if total_processed > 0
                            else 0.0
                        ),
                        2,
                    ),
                    "source": "events_raw_landing",
                    "timestamp_utc": datetime.datetime.now(
                        datetime.timezone.utc
                    ).isoformat(),
                    "detail": f"{total_quarantine} eventos com inconsistência foram isolados na quarentena sem interromper o pipeline.",
                }
            ],
        }

        if not LOCAL_MODE and HAS_BOTO3:
            s3_client = boto3.client("s3")
            manifest_key = f"auditoria/events/ingestion_date={ingestion_date}/run_id={run_id}/manifest.json"
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=manifest_key,
                Body=json.dumps(manifest_data, indent=2),
                ContentType="application/json",
            )
            print(
                f" [Auditoria Eventos] Manifesto salvo no S3: s3://{S3_BUCKET}/{manifest_key}"
            )

            quality_key = f"auditoria/events/ingestion_date={ingestion_date}/run_id={run_id}/quality_report.json"
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=quality_key,
                Body=json.dumps(quality_report_data, indent=2),
                ContentType="application/json",
            )
            print(
                f" [Auditoria Eventos] Relatório de Qualidade salvo no S3: s3://{S3_BUCKET}/{quality_key}"
            )

            # A atualização na Silver deve invalidar o short-circuit da Gold
            if total_valid > 0:
                silver_manifest_data = {
                    "job_name": job_name,
                    "run_id": run_id,
                    "ingestion_date": ingestion_date,
                    "status": "SUCCEEDED",
                    "total_events_processed": total_valid,
                    "silver_dim_municipio_s3_prefix": f"{SILVER_PATH}dim_municipio/",
                    "message": "Atualização incremental via Streaming Events integrada à Camada Silver.",
                }
                silver_manifest_key = f"auditoria/silver/ingestion_date={ingestion_date}/run_id={run_id}/manifest.json"
                s3_client.put_object(
                    Bucket=S3_BUCKET,
                    Key=silver_manifest_key,
                    Body=json.dumps(silver_manifest_data, indent=2),
                    ContentType="application/json",
                )
                print(
                    f" [Governança Silver] Manifesto de atualização ativado para a Camada Gold: s3://{S3_BUCKET}/{silver_manifest_key}"
                )
        else:
            os.makedirs(AUDIT_PATH, exist_ok=True)
            with open(os.path.join(AUDIT_PATH, f"manifest_{run_id}.json"), "w") as f:
                json.dump(manifest_data, f, indent=2)
            with open(
                os.path.join(AUDIT_PATH, f"quality_report_{run_id}.json"), "w"
            ) as f:
                json.dump(quality_report_data, f, indent=2)
            print(
                f" [Auditoria Eventos] Manifesto e Relatório de Qualidade salvos localmente em: {AUDIT_PATH}"
            )

            if total_valid > 0:
                silver_audit_dir = "data/auditoria/silver/"
                os.makedirs(silver_audit_dir, exist_ok=True)
                silver_manifest_data = {
                    "job_name": job_name,
                    "run_id": run_id,
                    "ingestion_date": ingestion_date,
                    "status": "SUCCEEDED",
                    "total_events_processed": total_valid,
                    "silver_dim_municipio_s3_prefix": os.path.join(
                        SILVER_PATH, "dim_municipio"
                    ),
                    "message": "Atualização incremental via Streaming Events.",
                }
                with open(
                    os.path.join(silver_audit_dir, f"manifest_{run_id}.json"), "w"
                ) as f:
                    json.dump(silver_manifest_data, f, indent=2)
                print(
                    f" [Governança Silver] Manifesto de atualização salvo localmente em: {silver_audit_dir}"
                )
