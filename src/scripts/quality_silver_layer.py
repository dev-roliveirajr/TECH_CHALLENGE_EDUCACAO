"""
===============================================================================
JOB AWS GLUE - CAMADA SILVER (src/scripts/quality_silver_layer.py)
===============================================================================
Descrição: Processamento, deduplicação por janela (Window Function),
limpeza, enriquecimento relacional, tratamento preservativo de NULOs (Saeb),
JOIN relacional e verificação da taxa de correspondência.
===============================================================================
"""

import sys
import os
import json
import re
import boto3
import datetime
from botocore.exceptions import ClientError
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
import pyspark.sql.functions as F
from delta.tables import DeltaTable

# Importando a biblioteca de qualidade enviada via --extra-py-files
from quality_lib import (
    add_source_update_date,
    check_join_ratio,
    check_null_threshold,
    check_uniqueness,
    deduplicate_by_window,
    build_municipality_geography_lookup,
    enrich_municipality_dimension,
    persist_quality_report,
    project_curated_students,
    quality_check_result,
    standardize_dictionary_fields,
)
from manifest_lib import (
    get_latest_approved_silver_manifest,
    get_latest_bronze_manifest,
    validate_bronze_manifest,
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Identificação de origem do dado ingerido
SOURCE_DATA = "basededados_bigquery"

# Parâmetros passados pelo Glue Job
args = getResolvedOptions(sys.argv, ["JOB_NAME", "GLUE_DATABASE_NAME"])
job_name = args["JOB_NAME"]
GLUE_DATABASE_NAME = args["GLUE_DATABASE_NAME"]

# Obtém o JOB_RUN_ID.
run_id = os.getenv("GLUE_RUN_ID", os.getenv("JOB_RUN_ID", None))
if not run_id:
    for i, arg in enumerate(sys.argv):
        if arg in ["--JOB_RUN_ID", "--job-run-id"] and i + 1 < len(sys.argv):
            run_id = sys.argv[i + 1]
            break
if not run_id:
    run_id = (
        f"slv_{datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    )

ingestion_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
if not S3_BUCKET:
    try:
        args_s3 = getResolvedOptions(sys.argv, ["S3_BUCKET_NAME"])
        S3_BUCKET = args_s3["S3_BUCKET_NAME"]
    except Exception:
        pass

if not S3_BUCKET:
    raise ValueError("A variável/argumento S3_BUCKET_NAME não foi definida.")

JOIN_THRESHOLD = float(os.getenv("JOIN_MATCH_THRESHOLD", "95.0"))
BLOCK_ON_FAILURE = os.getenv("BLOCK_ON_QUALITY_FAILURE", "true").lower() == "true"
SILVER_TRANSFORM_VERSION = "2026-12-dimensional-student-contract-v5"

try:
    silver_options = getResolvedOptions(
        sys.argv,
        [
            "JOIN_MATCH_THRESHOLD",
            "BLOCK_ON_QUALITY_FAILURE",
            "OFFICIAL_TARGETS_SHARED_ACROSS_SERIES_CONFIRMED",
        ],
    )
except Exception:
    silver_options = {}
JOIN_THRESHOLD = float(silver_options.get("JOIN_MATCH_THRESHOLD", str(JOIN_THRESHOLD)))
BLOCK_ON_FAILURE = (
    silver_options.get(
        "BLOCK_ON_QUALITY_FAILURE",
        "true" if BLOCK_ON_FAILURE else "false",
    ).lower()
    == "true"
)

BRONZE_PATH = f"s3://{S3_BUCKET}/bronze/"
SILVER_PATH = f"s3://{S3_BUCKET}/silver/"
output_path = f"{SILVER_PATH}alunos_curado/"
municipality_dimension_output_path = f"{SILVER_PATH}dim_municipio/"
uf_dimension_output_path = f"{SILVER_PATH}dim_uf/"
target_output_paths = {
    "municipio": f"{SILVER_PATH}metas_municipio/",
    "uf": f"{SILVER_PATH}metas_uf/",
    "brasil": f"{SILVER_PATH}metas_brasil/",
}
print("=" * 75)
print(" Iniciando processamento da Camada Silver.")
print(f"   Bucket: {S3_BUCKET}")
print(f"   Run ID: {run_id} | Data: {ingestion_date}")
print(
    f"   Limiar do JOIN: {JOIN_THRESHOLD}% | Interrupção por falha: {BLOCK_ON_FAILURE}"
)
print("=" * 75)


# 1. Carrega e valida o manifesto Bronze concluído mais recente.
table_names = [
    "alunos",
    "uf",
    "municipio",
    "meta_alfabetizacao_brasil",
    "meta_alfabetizacao_uf",
    "meta_alfabetizacao_municipio",
    "dicionario",
    "diretorios_brasil_municipio",
]

print(" 1. Carregando o manifesto Bronze mais recente.")
s3_client = boto3.client("s3")
bronze_manifest = get_latest_bronze_manifest(s3_client, S3_BUCKET)
manifest_prefixes, all_bronze_skipped = validate_bronze_manifest(
    bronze_manifest, S3_BUCKET, table_names
)
print(f" Manifesto Bronze validado: " f"{bronze_manifest['manifest_s3_uri']}")

# Ignora o reprocessamento quando a Bronze não mudou e a tabela Delta já existe.
latest_approved_silver = get_latest_approved_silver_manifest(
    s3_client,
    S3_BUCKET,
)
silver_outputs_exist = bool(latest_approved_silver)
run_table_suffix = re.sub(r"[^A-Za-z0-9_]", "_", run_id)[:40]


def _print_table_preview(dataframe, columns):
    print("\n Preview das primeiras linhas:")
    try:
        sample_rows = dataframe.limit(5).collect()
        print("| " + " | ".join(columns) + " |")
        print("| " + " | ".join(["---"] * len(columns)) + " |")
        for row in sample_rows:
            values = [
                str(row[column]) if row[column] is not None else "NULL"
                for column in columns
            ]
            print("| " + " | ".join(values) + " |")
    except Exception as preview_error:
        print(f"    Não foi possível gerar preview: {preview_error}")


def _profile_duplicate_keys(dataframe, valid_keys, total_rows):
    if not valid_keys:
        print("   ├─ Duplicatas por Chave Negocial : N/A (Chaves não presentes)")
        return False

    distinct_keys = dataframe.select(valid_keys).distinct().count()
    key_duplicates = total_rows - distinct_keys
    duplicate_percent = (
        (key_duplicates / float(total_rows)) * 100.0 if total_rows > 0 else 0.0
    )
    print(
        f"   ├─ Duplicatas por Chave Negocial {valid_keys}: "
        f"{key_duplicates:,} ({duplicate_percent:.2f}%)"
    )
    return key_duplicates > 0


def _diagnose_table(name, dataframe, table_keys):
    print("\n" + "=" * 75)
    print(f" Diagnóstico da tabela: '{name.upper()}'")
    print("=" * 75)

    columns = dataframe.columns
    print("\n Schema / Estrutura de Tipos:")
    for field in dataframe.schema.fields:
        print(f"   ├─ {field.name:<40} : {field.dataType.simpleString()}")

    _print_table_preview(dataframe, columns)

    null_count_columns = [
        F.count(F.when(F.col(column).isNull(), F.lit(1))).alias(f"null_count_{index}")
        for index, column in enumerate(columns)
    ]
    profile = dataframe.agg(
        F.count(F.lit(1)).alias("total_rows"),
        *null_count_columns,
    ).first()
    total_rows = profile["total_rows"]
    print(f" Volume Total: {total_rows:,} registros | {len(columns)} colunas")
    print("\n Diagnóstico de NULOs por Coluna:")
    for index, column in enumerate(columns):
        null_count = profile[f"null_count_{index}"]
        null_percent = (
            (null_count / float(total_rows)) * 100.0 if total_rows > 0 else 0.0
        )
        print(f"   ├─ {column:<40} : {null_count:,} nulos ({null_percent:.2f}%)")

    print("\n Diagnóstico de Duplicidades:")
    distinct_rows = dataframe.distinct().count()
    exact_duplicates = total_rows - distinct_rows
    exact_duplicate_percent = (
        (exact_duplicates / float(total_rows)) * 100.0 if total_rows > 0 else 0.0
    )
    print(
        f"   ├─ Duplicatas Exatas (Linha Inteira) : "
        f"{exact_duplicates:,} ({exact_duplicate_percent:.2f}%)"
    )
    valid_keys = [key for key in table_keys.get(name, []) if key in columns]
    has_key_duplicates = _profile_duplicate_keys(dataframe, valid_keys, total_rows)
    print("=" * 75)
    return valid_keys if has_key_duplicates else None


def _diagnose_tables(tables, table_keys):
    print("\n" + "#" * 75)
    print(" Análise exploratória das entidades de entrada")
    print("#" * 75 + "\n")
    duplicate_keys = {}
    for name, dataframe in tables.items():
        keys = _diagnose_table(name, dataframe, table_keys)
        if keys:
            duplicate_keys[name] = keys
    return duplicate_keys


def _load_bronze_tables():
    tables = {}
    for name in table_names:
        try:
            base_path = f"{BRONZE_PATH}{name}/"
            target_path = manifest_prefixes[name]
            print(f" ├─ Lendo [{name}] de {target_path}")
            tables[name] = spark.read.option("basePath", base_path).parquet(target_path)
        except Exception as error:
            raise RuntimeError(
                f"Não foi possível carregar a entidade Bronze '{name}' "
                f"do prefixo registrado: {manifest_prefixes[name]}."
            ) from error
    return tables


def _deduplicate_tables(tables, duplicate_keys):
    print("\n" + "#" * 75)
    print(" 3. Deduplicação das tabelas com chaves repetidas.")
    print("#" * 75 + "\n")
    for name, key_columns in duplicate_keys.items():
        if name == "diretorios_brasil_municipio":
            raise ValueError(
                "A entidade 'diretorios_brasil_municipio' deve ter "
                "id_municipio único; não é seguro deduplicar essa dimensão."
            )
        if name == "dicionario":
            print(
                "Mantendo as linhas originais de 'dicionario' para validar "
                "mapeamentos duplicados ou conflitantes."
            )
            continue

        print(f"\nAplicando Deduplicação na Tabela {name}...")
        raw_dataframe = tables[name]
        initial_count = raw_dataframe.count()
        deduplicated = deduplicate_by_window(
            df=raw_dataframe,
            key_columns=key_columns,
            order_by_cols=["_ingested_at", "proficiencia"],
            ascending=False,
        )
        tables[name] = deduplicated
        deduplicated_count = deduplicated.count()
        removed_count = initial_count - deduplicated_count
        print(
            f"  └─  Deduplicação concluída: {initial_count:,} ➔ "
            f"{deduplicated_count:,} linhas (Removidos: {removed_count:,}).\n"
        )


def _derive_student_uf(dataframe):
    if "sigla_uf" in dataframe.columns or "id_municipio" not in dataframe.columns:
        return dataframe

    dataframe = dataframe.withColumn(
        "sigla_uf_derived", F.substring(F.col("id_municipio"), 1, 2)
    )
    ibge_uf_map = F.create_map(
        [
            F.lit("11"),
            F.lit("RO"),
            F.lit("12"),
            F.lit("AC"),
            F.lit("13"),
            F.lit("AM"),
            F.lit("14"),
            F.lit("RR"),
            F.lit("15"),
            F.lit("PA"),
            F.lit("16"),
            F.lit("AP"),
            F.lit("17"),
            F.lit("TO"),
            F.lit("21"),
            F.lit("MA"),
            F.lit("22"),
            F.lit("PI"),
            F.lit("23"),
            F.lit("CE"),
            F.lit("24"),
            F.lit("RN"),
            F.lit("25"),
            F.lit("PB"),
            F.lit("26"),
            F.lit("PE"),
            F.lit("27"),
            F.lit("AL"),
            F.lit("28"),
            F.lit("SE"),
            F.lit("29"),
            F.lit("BA"),
            F.lit("31"),
            F.lit("MG"),
            F.lit("32"),
            F.lit("ES"),
            F.lit("33"),
            F.lit("RJ"),
            F.lit("35"),
            F.lit("SP"),
            F.lit("41"),
            F.lit("PR"),
            F.lit("42"),
            F.lit("SC"),
            F.lit("43"),
            F.lit("RS"),
            F.lit("50"),
            F.lit("MS"),
            F.lit("51"),
            F.lit("MT"),
            F.lit("52"),
            F.lit("GO"),
            F.lit("53"),
            F.lit("DF"),
        ]
    )
    dataframe = dataframe.withColumn(
        "sigla_uf", ibge_uf_map[F.col("sigla_uf_derived")]
    ).drop("sigla_uf_derived")
    print("  └─  [Derivação UF] Coluna 'sigla_uf' criada em 'alunos' via código IBGE.")
    return dataframe


def _drop_bronze_metadata(dataframe):
    metadata_columns = ["_ingested_at", "_source", "ref_ano", "ref_mes", "ref_dia"]
    for column in metadata_columns:
        if column in dataframe.columns:
            dataframe = dataframe.drop(column)
    return dataframe


def _drop_partition_columns(dataframe):
    partition_columns = ["ref_ano", "ref_mes", "ref_dia"]
    return dataframe.drop(
        *[column for column in partition_columns if column in dataframe.columns]
    )


def _rename_existing_columns(dataframe, rename_map):
    for old_column, new_column in rename_map.items():
        if old_column in dataframe.columns:
            dataframe = dataframe.withColumnRenamed(old_column, new_column)
    return dataframe


def _prepare_dimensions(tables):
    municipio = add_source_update_date(tables["municipio"])
    municipio = _drop_partition_columns(municipio)
    dictionary = _drop_bronze_metadata(tables["dicionario"])
    municipio = standardize_dictionary_fields(
        municipio,
        dictionary,
        source_table="municipio",
        columns=["rede", "serie"],
    )
    directory = _drop_bronze_metadata(tables["diretorios_brasil_municipio"])

    municipio = enrich_municipality_dimension(
        municipio,
        directory,
        {
            "nome": "nome_municipio",
            "capital_uf": "capital_uf",
            "ddd": "ddd",
            "sigla_uf": "sigla_uf",
            "nome_uf": "nome_uf",
            "nome_regiao": "nome_regiao",
            "amazonia_legal": "amazonia_legal",
            "centroide": "centroide",
        },
    )
    if "amazonia_legal" in municipio.columns:
        municipio = municipio.withColumn(
            "amazonia_legal",
            F.when(
                F.col("amazonia_legal").cast("string").isin("1", "true", "True"),
                F.lit(True),
            )
            .when(
                F.col("amazonia_legal").cast("string").isin("0", "false", "False"),
                F.lit(False),
            )
            .otherwise(F.lit(None).cast("boolean")),
        )
    municipio_rename = {
        "taxa_alfabetizacao": "taxa_alfabetizacao_municipio",
        "media_portugues": "media_portugues_municipio",
    }
    for index in range(9):
        municipio_rename[f"proporcao_aluno_nivel_{index}"] = (
            f"proporcao_aluno_nivel_{index}_municipio"
        )
    return _rename_existing_columns(municipio, municipio_rename)


def _prepare_uf_dimension(tables):
    uf = add_source_update_date(tables["uf"])
    uf = _drop_partition_columns(uf)
    dictionary = _drop_bronze_metadata(tables["dicionario"])
    uf = standardize_dictionary_fields(
        uf,
        dictionary,
        source_table="uf",
        columns=["rede"],
        input_aliases={"Pública": "5"},
    )
    uf = standardize_dictionary_fields(
        uf,
        dictionary,
        source_table="uf",
        columns=["serie"],
    )
    directory_uf = (
        _drop_bronze_metadata(tables["diretorios_brasil_municipio"])
        .select("sigla_uf", "nome_uf", "nome_regiao")
        .filter(F.col("sigla_uf").isNotNull())
        .dropDuplicates(["sigla_uf"])
    )
    uf = uf.join(directory_uf, on="sigla_uf", how="left")
    uf_rename = {
        "taxa_alfabetizacao": "taxa_alfabetizacao_uf",
        "media_portugues": "media_portugues_uf",
    }
    for index in range(9):
        uf_rename[f"proporcao_aluno_nivel_{index}"] = (
            f"proporcao_aluno_nivel_{index}_uf"
        )
    uf = _rename_existing_columns(uf, uf_rename)
    uf = uf.withColumn(
        "_ingested_at", F.col("_ingested_at").cast("timestamp")
    ).withColumn("_processed_silver_at", F.current_timestamp())
    expected_columns = [
        "sigla_uf",
        "nome_uf",
        "nome_regiao",
        "ano",
        "serie",
        "serie_descricao",
        "rede_descricao",
        "taxa_alfabetizacao_uf",
        "media_portugues_uf",
        *[f"proporcao_aluno_nivel_{index}_uf" for index in range(9)],
        "_ingested_at",
        "_source",
        "_source_date_ref",
        "_processed_silver_at",
    ]
    return uf.select(*[F.col(column) for column in expected_columns])


def _join_and_check_quality(tables):
    students = tables["alunos"]
    municipality = _prepare_dimensions(tables)
    print("\n" + "#" * 75)
    print(" 5. Enriquecendo alunos com a geografia municipal.")
    print("#" * 75 + "\n")
    geography = build_municipality_geography_lookup(municipality).select(
        F.col("id_municipio").alias("_municipality_dimension_id"),
        "sigla_uf",
        "nome_municipio",
    )
    joined = (
        students.join(
            geography,
            students["id_municipio"] == F.col("_municipality_dimension_id"),
            how="left",
        )
        .withColumn("_municipio_match_key", F.col("_municipality_dimension_id"))
        .drop("_municipality_dimension_id")
    )
    dictionary = _drop_bronze_metadata(tables["dicionario"])
    joined = standardize_dictionary_fields(
        joined,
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
    print("\n" + "#" * 75)
    print(" 6. Verificando a taxa de correspondência do JOIN...")
    print("#" * 75 + "\n")
    match_ratio, metrics = check_join_ratio(
        df_left=students,
        df_joined=joined,
        match_key_col="_municipio_match_key",
        threshold_percent=JOIN_THRESHOLD,
        raise_on_failure=BLOCK_ON_FAILURE,
    )
    return joined.drop("_municipio_match_key"), municipality, match_ratio, metrics


def _persist_curated_dataset(dataframe):
    print("\n" + "#" * 75)
    print(" 7. Persistindo a Camada Silver em Delta Lake.")
    print("#" * 75 + "\n")
    print(f" Alvo do Dataset Delta Lake: {output_path}")
    if "_source" not in dataframe.columns:
        raise ValueError("A Silver oficial exige a coluna de proveniência '_source'.")
    non_official = (
        dataframe.filter(
            F.col("_source").isNull() | (F.col("_source") != F.lit(SOURCE_DATA))
        )
        .limit(1)
        .count()
    )
    if non_official:
        raise ValueError(
            "A Silver oficial contém linhas sem proveniência "
            f"{SOURCE_DATA}; a publicação foi bloqueada."
        )

    if DeltaTable.isDeltaTable(spark, output_path):
        print(" Tabela Delta existente detectada. Validando o esquema antes do upsert.")
        delta_target = DeltaTable.forPath(spark, output_path)
        target_schema = [
            (field.name, field.dataType.simpleString())
            for field in delta_target.toDF().schema.fields
        ]
        source_schema = [
            (field.name, field.dataType.simpleString())
            for field in dataframe.schema.fields
        ]
        if target_schema != source_schema:
            existing = delta_target.toDF()
            streaming_rows = (
                existing.filter(F.col("_source") == F.lit("streaming_event")).count()
                if "_source" in existing.columns
                else 0
            )
            print(
                " O esquema Delta será refeito a partir da Bronze oficial. "
                f"Registros streaming substituídos nesta migração: {streaming_rows:,}."
            )
            dataframe.write.format("delta").mode("overwrite").option(
                "overwriteSchema", "true"
            ).save(output_path)
        else:
            delta_target.alias("target").merge(
                source=dataframe.alias("source"),
                condition="target.id_aluno = source.id_aluno AND target.ano = source.ano",
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
            print("  Operação MERGE INTO executada com sucesso na tabela Delta Silver!")
    else:
        print(" Criando nova Tabela Delta Silver inicial...")
        dataframe.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(output_path)
        print("  Tabela Delta Silver inicial gravada.")

    try:
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS `{GLUE_DATABASE_NAME}`."
            f"silver_alunos_curado "
            f"USING DELTA LOCATION '{output_path}'"
        )
    except Exception as catalog_error:
        raise RuntimeError(
            f"Não foi possível registrar a tabela Silver no Glue Data Catalog "
            f"('{GLUE_DATABASE_NAME}.silver_alunos_curado')."
        ) from catalog_error
    print(
        f" Tabela Silver registrada no Glue Data Catalog: "
        f"{GLUE_DATABASE_NAME}.silver_alunos_curado"
    )


def _persist_municipality_dimension(dataframe):
    print(
        f" Persistindo a dimensão municipal enriquecida em: "
        f"{municipality_dimension_output_path}"
    )
    dataframe.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(municipality_dimension_output_path)
    try:
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS `{GLUE_DATABASE_NAME}`."
            f"silver_dim_municipio "
            f"USING DELTA LOCATION '{municipality_dimension_output_path}'"
        )
    except Exception as catalog_error:
        raise RuntimeError(
            "Não foi possível registrar a dimensão municipal no Glue Data Catalog "
            f"('{GLUE_DATABASE_NAME}.silver_dim_municipio')."
        ) from catalog_error


def _persist_uf_dimension(dataframe):
    print(
        f" Persistindo a dimensão de UF enriquecida em: " f"{uf_dimension_output_path}"
    )
    dataframe.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(uf_dimension_output_path)
    try:
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS `{GLUE_DATABASE_NAME}`."
            f"silver_dim_uf "
            f"USING DELTA LOCATION '{uf_dimension_output_path}'"
        )
    except Exception as catalog_error:
        raise RuntimeError(
            "Não foi possível registrar a dimensão de UF no Glue Data Catalog "
            f"('{GLUE_DATABASE_NAME}.silver_dim_uf')."
        ) from catalog_error


def _persist_official_targets(targets):
    table_names_by_level = {
        "municipio": "silver_metas_municipio",
        "uf": "silver_metas_uf",
        "brasil": "silver_metas_brasil",
    }
    for level, dataframe in targets.items():
        target_path = target_output_paths[level]
        dataframe.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(target_path)
        table_name = table_names_by_level[level]
        try:
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS `{GLUE_DATABASE_NAME}`.`{table_name}` "
                f"USING DELTA LOCATION '{target_path}'"
            )
        except Exception as catalog_error:
            raise RuntimeError(
                f"Não foi possível registrar a tabela Silver "
                f"'{GLUE_DATABASE_NAME}.{table_name}'."
            ) from catalog_error


def _save_silver_manifest(
    metrics,
    match_ratio,
    output_rows,
    municipality_dimension_rows,
    uf_dimension_rows,
    target_counts,
    quality_report_uri,
    quality_gate_passed,
):
    try:
        manifest_data = {
            "job_name": job_name,
            "run_id": run_id,
            "ingestion_date": ingestion_date,
            "status": "SUCCEEDED",
            "input_rows": int(metrics.get("total_left", 0)),
            "output_rows": output_rows,
            "matched_municipality_rows": int(metrics.get("total_matched", 0)),
            "match_ratio": float(metrics.get("match_ratio", 0.0)),
            "gate_status": "APPROVED" if quality_gate_passed else "FAILED",
            "quality_gate_passed": quality_gate_passed,
            "join_match_ratio_percent": float(match_ratio),
            "s3_path": output_path,
            "silver_s3_prefix": output_path,
            "silver_transform_version": SILVER_TRANSFORM_VERSION,
            "official_student_s3_prefix": output_path,
            "silver_dim_municipio_s3_prefix": municipality_dimension_output_path,
            "silver_dim_municipio_rows": municipality_dimension_rows,
            "silver_dim_uf_s3_prefix": uf_dimension_output_path,
            "silver_dim_uf_rows": uf_dimension_rows,
            "official_target_s3_prefixes": target_output_paths,
            "official_target_rows_by_level": target_counts,
            "source_manifest": bronze_manifest.get("manifest_s3_uri"),
            "quality_report_s3_uri": quality_report_uri,
        }
        manifest_key = (
            f"auditoria/silver/ingestion_date={ingestion_date}/"
            f"run_id={run_id}/manifest.json"
        )
        s3_client.put_object(
            Bucket=S3_BUCKET,
            Key=manifest_key,
            Body=json.dumps(manifest_data, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
    except ClientError as manifest_error:
        raise RuntimeError(
            f"Não foi possível salvar o manifesto Silver em "
            f"s3://{S3_BUCKET}/{manifest_key}."
        ) from manifest_error
    print(f" Manifesto Silver salvo: s3://{S3_BUCKET}/{manifest_key}")


if (
    silver_outputs_exist
    and all_bronze_skipped
    and latest_approved_silver.get("silver_transform_version")
    == SILVER_TRANSFORM_VERSION
):
    print("\n" + "=" * 75)
    print(" A Camada Bronze não apresenta versões novas.")
    print(" O conjunto Delta existente será mantido.")
    print("=" * 75)

    # Emite manifesto Silver com status SKIPPED
    manifest_data = {
        "job_name": job_name,
        "run_id": run_id,
        "ingestion_date": ingestion_date,
        "status": "SKIPPED (Already Up-to-Date)",
        "gate_status": "APPROVED",
        "publication_status": "COMMITTED",
        "quality_gate_passed": True,
        "s3_path": latest_approved_silver["official_student_s3_prefix"],
        "official_student_s3_prefix": latest_approved_silver[
            "official_student_s3_prefix"
        ],
        "official_target_s3_prefixes": latest_approved_silver[
            "official_target_s3_prefixes"
        ],
        "silver_dim_municipio_s3_prefix": latest_approved_silver.get(
            "silver_dim_municipio_s3_prefix", municipality_dimension_output_path
        ),
        "silver_dim_municipio_rows": latest_approved_silver.get(
            "silver_dim_municipio_rows"
        ),
        "silver_dim_uf_s3_prefix": latest_approved_silver.get(
            "silver_dim_uf_s3_prefix", uf_dimension_output_path
        ),
        "silver_dim_uf_rows": latest_approved_silver.get("silver_dim_uf_rows"),
        "silver_transform_version": SILVER_TRANSFORM_VERSION,
        "official_target_rows_by_level": latest_approved_silver.get(
            "official_target_rows_by_level"
        ),
        "source_manifest": latest_approved_silver.get("source_manifest"),
        "quality_report_s3_uri": latest_approved_silver.get("quality_report_s3_uri"),
    }
    manifest_key = (
        f"auditoria/silver/ingestion_date={ingestion_date}/"
        f"run_id={run_id}/manifest.json"
    )
    try:
        s3_client.put_object(
            Bucket=S3_BUCKET,
            Key=manifest_key,
            Body=json.dumps(manifest_data, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
    except ClientError as error:
        raise RuntimeError(
            f"Não foi possível salvar o manifesto Silver em "
            f"s3://{S3_BUCKET}/{manifest_key}."
        ) from error
    print(f" Manifesto Silver salvo: s3://{S3_BUCKET}/{manifest_key}")

else:
    # Lê apenas as partições validadas no manifesto Bronze.
    tables = _load_bronze_tables()

    # Chaves de negócio para diagnóstico de duplicidades por tabela
    TABLE_KEYS = {
        "alunos": ["id_aluno", "id_municipio", "id_escola", "ano", "rede", "serie"],
        "municipio": ["id_municipio", "ano", "rede", "serie"],
        "diretorios_brasil_municipio": ["id_municipio"],
        "uf": ["sigla_uf", "ano", "rede", "serie"],
        "meta_alfabetizacao_brasil": ["ano", "rede"],
        "meta_alfabetizacao_uf": ["sigla_uf", "ano", "rede"],
        "meta_alfabetizacao_municipio": ["id_municipio", "ano", "rede"],
        "dicionario": ["id_tabela", "nome_coluna", "chave"],
    }

    # 2. Análise exploratória das entidades de entrada
    print("\n" + "#" * 75)
    print(" Análise exploratória das entidades de entrada")
    print("#" * 75 + "\n")

    tables_key_duplicate = _diagnose_tables(tables, TABLE_KEYS)

    # 3. Deduplicação Ativa nas tabelas duplicadas
    _deduplicate_tables(tables, tables_key_duplicate)

    # 4. Limpeza, Padronização e Eliminação de Colisão de Métricas
    print("\n" + "#" * 75)
    print(" 4. Executando Limpeza, Padronização e Eliminação de Colisão de Métricas...")
    print("#" * 75 + "\n")

    # 4. Limpeza, padronização, JOIN relacional e validação de qualidade.
    df_joined, df_municipality_dimension, match_ratio, metrics = (
        _join_and_check_quality(tables)
    )
    df_uf_dimension = _prepare_uf_dimension(tables)

    # Timestamp de processamento da camada Silver
    df_joined = df_joined.withColumn("_processed_silver_at", F.current_timestamp())
    df_joined = project_curated_students(df_joined)
    df_municipality_dimension = df_municipality_dimension.withColumn(
        "_ingested_at", F.col("_ingested_at").cast("timestamp")
    ).withColumn("_processed_silver_at", F.current_timestamp())
    output_rows = df_joined.count()
    municipality_dimension_rows = df_municipality_dimension.count()
    uf_dimension_rows = df_uf_dimension.count()

    target_sources = {
        "municipio": "meta_alfabetizacao_municipio",
        "uf": "meta_alfabetizacao_uf",
        "brasil": "meta_alfabetizacao_brasil",
    }

    # Mapeamento de chaves negociais por nível para pegar o snapshot mais recente de metas
    target_keys = {
        "municipio": ["id_municipio", "ano", "rede"],
        "uf": ["sigla_uf", "ano", "rede"],
        "brasil": ["ano", "rede"],
    }
    target_dictionary_tables = {
        "municipio": "municipio",
        "uf": "uf",
        "brasil": "uf",
    }

    try:
        targets_cleaned = {}
        dictionary = _drop_bronze_metadata(tables["dicionario"])
        for level, source_name in target_sources.items():
            df_raw = tables[source_name]

            # 1. Deduplica mantendo o registro mais recente (_ingested_at / ano)
            valid_keys = [key for key in target_keys[level] if key in df_raw.columns]
            order_cols = (
                ["ano", "_ingested_at"] if "_ingested_at" in df_raw.columns else ["ano"]
            )

            df_dedup = deduplicate_by_window(
                df=df_raw,
                key_columns=valid_keys,
                order_by_cols=order_cols,
                ascending=False,
            )

            # 2. Remove metadados exclusivos da Bronze após a deduplicação e adiciona _source_date_ref
            df_clean = add_source_update_date(df_dedup)
            df_clean = _drop_bronze_metadata(df_clean)
            df_clean = standardize_dictionary_fields(
                df_clean,
                dictionary,
                source_table=target_dictionary_tables[level],
                columns=["rede"],
                input_aliases={"Pública": "5"},
            )

            # 3. Adiciona origem e carimbo de data/hora Silver
            df_clean = df_clean.withColumn("_source", F.lit(SOURCE_DATA))
            targets_cleaned[level] = df_clean.withColumn(
                "_processed_silver_at", F.current_timestamp()
            )

    except ValueError as error:
        quality_report_key = (
            f"auditoria/silver/ingestion_date={ingestion_date}/run_id={run_id}/"
            "quality_report.json"
        )
        report = {
            "run_id": run_id,
            "layer": "silver",
            "status": "FAILED",
            "checks": [
                quality_check_result(
                    rule_id="SILVER-OFFICIAL-TARGET-CONTRACT",
                    scope="all",
                    status="FAIL",
                    blocking=True,
                    source="bronze_official_targets",
                    detail=str(error),
                )
            ],
        }
        persist_quality_report(s3_client, S3_BUCKET, quality_report_key, report)
        raise
    target_counts = {
        level: dataframe.count() for level, dataframe in targets_cleaned.items()
    }

    match_passed = match_ratio >= JOIN_THRESHOLD
    match_status = "PASS" if match_passed else ("FAIL" if BLOCK_ON_FAILURE else "WARN")
    cardinality_passed = output_rows == int(metrics.get("total_left", 0))

    dup_rows, dup_pct = check_uniqueness(
        df_joined, ["id_aluno", "ano"], raise_on_failure=False
    )
    uniqueness_status = (
        "PASS" if dup_rows == 0 else ("FAIL" if BLOCK_ON_FAILURE else "WARN")
    )

    # Colunas estruturais obrigatórias (0% de nulos tolerado) e colunas com pequena lacuna conhecida na fonte (<= 1.0%)
    strict_student_columns = [
        "id_aluno",
        "ano",
        "serie",
        "alfabetizado",
    ]
    relaxed_student_columns = [
        "id_municipio",
        "rede",
    ]
    strict_null_metrics = check_null_threshold(
        df_joined,
        strict_student_columns,
        max_null_percent=0.0,
        raise_on_failure=False,
    )
    relaxed_null_metrics = check_null_threshold(
        df_joined,
        relaxed_student_columns,
        max_null_percent=1.0,
        raise_on_failure=False,
    )
    null_metrics = {**strict_null_metrics, **relaxed_null_metrics}
    failed_null_cols = {
        **{col: pct for col, pct in strict_null_metrics.items() if pct > 0.0},
        **{col: pct for col, pct in relaxed_null_metrics.items() if pct > 1.0},
    }
    null_status = (
        "PASS" if not failed_null_cols else ("FAIL" if BLOCK_ON_FAILURE else "WARN")
    )

    quality_checks = [
        quality_check_result(
            rule_id="SILVER-MUNICIPALITY-MATCH-RATIO",
            scope="students",
            status=match_status,
            blocking=BLOCK_ON_FAILURE,
            threshold=JOIN_THRESHOLD,
            observed=match_ratio,
            denominator=metrics.get("total_left"),
            source="municipality_dimension_join",
        ),
        quality_check_result(
            rule_id="SILVER-JOIN-CARDINALITY",
            scope="students",
            status="PASS" if cardinality_passed else "FAIL",
            blocking=True,
            observed=output_rows,
            denominator=metrics.get("total_left"),
            source="students_to_dimensions_left_joins",
            detail="Os joins dimensionais não podem multiplicar linhas de alunos.",
        ),
        quality_check_result(
            rule_id="SILVER-STUDENTS-UNIQUENESS",
            scope="students",
            status=uniqueness_status,
            blocking=BLOCK_ON_FAILURE,
            threshold=0,
            observed=dup_rows,
            denominator=output_rows,
            source="silver_alunos_curado",
            detail=f"Duplicidade na chave (id_aluno, ano): {dup_rows:,} linhas ({dup_pct:.2f}%).",
        ),
        quality_check_result(
            rule_id="SILVER-STUDENTS-NULL-THRESHOLD",
            scope="students",
            status=null_status,
            blocking=BLOCK_ON_FAILURE,
            threshold=1.0,
            observed=max(null_metrics.values(), default=0.0),
            denominator=output_rows,
            source="silver_alunos_curado",
            detail=(
                "Colunas críticas dentro dos limites de nulidade (0% estruturais / <=1% geografia-rede)."
                if not failed_null_cols
                else f"Colunas críticas acima do limite de nulidade: {failed_null_cols}"
            ),
        ),
    ]
    has_blocking_failure = any(
        check["status"] == "FAIL" and check["blocking"] for check in quality_checks
    )
    quality_report_key = (
        f"auditoria/silver/ingestion_date={ingestion_date}/run_id={run_id}/"
        "quality_report.json"
    )
    quality_report = {
        "run_id": run_id,
        "layer": "silver",
        "status": "FAILED" if has_blocking_failure else "APPROVED",
        "checks": quality_checks,
    }
    persist_quality_report(s3_client, S3_BUCKET, quality_report_key, quality_report)
    if quality_report["status"] != "APPROVED":
        raise ValueError(
            "Gates de qualidade Silver reprovados; a execução não foi publicada."
        )
    quality_report_uri = f"s3://{S3_BUCKET}/{quality_report_key}"

    _persist_municipality_dimension(df_municipality_dimension)
    _persist_uf_dimension(df_uf_dimension)
    _persist_curated_dataset(df_joined)
    _persist_official_targets(targets_cleaned)
    _save_silver_manifest(
        metrics,
        match_ratio,
        output_rows,
        municipality_dimension_rows,
        uf_dimension_rows,
        target_counts,
        quality_report_uri,
        not has_blocking_failure,
    )

print("\n" + "=" * 75)
print("Camada Silver concluída.")
print("=" * 75)
