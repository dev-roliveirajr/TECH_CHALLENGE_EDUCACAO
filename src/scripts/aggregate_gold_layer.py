"""
===============================================================================
JOB AWS GLUE - CAMADA GOLD (src/scripts/aggregate_gold_layer.py)
===============================================================================
Descrição: Consolidação dos indicadores educacionais (Metas vs. Resultados) por
Município, UF e Brasil, e geração da Feature Store para Machine Learning.
===============================================================================
"""

import sys
import os
import json
import datetime
import boto3
from botocore.exceptions import ClientError
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
import pyspark.sql.functions as F
from gold_aggregation import (
    GOLD_TRANSFORM_VERSION,
    aggregate_indicators,
    aggregate_public_indicators,
    attach_meta_indicators,
    attach_municipal_meta_indicators,
    attach_official_municipal_rates,
    attach_official_uf_rates,
    build_alunos_features,
    compare_to_official_target,
    should_skip_gold_processing,
)
from manifest_lib import get_latest_manifest

# Importa funções de validação cruzada e governança da biblioteca de qualidade
try:
    from quality_lib import check_cross_validation
except ImportError:
    check_cross_validation = None

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Obter parâmetros de execução passados pelo Glue Job
args = getResolvedOptions(sys.argv, ["JOB_NAME", "GLUE_DATABASE_NAME"])
job_name = args["JOB_NAME"]
GLUE_DATABASE_NAME = args["GLUE_DATABASE_NAME"]

S3_BUCKET = os.getenv("S3_BUCKET_NAME")
if not S3_BUCKET:
    try:
        args_s3 = getResolvedOptions(sys.argv, ["S3_BUCKET_NAME"])
        S3_BUCKET = args_s3["S3_BUCKET_NAME"]
    except Exception:
        pass

if not S3_BUCKET:
    raise ValueError("A variável/argumento S3_BUCKET_NAME não foi definida.")

# Definição dos caminhos no S3
SILVER_PATH = f"s3://{S3_BUCKET}/silver/alunos_curado/"
SILVER_MUNICIPALITY_DIM_PATH = f"s3://{S3_BUCKET}/silver/dim_municipio/"
SILVER_UF_DIM_PATH = f"s3://{S3_BUCKET}/silver/dim_uf/"
GOLD_PATH = f"s3://{S3_BUCKET}/gold/"
AUDIT_PATH = f"s3://{S3_BUCKET}/auditoria/gold/"

run_id = os.getenv(
    "GLUE_RUN_ID",
    os.getenv(
        "JOB_RUN_ID", f"gld_{datetime.datetime.utcnow().strftime('%Y%m%d_%H%M%S')}"
    ),
)
ingestion_date = datetime.datetime.utcnow().strftime("%Y-%m-%d")

print("=" * 75)
print(" INICIANDO PROCESSAMENTO DA CAMADA GOLD - INDICADORES E FEATURE STORE")
print(f"   Bucket: {S3_BUCKET}")
print(f"   Run ID: {run_id} | Data: {ingestion_date}")
print("=" * 75)


def get_latest_silver_manifest(bucket_name):
    """Localiza e lê o último manifesto de auditoria gerado pela Camada Silver."""
    return get_latest_manifest(
        boto3.client("s3"),
        bucket_name,
        "auditoria/silver/",
        "Camada Silver",
    )


silver_manifest = get_latest_silver_manifest(S3_BUCKET)
silver_status = silver_manifest.get("status") if silver_manifest else None

gold_paths = {
    "desempenho_municipios": f"{GOLD_PATH}gold_desempenho_municipios/",
    "desempenho_ufs": f"{GOLD_PATH}gold_desempenho_ufs/",
    "desempenho_brasil": f"{GOLD_PATH}gold_desempenho_brasil/",
    "alunos_features": f"{GOLD_PATH}gold_alunos_features/",
}

# Check de Short-Circuit para a Gold se a Silver deu SKIPPED e a Gold já existe
s3_client = boto3.client("s3")
latest_gold_manifest = get_latest_manifest(
    s3_client,
    S3_BUCKET,
    "auditoria/gold/",
    "Camada Gold",
)
previous_transform_version = (
    latest_gold_manifest.get("gold_transform_version") if latest_gold_manifest else None
)


def check_s3_path_has_objects(prefix):
    try:
        resp = s3_client.list_objects_v2(
            Bucket=S3_BUCKET, Prefix=prefix.replace(f"s3://{S3_BUCKET}/", ""), MaxKeys=1
        )
        return "Contents" in resp and len(resp["Contents"]) > 0
    except Exception:
        return False


def _read_silver_dataset():
    print(f" 1. Lendo dataset curado da Camada Silver em: {SILVER_PATH}")
    try:
        try:
            dataframe = spark.read.format("delta").load(SILVER_PATH)
            print(
                "  └─  Conexão realizada via leitor Delta Lake nativo (_delta_log/ ativado)."
            )
        except Exception as delta_error:
            print(
                f"  └─  Aviso ao carregar como Delta ({delta_error}). "
                "Recorrendo ao leitor Parquet..."
            )
            dataframe = spark.read.parquet(SILVER_PATH)
        row_count = dataframe.count()
        print(f"  └─  Registros ativos lidos do snapshot Silver: {row_count:,}")
        return dataframe, row_count
    except Exception as error:
        raise RuntimeError(
            f" Falha ao carregar dados curados da Camada Silver: {str(error)}"
        ) from error


def _read_silver_municipality_dimension():
    print(
        "  Lendo a dimensão municipal da Camada Silver em: "
        f"{SILVER_MUNICIPALITY_DIM_PATH}"
    )
    try:
        try:
            return spark.read.format("delta").load(SILVER_MUNICIPALITY_DIM_PATH)
        except Exception as delta_error:
            try:
                dataframe = spark.read.parquet(SILVER_MUNICIPALITY_DIM_PATH)
                print(
                    "  └─  Dimensão municipal lida como Parquet "
                    f"(Delta indisponível: {delta_error})."
                )
                return dataframe
            except Exception as parquet_error:
                raise RuntimeError(
                    "Falha ao carregar a dimensão municipal Silver em "
                    f"{SILVER_MUNICIPALITY_DIM_PATH}; leitura Delta: {delta_error}; "
                    f"leitura Parquet: {parquet_error}"
                ) from parquet_error
    except RuntimeError:
        raise
    except Exception as error:
        raise RuntimeError(
            "Falha ao carregar a dimensão municipal da Camada Silver."
        ) from error


def _read_silver_uf_dimension():
    print("  Lendo a dimensão de UF da Camada Silver em: " f"{SILVER_UF_DIM_PATH}")
    try:
        try:
            return spark.read.format("delta").load(SILVER_UF_DIM_PATH)
        except Exception as delta_error:
            try:
                dataframe = spark.read.parquet(SILVER_UF_DIM_PATH)
                print(
                    "  └─  Dimensão de UF lida como Parquet "
                    f"(Delta indisponível: {delta_error})."
                )
                return dataframe
            except Exception as parquet_error:
                raise RuntimeError(
                    "Falha ao carregar a dimensão de UF Silver em "
                    f"{SILVER_UF_DIM_PATH}; leitura Delta: {delta_error}; "
                    f"leitura Parquet: {parquet_error}"
                ) from parquet_error
    except RuntimeError:
        raise
    except Exception as error:
        raise RuntimeError(
            "Falha ao carregar a dimensão de UF da Camada Silver."
        ) from error


def _read_silver_metas(level):
    """Lê a tabela curada de metas da Silver para um determinado domínio."""
    path = f"s3://{S3_BUCKET}/silver/metas_{level}/"
    try:
        try:
            return spark.read.format("delta").load(path)
        except Exception as delta_error:
            try:
                dataframe = spark.read.parquet(path)
                print(
                    f"  └─  Metas de {level} carregadas como Parquet "
                    f"(Delta indisponível: {delta_error})."
                )
                return dataframe
            except Exception as parquet_error:
                raise RuntimeError(
                    f"Falha ao carregar metas Silver de {level} em {path}; "
                    f"leitura Delta: {delta_error}; leitura Parquet: {parquet_error}"
                ) from parquet_error
    except RuntimeError:
        raise
    except Exception as error:
        raise RuntimeError(
            f"Falha ao carregar metas Silver de {level} em {path}."
        ) from error


def _meta_join_metrics(dataframe):
    counts = dataframe.agg(
        F.count("*").alias("rows"),
        F.sum(F.when(F.col("meta_ano_vigente").isNotNull(), 1).otherwise(0)).alias(
            "matched_rows"
        ),
    ).first()
    total_rows = counts["rows"]
    matched_rows = counts["matched_rows"] or 0
    return {
        "rows": total_rows,
        "matched_rows": matched_rows,
        "unmatched_rows": total_rows - matched_rows,
    }


def _validate_indicators(df_indicadores_mun):
    print(" 3. Executando validação cruzada municipal com a taxa publicada...")
    cv_passed = True
    cv_diff = 0.0
    if check_cross_validation:
        avg_divergence, _ = check_cross_validation(
            df_recalculated=df_indicadores_mun,
            calculated_col="taxa_alfabetizacao_recalculada",
            published_col="taxa_alfabetizacao_oficial_inep",
            max_divergence_percent=2.0,
            raise_on_failure=True,
        )
        cv_diff = float(avg_divergence)
        cv_passed = cv_diff <= 2.0
    return cv_passed, cv_diff


def _write_gold_datasets(datasets):
    print(" 6. Salvando datasets Gold em Parquet...")
    for dataset_name, dataframe in datasets.items():
        target_path = gold_paths[dataset_name]
        dataframe.write.mode("overwrite").parquet(target_path)
        print(f"  └─  {dataset_name} salvo em: {target_path}")


def _register_gold_tables(replace_existing=False):
    print("\n Registrando tabelas Gold no Athena / Glue Data Catalog...")

    catalog_tables = [
        ("gold_desempenho_municipios", "desempenho_municipios"),
        ("gold_desempenho_ufs", "desempenho_ufs"),
        ("gold_desempenho_brasil", "desempenho_brasil"),
        ("gold_alunos_features", "alunos_features"),
    ]

    for table_name, dataset_name in catalog_tables:
        table_path = gold_paths[dataset_name]
        qualified_table = f"`{GLUE_DATABASE_NAME}`.`{table_name}`"
        try:
            if replace_existing:
                spark.sql(f"DROP TABLE IF EXISTS {qualified_table}")
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {qualified_table} "
                f"USING PARQUET LOCATION '{table_path}'"
            )
            print(
                f"  Tabela `{GLUE_DATABASE_NAME}`.`{table_name}` registrada no catálogo."
            )
        except Exception as catalog_error:
            raise RuntimeError(
                f"Falha ao registrar a tabela Gold `{table_name}` no catálogo."
            ) from catalog_error


def _save_gold_manifest(manifest_content):
    manifest_s3_key = (
        f"auditoria/gold/ingestion_date={ingestion_date}/run_id={run_id}/manifest.json"
    )
    print(
        f" 7. Gravando Manifesto de Auditoria Gold em: "
        f"s3://{S3_BUCKET}/{manifest_s3_key}"
    )

    try:
        s3_client.put_object(
            Bucket=S3_BUCKET,
            Key=manifest_s3_key,
            Body=json.dumps(manifest_content, indent=2),
            ContentType="application/json",
        )
        print("  Manifesto Gold gravado.")
    except ClientError as manifest_error:
        raise RuntimeError(
            f"Não foi possível salvar o manifesto Gold em "
            f"s3://{S3_BUCKET}/{manifest_s3_key}."
        ) from manifest_error


gold_already_built = all(
    check_s3_path_has_objects(path) for path in gold_paths.values()
)

if should_skip_gold_processing(
    silver_status,
    gold_already_built,
    previous_transform_version,
):
    print("\n" + "=" * 75)
    print(" Camada Silver permaneceu inalterada (Status SKIPPED).")
    print("   Os datasets da Camada Gold já estão atualizados no S3.")
    print("   Processamento da Camada Gold ignorado.")
    print("=" * 75)

    manifest_content = {
        "job_name": "03_gold_aggregation",
        "run_id": run_id,
        "ingestion_date": ingestion_date,
        "status": "SKIPPED (Already Up-to-Date)",
        "gold_transform_version": GOLD_TRANSFORM_VERSION,
        "timestamp_utc": datetime.datetime.utcnow().isoformat(),
        "message": "Nenhuma alteração na Silver. Datasets Gold mantidos sem re-computação.",
        "gold_s3_prefixes": {
            **gold_paths,
        },
    }
    manifest_s3_key = (
        f"auditoria/gold/ingestion_date={ingestion_date}/run_id={run_id}/manifest.json"
    )
    try:
        s3_client.put_object(
            Bucket=S3_BUCKET,
            Key=manifest_s3_key,
            Body=json.dumps(manifest_content, indent=2),
            ContentType="application/json",
        )
    except ClientError as error:
        raise RuntimeError(
            f"Não foi possível salvar o manifesto Gold em "
            f"s3://{S3_BUCKET}/{manifest_s3_key}."
        ) from error
    print(f" Manifesto Gold SKIPPED salvo: s3://{S3_BUCKET}/{manifest_s3_key}")
else:
    # 1. Leitura do Dataset Curado da Camada Silver
    df_silver, total_silver_rows = _read_silver_dataset()
    df_municipality_dimension = _read_silver_municipality_dimension()
    df_uf_dimension = _read_silver_uf_dimension()

    # 2. Agregação ponderada por chave analítica.
    print(" 2. Calculando indicadores ponderados municipais, estaduais e nacionais...")
    df_avaliados = df_silver.filter(
        F.col("proficiencia").isNotNull() & F.col("peso_aluno").isNotNull()
    ).withColumn("rede", F.col("rede").cast("string"))

    # Regras de elegibilidade obrigatórias por granularidade de desempenho
    df_avaliados_mun = df_avaliados.filter(
        F.col("ano").isNotNull()
        & F.col("id_municipio").isNotNull()
        & (F.trim(F.col("id_municipio").cast("string")) != "")
        & F.col("rede").isNotNull()
        & (F.trim(F.col("rede").cast("string")) != "")
    )
    df_avaliados_uf = df_avaliados.filter(
        F.col("ano").isNotNull()
        & F.col("sigla_uf").isNotNull()
        & (F.trim(F.col("sigla_uf").cast("string")) != "")
        & F.col("rede").isNotNull()
        & (F.trim(F.col("rede").cast("string")) != "")
    )
    df_avaliados_brasil = df_avaliados.filter(
        F.col("ano").isNotNull()
        & F.col("rede").isNotNull()
        & (F.trim(F.col("rede").cast("string")) != "")
    )

    df_indicadores_mun = aggregate_indicators(
        attach_official_municipal_rates(df_avaliados_mun, df_municipality_dimension),
        [
            "id_municipio",
            "sigla_uf",
            "ano",
            "rede",
            "rede_descricao",
            "serie",
            "serie_descricao",
        ],
        "taxa_alfabetizacao_municipio",
    )
    df_indicadores_uf = aggregate_indicators(
        attach_official_uf_rates(df_avaliados_uf, df_uf_dimension),
        ["sigla_uf", "ano", "rede", "rede_descricao", "serie", "serie_descricao"],
        "taxa_alfabetizacao_uf",
    )
    df_indicadores_brasil = aggregate_indicators(
        df_avaliados_brasil,
        ["ano", "rede", "rede_descricao", "serie", "serie_descricao"],
    )
    df_indicadores_uf_public = aggregate_public_indicators(
        df_avaliados_uf,
        ["sigla_uf", "ano", "rede_descricao", "serie", "serie_descricao"],
        uf_dimension=df_uf_dimension,
    )
    df_indicadores_brasil_public = aggregate_public_indicators(
        df_avaliados_brasil,
        ["ano", "rede_descricao", "serie", "serie_descricao"],
    )

    # 3. Validação cruzada bloqueante no nível municipal.
    cv_passed, cv_diff = _validate_indicators(df_indicadores_mun)

    # 4. Leitura das tabelas de metas da Silver e comparação dinâmica por ano
    print(" 4. Construindo comparativos contra as metas oficiais pactuadas por ano...")
    df_metas_mun_silver = _read_silver_metas("municipio")
    df_metas_uf_silver = _read_silver_metas("uf")
    df_metas_br_silver = _read_silver_metas("brasil")
    meta_input_counts = {
        "municipio": df_metas_mun_silver.count(),
        "uf": df_metas_uf_silver.count(),
        "brasil": df_metas_br_silver.count(),
    }
    print(
        "  └─  Metas Silver carregadas: "
        + ", ".join(f"{level}={count:,}" for level, count in meta_input_counts.items())
    )

    df_desempenho_metas = compare_to_official_target(
        df_indicadores_mun, "3", df_metas_mun_silver, "id_municipio"
    )
    df_desempenho_municipios = attach_municipal_meta_indicators(
        df_indicadores_mun,
        df_desempenho_metas,
    ).drop("rede", "serie")

    df_desempenho_metas_uf = compare_to_official_target(
        df_indicadores_uf_public, "5", df_metas_uf_silver, "sigla_uf"
    )
    df_uf_all = df_indicadores_uf.unionByName(df_indicadores_uf_public)
    df_desempenho_ufs = attach_meta_indicators(
        df_uf_all,
        df_desempenho_metas_uf,
        ["sigla_uf", "ano", "rede", "serie"],
    ).select(
        "sigla_uf",
        "ano",
        "rede_descricao",
        "serie_descricao",
        "total_alunos_avaliados",
        "soma_peso_amostral",
        "soma_peso_alfabetizados",
        "total_alunos_alfabetizados",
        "media_proficiencia_simples",
        "taxa_alfabetizacao_oficial_inep",
        "taxa_alfabetizacao_recalculada",
        "meta_alfabetizacao_ano",
        "meta_alfabetizacao_2030",
        "gap_meta_ano_pp",
        "gap_meta_2030_pp",
        "status_meta_ano",
        "status_meta_2030",
    )

    df_desempenho_metas_brasil = compare_to_official_target(
        df_indicadores_brasil_public, "5", df_metas_br_silver, None
    )
    df_brasil_all = df_indicadores_brasil.unionByName(df_indicadores_brasil_public)
    df_desempenho_brasil = attach_meta_indicators(
        df_brasil_all,
        df_desempenho_metas_brasil,
        ["ano", "rede", "serie"],
    ).select(
        "ano",
        "rede_descricao",
        "serie_descricao",
        "total_alunos_avaliados",
        "soma_peso_amostral",
        "soma_peso_alfabetizados",
        "total_alunos_alfabetizados",
        "media_proficiencia_simples",
        "taxa_alfabetizacao_oficial_inep",
        "taxa_alfabetizacao_recalculada",
        "meta_alfabetizacao_ano",
        "meta_alfabetizacao_2030",
        "gap_meta_ano_pp",
        "gap_meta_2030_pp",
        "status_meta_ano",
        "status_meta_2030",
    )

    meta_join_metrics = {
        level: _meta_join_metrics(dataframe)
        for level, dataframe in (
            ("municipio", df_desempenho_metas),
            ("uf", df_desempenho_metas_uf),
            ("brasil", df_desempenho_metas_brasil),
        )
    }

    # 5. Feature Store Gold em nível de aluno.
    print(" 5. Construindo gold_alunos_features...")
    df_avaliados_features = df_avaliados_mun.filter(
        F.col("sigla_uf").isNotNull() & (F.trim(F.col("sigla_uf").cast("string")) != "")
    )

    df_alunos_features = build_alunos_features(
        df_avaliados_features,
        df_municipality_dimension,
        df_uf_dimension,
    )

    # 6. Gravação dos datasets Gold no S3.
    gold_datasets = {
        "desempenho_municipios": df_desempenho_municipios,
        "desempenho_ufs": df_desempenho_ufs,
        "desempenho_brasil": df_desempenho_brasil,
        "alunos_features": df_alunos_features,
    }
    dataset_counts = {
        name: dataframe.count() for name, dataframe in gold_datasets.items()
    }
    print(
        "  └─  Datasets Gold calculados: "
        + ", ".join(f"{name}={count:,}" for name, count in dataset_counts.items())
    )

    _write_gold_datasets(gold_datasets)
    _register_gold_tables(
        replace_existing=previous_transform_version != GOLD_TRANSFORM_VERSION
    )

    # 7. Geração do Manifesto de Auditoria da Camada Gold no S3
    manifest_content = {
        "job_name": "03_gold_aggregation",
        "run_id": run_id,
        "ingestion_date": ingestion_date,
        "status": "SUCCEEDED",
        "gold_transform_version": GOLD_TRANSFORM_VERSION,
        "timestamp_utc": datetime.datetime.utcnow().isoformat(),
        "input_rows_silver": total_silver_rows,
        "output_rows_by_dataset": dataset_counts,
        "input_rows_metas_by_level": meta_input_counts,
        "meta_matches_by_level": meta_join_metrics,
        "cross_validation_passed": cv_passed,
        "cross_validation_diff_percent": round(cv_diff, 4),
        "target_meta_pactuada": "Dinamica por Ano (meta_alfabetizacao_YYYY)",
        "gold_s3_prefixes": {
            **gold_paths,
        },
    }

    _save_gold_manifest(manifest_content)
    print("=" * 75)
    print("Camada Gold concluída.")
    print("=" * 75)
