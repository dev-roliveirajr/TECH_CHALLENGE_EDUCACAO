"""Reusable Spark transformations for Gold-level student indicators."""

from pyspark.sql import functions as F

FEATURE_COLUMNS = [
    "id_municipio",
    "sigla_uf",
    "ano",
    "rede",
    "serie",
    "total_alunos_avaliados",
    "soma_peso_amostral",
    "media_proficiencia_simples",
]

GOLD_TRANSFORM_VERSION = "2026-12-annual-target-source-agnostic-v4"


def aggregate_indicators(
    students,
    group_columns,
    official_rate_column=None,
):
    """Calcula a taxa ponderada e indicadores para uma granularidade geográfica."""
    aggregations = [
        F.count("*").alias("total_alunos_avaliados"),
        F.sum("peso_aluno").alias("soma_peso_amostral"),
        F.sum(
            F.when(
                F.lower(F.col("alfabetizado").cast("string")).isin("sim", "1", "true"),
                F.col("peso_aluno"),
            ).otherwise(0)
        ).alias("soma_peso_alfabetizados"),
        F.avg("proficiencia").alias("media_proficiencia_simples"),
    ]
    if official_rate_column and official_rate_column in students.columns:
        aggregations.append(
            F.first(
                F.col(official_rate_column),
                ignorenulls=True,
            ).alias("taxa_alfabetizacao_oficial_inep")
        )

    indicators = students.groupBy(*group_columns).agg(*aggregations)
    if "taxa_alfabetizacao_oficial_inep" not in indicators.columns:
        indicators = indicators.withColumn(
            "taxa_alfabetizacao_oficial_inep",
            F.lit(None).cast("double"),
        )

    indicators = indicators.withColumn(
        "taxa_alfabetizacao_recalculada",
        F.when(
            F.col("soma_peso_amostral") > 0,
            F.round(
                F.col("soma_peso_alfabetizados") / F.col("soma_peso_amostral") * 100.0,
                2,
            ),
        ),
    )
    for column in ("id_municipio", "sigla_uf"):
        if column not in indicators.columns:
            indicators = indicators.withColumn(column, F.lit(None).cast("string"))

    return indicators


def aggregate_public_indicators(students, group_columns):
    """Agrega as redes Estadual e Municipal como a rede pública oficial (código '5')."""
    public_students = students.filter(F.col("rede").isin("2", "3")).withColumn(
        "rede", F.lit("5")
    )
    return aggregate_indicators(
        public_students,
        [*group_columns, "rede"],
    )


def _normalize_meta_network(meta_frame, target_network):
    meta_frame = meta_frame.withColumn("rede", F.col("rede").cast("string"))
    if target_network == "3":
        return meta_frame.withColumn(
            "rede",
            F.when(F.col("rede") == "Municipal", F.lit("3")).otherwise(F.col("rede")),
        )
    if target_network == "5":
        return meta_frame.withColumn(
            "rede",
            F.when(
                F.col("rede").isin(
                    "Pública",
                    "Pública (Estadual e Municipal)",
                ),
                F.lit("5"),
            ).otherwise(F.col("rede")),
        )
    return meta_frame


def _prepare_meta_join(indicators, df_metas, target_network, geographic_key):
    required_keys = {"ano", "rede"}
    if not required_keys.issubset(indicators.columns) or not required_keys.issubset(
        df_metas.columns
    ):
        raise ValueError("Indicadores e metas devem conter as colunas 'ano' e 'rede'.")

    df_filtered = indicators.filter(F.col("rede").cast("string") == target_network)
    if "_source" in df_filtered.columns:
        df_filtered = df_filtered.drop("_source")
    meta_frame = _normalize_meta_network(df_metas, target_network)
    df_filtered = df_filtered.withColumn("ano", F.col("ano").cast("int")).withColumn(
        "rede", F.col("rede").cast("string")
    )
    meta_frame = meta_frame.withColumn("ano", F.col("ano").cast("int"))

    join_keys = ["ano", "rede"]
    if geographic_key:
        if (
            geographic_key not in df_filtered.columns
            or geographic_key not in meta_frame.columns
        ):
            raise ValueError(
                f"A chave geográfica '{geographic_key}' deve existir nos "
                "indicadores e na tabela de metas."
            )
        df_filtered = df_filtered.withColumn(
            geographic_key, F.col(geographic_key).cast("string")
        )
        meta_frame = meta_frame.withColumn(
            geographic_key, F.col(geographic_key).cast("string")
        )
        join_keys.append(geographic_key)
    elif any(key in meta_frame.columns for key in ("id_municipio", "sigla_uf")):
        raise ValueError(
            "A tabela de metas possui chave geográfica, mas a comparação "
            "não especificou o nível."
        )

    return df_filtered, meta_frame, join_keys


def _validate_unique_meta_keys(meta_frame, join_keys):
    duplicate_keys = (
        meta_frame.groupBy(*join_keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicate_keys:
        raise ValueError(
            "A tabela Silver de metas contém mais de uma linha por chave: "
            + ", ".join(join_keys)
        )


def compare_to_official_target(indicators, target_network, df_metas, geographic_key):
    """
    Compara o desempenho com a meta pactuada do mesmo ano, rede e geografia.

    A tabela de metas deve conter as colunas anuais e as chaves do nível
    geográfico. Ausência de meta resulta em meta nula, nunca em fallback.
    """
    if df_metas is None:
        raise ValueError("A tabela Silver de metas é obrigatória para a comparação.")

    target_network = str(target_network)
    df_filtered, meta_frame, join_keys = _prepare_meta_join(
        indicators, df_metas, target_network, geographic_key
    )

    annual_meta_columns = sorted(
        column
        for column in meta_frame.columns
        if column.startswith("meta_alfabetizacao_")
        and column.rsplit("_", 1)[-1].isdigit()
    )
    if not annual_meta_columns:
        raise ValueError(
            "A tabela Silver de metas não contém colunas anuais "
            "'meta_alfabetizacao_YYYY'."
        )

    meta_columns = list(dict.fromkeys([*join_keys, *annual_meta_columns]))
    meta_frame = meta_frame.select(*meta_columns)
    _validate_unique_meta_keys(meta_frame, join_keys)

    joined = df_filtered.join(meta_frame, on=join_keys, how="left")
    target_expression = F.lit(None).cast("double")
    for column in annual_meta_columns:
        year = int(column.rsplit("_", 1)[-1])
        target_expression = F.when(
            F.col("ano") == year,
            F.col(column).cast("double"),
        ).otherwise(target_expression)

    joined = joined.withColumn("meta_ano_vigente", target_expression)
    if "meta_alfabetizacao_2030" in joined.columns:
        joined = joined.withColumn(
            "meta_pactuada_2030",
            F.col("meta_alfabetizacao_2030").cast("double"),
        )
    else:
        joined = joined.withColumn("meta_pactuada_2030", F.lit(None).cast("double"))

    return (
        joined.withColumn(
            "gap_para_meta",
            F.when(
                F.col("taxa_alfabetizacao_recalculada").isNotNull()
                & F.col("meta_ano_vigente").isNotNull(),
                F.round(
                    F.col("taxa_alfabetizacao_recalculada") - F.col("meta_ano_vigente"),
                    2,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "status_meta",
            F.when(
                F.col("taxa_alfabetizacao_recalculada").isNull(),
                F.lit("Sem Resultado Calculado"),
            )
            .when(
                F.col("meta_ano_vigente").isNull(),
                F.lit("Sem Meta Cadastrada"),
            )
            .when(
                F.col("taxa_alfabetizacao_recalculada") >= F.col("meta_ano_vigente"),
                F.lit("Atingiu a Meta"),
            )
            .otherwise(F.lit("Não Atingiu a Meta")),
        )
        .withColumn("_created_gold_at", F.current_timestamp())
    )


def should_skip_gold_processing(
    silver_status,
    gold_outputs_exist,
    previous_transform_version,
):
    """Só reutiliza Gold quando a versão da transformação também é atual."""
    return (
        silver_status == "SKIPPED (Already Up-to-Date)"
        and gold_outputs_exist
        and previous_transform_version == GOLD_TRANSFORM_VERSION
    )


def build_feature_store(meta_dataset):
    """Publica dados Gold sem as colunas de resultado da comparação."""
    valid_cols = [c for c in FEATURE_COLUMNS if c in meta_dataset.columns]
    return meta_dataset.select(*[F.col(column) for column in valid_cols])
