"""Reusable Spark transformations for Gold-level student indicators."""

from pyspark.sql import functions as F

FEATURE_COLUMNS = [
    "id_municipio",
    "sigla_uf",
    "ano",
    "rede",
    "serie",
    "_source",
    "total_alunos_avaliados",
    "soma_peso_amostral",
    "media_proficiencia_simples",
    "taxa_alfabetizacao_recalculada",
    "meta_ano_vigente",
    "meta_pactuada_2030",
    "gap_para_meta",
    "status_meta",
    "_created_gold_at",
]

GOLD_TRANSFORM_VERSION = "2026-11-dynamic-target-3state-v2"


def aggregate_indicators(
    students,
    group_columns,
    official_rate_column=None,
):
    """Calcula a taxa ponderada e indicadores para uma granularidade geográfica."""
    # Garante a inclusão de '_source' no agrupamento se a coluna existir no DataFrame
    actual_group_cols = list(group_columns)
    if "_source" in students.columns and "_source" not in actual_group_cols:
        actual_group_cols.append("_source")

    aggregations = [
        F.count("*").alias("total_alunos_avaliados"),
        F.sum("peso_aluno").alias("soma_peso_amostral"),
        F.sum(
            F.when(
                F.col("alfabetizado").isin("Sim", "1", 1),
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

    indicators = students.groupBy(*actual_group_cols).agg(*aggregations)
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

    if "_source" not in indicators.columns:
        indicators = indicators.withColumn("_source", F.lit("basedosdados_bigquery"))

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


def compare_to_official_target(indicators, target_network, df_metas=None):
    """
    Compara o desempenho recalculado contra a meta oficial do respectivo nível e ano.
    Se df_metas for fornecido, realiza o JOIN e calcula a meta vigente do ano (meta_alfabetizacao_YYYY).
    Caso contrário, utiliza fallback para a meta final de 2030 (80.0%).
    """
    df_filtered = indicators.filter(F.col("rede") == target_network)

    if df_metas is not None:
        # Prepara chaves de join relacional entre indicadores e tabela de metas
        join_keys = ["ano", "rede"]
        if "id_municipio" in df_filtered.columns and "id_municipio" in df_metas.columns:
            join_keys.append("id_municipio")
        elif "sigla_uf" in df_filtered.columns and "sigla_uf" in df_metas.columns:
            join_keys.append("sigla_uf")

        # Se ambas as tabelas possuírem _source, inclui no join
        if "_source" in df_filtered.columns and "_source" in df_metas.columns:
            join_keys.append("_source")

        # Seleciona apenas colunas relevantes da tabela de metas para evitar colisões
        meta_cols_to_select = list(set(join_keys + [
            c for c in df_metas.columns if c.startswith("meta_alfabetizacao_") or c == "taxa_alfabetizacao"
        ]))
        df_metas_sub = df_metas.select(*meta_cols_to_select)

        joined = df_filtered.join(df_metas_sub, on=join_keys, how="left")

        # Determina a meta dinâmica do ano
        target_col_expr = (
            F.when(F.col("ano") == 2024, F.coalesce(F.col("meta_alfabetizacao_2024"), F.lit(67.0)))
            .when(F.col("ano") == 2025, F.coalesce(F.col("meta_alfabetizacao_2025"), F.lit(69.5)))
            .when(F.col("ano") == 2026, F.coalesce(F.col("meta_alfabetizacao_2026"), F.lit(71.8)))
            .when(F.col("ano") == 2027, F.coalesce(F.col("meta_alfabetizacao_2027"), F.lit(74.0)))
            .when(F.col("ano") == 2028, F.coalesce(F.col("meta_alfabetizacao_2028"), F.lit(76.1)))
            .when(F.col("ano") == 2029, F.coalesce(F.col("meta_alfabetizacao_2029"), F.lit(78.1)))
            .when(F.col("ano") >= 2030, F.coalesce(F.col("meta_alfabetizacao_2030"), F.lit(80.0)))
            .otherwise(F.coalesce(F.col("meta_alfabetizacao_2024"), F.col("taxa_alfabetizacao"), F.lit(80.0)))
        )

        joined = joined.withColumn("meta_ano_vigente", target_col_expr)
        joined = joined.withColumn(
            "meta_pactuada_2030",
            F.coalesce(F.col("meta_alfabetizacao_2030"), F.lit(80.0))
        )
    else:
        # Fallback sem a tabela Silver de metas
        joined = df_filtered.withColumn("meta_ano_vigente", F.lit(80.0))
        joined = joined.withColumn("meta_pactuada_2030", F.lit(80.0))

    # Cálculo de Gap e Status de Meta em 3 Estados
    return (
        joined
        .withColumn(
            "gap_para_meta",
            F.when(
                F.col("taxa_alfabetizacao_recalculada").isNotNull() & F.col("meta_ano_vigente").isNotNull(),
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
    """Seleciona as características e o rótulo-alvo para um nível geográfico."""
    valid_cols = [c for c in FEATURE_COLUMNS if c in meta_dataset.columns]
    feature_columns = [
        F.col(column).alias("rotulo_alvo") if column == "status_meta" else F.col(column)
        for column in valid_cols
    ]
    return meta_dataset.select(*feature_columns)
