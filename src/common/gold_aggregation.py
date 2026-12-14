"""Reusable Spark transformations for Gold-level student indicators."""

from pyspark.sql import functions as F

FEATURE_COLUMNS = [
    "ano",
    "id_aluno",
    "id_municipio",
    "id_escola",
    "rede",
    "serie",
    "caderno",
    "presenca",
    "preenchimento_caderno",
    "proficiencia",
    "peso_aluno",
    "taxa_alfabetizacao_municipio",
    "media_portugues_municipio",
    "taxa_alfabetizacao_uf",
    "media_portugues_uf",
    "alfabetizado",
]

GOLD_TRANSFORM_VERSION = "2026-12-gold-desempenho-alunos-features-v9"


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
        F.sum(
            F.when(
                F.lower(F.col("alfabetizado").cast("string")).isin("sim", "1", "true"),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("total_alunos_alfabetizados"),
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


def attach_official_municipal_rates(students, municipality_dimension):
    """Adds published municipality rates from the Silver dimension for validation."""
    join_keys = ["id_municipio", "ano", "rede", "serie"]
    required_student_columns = set(join_keys)
    required_dimension_columns = {
        *join_keys,
        "taxa_alfabetizacao_municipio",
    }

    missing_student_columns = required_student_columns - set(students.columns)
    missing_dimension_columns = required_dimension_columns - set(
        municipality_dimension.columns
    )
    if missing_student_columns or missing_dimension_columns:
        raise ValueError(
            "Colunas ausentes para associar taxas municipais oficiais: "
            f"alunos={sorted(missing_student_columns)}, "
            f"dimensão={sorted(missing_dimension_columns)}."
        )
    if "taxa_alfabetizacao_municipio" in students.columns:
        raise ValueError(
            "Os alunos já contêm 'taxa_alfabetizacao_municipio'; "
            "a taxa oficial deve vir somente da dimensão Silver."
        )

    normalized_students = (
        students.withColumn("id_municipio", F.col("id_municipio").cast("string"))
        .withColumn("ano", F.col("ano").cast("int"))
        .withColumn("rede", F.col("rede").cast("string"))
        .withColumn("serie", F.col("serie").cast("int"))
    )
    official_rates = municipality_dimension.select(
        F.col("id_municipio").cast("string").alias("id_municipio"),
        F.col("ano").cast("int").alias("ano"),
        F.col("rede").cast("string").alias("rede"),
        F.col("serie").cast("int").alias("serie"),
        F.col("taxa_alfabetizacao_municipio")
        .cast("double")
        .alias("taxa_alfabetizacao_municipio"),
    )
    duplicate_key = (
        official_rates.groupBy(*join_keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .first()
    )
    if duplicate_key:
        raise ValueError(
            "A dimensão municipal possui mais de uma taxa oficial para a chave "
            f"{join_keys}: {duplicate_key.asDict()}."
        )

    return normalized_students.join(official_rates, on=join_keys, how="left")


def attach_official_uf_rates(students, uf_dimension):
    """Adds published UF rates from the Silver UF dimension."""
    join_keys = ["sigla_uf", "ano", "rede_descricao", "serie"]
    required_student_columns = set(join_keys)
    required_dimension_columns = {
        *join_keys,
        "taxa_alfabetizacao_uf",
    }

    missing_student_columns = required_student_columns - set(students.columns)
    missing_dimension_columns = required_dimension_columns - set(uf_dimension.columns)
    if missing_student_columns or missing_dimension_columns:
        raise ValueError(
            "Colunas ausentes para associar taxas estaduais oficiais: "
            f"alunos={sorted(missing_student_columns)}, "
            f"dimensão={sorted(missing_dimension_columns)}."
        )
    if "taxa_alfabetizacao_uf" in students.columns:
        raise ValueError(
            "Os alunos já contêm 'taxa_alfabetizacao_uf'; "
            "a taxa oficial deve vir somente da dimensão Silver."
        )

    normalized_students = (
        students.withColumn("sigla_uf", F.col("sigla_uf").cast("string"))
        .withColumn("ano", F.col("ano").cast("int"))
        .withColumn("rede_descricao", F.col("rede_descricao").cast("string"))
        .withColumn("serie", F.col("serie").cast("int"))
    )
    official_rates = uf_dimension.select(
        F.col("sigla_uf").cast("string").alias("sigla_uf"),
        F.col("ano").cast("int").alias("ano"),
        F.col("rede_descricao").cast("string").alias("rede_descricao"),
        F.col("serie").cast("int").alias("serie"),
        F.col("taxa_alfabetizacao_uf")
        .cast("double")
        .alias("taxa_alfabetizacao_uf"),
    )
    duplicate_key = (
        official_rates.groupBy(*join_keys)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .first()
    )
    if duplicate_key:
        raise ValueError(
            "A dimensão de UF possui mais de uma taxa oficial para a chave "
            f"{join_keys}: {duplicate_key.asDict()}."
        )

    return normalized_students.join(official_rates, on=join_keys, how="left")


def aggregate_public_indicators(students, group_columns, uf_dimension=None):
    """Agrega as redes Estadual e Municipal como a rede pública oficial (código '5')."""
    public_students = students.filter(F.col("rede").isin("2", "3")).withColumn(
        "rede", F.lit("5")
    )
    if "rede_descricao" in public_students.columns:
        public_students = public_students.withColumn(
            "rede_descricao", F.lit("Pública")
        )
    official_rate_column = None
    if uf_dimension is not None and "sigla_uf" in group_columns:
        public_students = attach_official_uf_rates(public_students, uf_dimension)
        official_rate_column = "taxa_alfabetizacao_uf"
    return aggregate_indicators(
        public_students,
        [*group_columns, "rede"],
        official_rate_column=official_rate_column,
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


def _target_status_expression(rate_column, target_column):
    return (
        F.when(
            F.col(rate_column).isNull(),
            F.lit("Sem Resultado Calculado"),
        )
        .when(
            F.col(target_column).isNull(),
            F.lit("Sem Meta Cadastrada"),
        )
        .when(
            F.col(rate_column) >= F.col(target_column),
            F.lit("Atingiu a Meta"),
        )
        .otherwise(F.lit("Não Atingiu a Meta"))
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
            _target_status_expression(
                "taxa_alfabetizacao_recalculada",
                "meta_ano_vigente",
            ),
        )
        .withColumn("_created_gold_at", F.current_timestamp())
    )


def attach_meta_indicators(indicators, target_comparison, join_keys):
    """Adds targets and target statuses to indicator rows for any geographic level."""
    required_comparison_columns = {
        *join_keys,
        "taxa_alfabetizacao_recalculada",
        "meta_ano_vigente",
        "meta_pactuada_2030",
        "gap_para_meta",
    }
    required_indicator_columns = {
        *join_keys,
        "taxa_alfabetizacao_recalculada",
        "total_alunos_alfabetizados",
    }

    missing_indicator_columns = required_indicator_columns - set(indicators.columns)
    missing_comparison_columns = required_comparison_columns - set(
        target_comparison.columns
    )
    if missing_indicator_columns or missing_comparison_columns:
        raise ValueError(
            "Colunas ausentes para adicionar metas aos indicadores: "
            f"indicadores={sorted(missing_indicator_columns)}, "
            f"comparação={sorted(missing_comparison_columns)}."
        )

    output_columns = {
        "meta_alfabetizacao_ano",
        "meta_alfabetizacao_2030",
        "gap_meta_ano_pp",
        "status_meta_ano",
        "gap_meta_2030_pp",
        "status_meta_2030",
    }
    overlapping_columns = output_columns & set(indicators.columns)
    if overlapping_columns:
        raise ValueError(
            "Os indicadores já contêm colunas reservadas às metas: "
            f"{sorted(overlapping_columns)}."
        )

    comparison = target_comparison.withColumn(
        "gap_meta_2030_pp",
        F.when(
            F.col("taxa_alfabetizacao_recalculada").isNotNull()
            & F.col("meta_pactuada_2030").isNotNull(),
            F.round(
                F.col("taxa_alfabetizacao_recalculada") - F.col("meta_pactuada_2030"),
                2,
            ),
        ).otherwise(F.lit(None).cast("double")),
    )
    targets = comparison.select(
        *join_keys,
        F.col("meta_ano_vigente").alias("meta_alfabetizacao_ano"),
        F.col("meta_pactuada_2030").alias("meta_alfabetizacao_2030"),
        F.col("gap_para_meta").alias("gap_meta_ano_pp"),
        "gap_meta_2030_pp",
    )

    enriched = indicators.join(targets, on=join_keys, how="left")
    return enriched.withColumn(
        "status_meta_ano",
        _target_status_expression(
            "taxa_alfabetizacao_recalculada",
            "meta_alfabetizacao_ano",
        ),
    ).withColumn(
        "status_meta_2030",
        _target_status_expression(
            "taxa_alfabetizacao_recalculada",
            "meta_alfabetizacao_2030",
        ),
    )


def attach_municipal_meta_indicators(indicators, municipal_comparison):
    """Adds municipal targets and target statuses to all municipal indicator rows."""
    return attach_meta_indicators(
        indicators,
        municipal_comparison,
        ["id_municipio", "sigla_uf", "ano", "rede", "serie"],
    )


def build_alunos_features(students, municipality_dimension, uf_dimension):
    """Constrói a tabela gold_alunos_features enriquecida com indicadores municipais e estaduais."""
    mun_features = municipality_dimension.select(
        F.col("id_municipio").cast("string").alias("id_municipio"),
        F.col("ano").cast("int").alias("ano"),
        F.col("rede").cast("string").alias("rede"),
        F.col("serie").cast("int").alias("serie"),
        F.col("taxa_alfabetizacao_municipio")
        .cast("double")
        .alias("taxa_alfabetizacao_municipio"),
        F.col("media_portugues_municipio")
        .cast("double")
        .alias("media_portugues_municipio"),
    ).dropDuplicates(["id_municipio", "ano", "rede", "serie"])

    uf_features = uf_dimension.select(
        F.col("sigla_uf").cast("string").alias("sigla_uf"),
        F.col("ano").cast("int").alias("ano"),
        F.col("rede_descricao").cast("string").alias("rede_descricao"),
        F.col("serie").cast("int").alias("serie"),
        F.col("taxa_alfabetizacao_uf").cast("double").alias("taxa_alfabetizacao_uf"),
        F.col("media_portugues_uf").cast("double").alias("media_portugues_uf"),
    ).dropDuplicates(["sigla_uf", "ano", "rede_descricao", "serie"])

    normalized_students = (
        students.withColumn("id_municipio", F.col("id_municipio").cast("string"))
        .withColumn("sigla_uf", F.col("sigla_uf").cast("string"))
        .withColumn("ano", F.col("ano").cast("int"))
        .withColumn("rede", F.col("rede").cast("string"))
        .withColumn("rede_descricao", F.col("rede_descricao").cast("string"))
        .withColumn("serie", F.col("serie").cast("int"))
    )

    enriched = normalized_students.join(
        mun_features,
        on=["id_municipio", "ano", "rede", "serie"],
        how="left",
    ).join(
        uf_features,
        on=["sigla_uf", "ano", "rede_descricao", "serie"],
        how="left",
    )

    valid_cols = [c for c in FEATURE_COLUMNS if c in enriched.columns]
    return enriched.select(*[F.col(column) for column in valid_cols])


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
