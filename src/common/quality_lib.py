"""
===============================================================================
BIBLIOTECA DE VALIDAÇÃO DE DADOS (src/common/quality_lib.py)
===============================================================================
Funções para verificar junções, valores nulos, duplicidades e divergências.
===============================================================================
"""

import json
from datetime import datetime, timezone
from typing import List, Dict, Optional, Tuple

from botocore.exceptions import ClientError
from pyspark.sql import DataFrame, Window
import pyspark.sql.functions as F


def quality_check_result(
    rule_id,
    scope,
    status,
    blocking,
    threshold=None,
    observed=None,
    denominator=None,
    source=None,
    detail=None,
):
    """Cria um resultado estruturado e serializável para uma regra de qualidade."""
    if status not in {"PASS", "FAIL", "WARN", "NOT_APPLICABLE"}:
        raise ValueError(f"Status de regra de qualidade inválido: {status!r}.")
    return {
        "rule_id": rule_id,
        "scope": scope,
        "status": status,
        "blocking": bool(blocking),
        "threshold": threshold,
        "observed": observed,
        "denominator": denominator,
        "source": source,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "detail": detail,
    }


def persist_quality_report(s3_client, bucket_name, key, report):
    """Persiste relatório de qualidade; falhas de escrita são explícitas."""
    try:
        s3_client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=json.dumps(report, indent=2, ensure_ascii=False).encode("utf-8"),
            ContentType="application/json",
        )
    except ClientError as error:
        raise RuntimeError(
            f"Não foi possível gravar o relatório de qualidade "
            f"s3://{bucket_name}/{key}."
        ) from error


def check_join_ratio(
    df_left: DataFrame,
    df_joined: DataFrame,
    match_key_col: Optional[str] = None,
    threshold_percent: float = 95.0,
    raise_on_failure: bool = True,
) -> Tuple[float, Dict[str, float]]:
    """Calcula e valida a Taxa de Correspondência (Match Ratio) de JOIN."""
    total_left = df_left.count()
    if total_left == 0:
        print(" [QUALIDADE DE JOIN] Alerta: DataFrame de origem possui 0 registros.")
        return 0.0, {"total_left": 0, "total_matched": 0, "match_ratio": 0.0}

    if match_key_col and match_key_col in df_joined.columns:
        total_matched = df_joined.filter(F.col(match_key_col).isNotNull()).count()
    else:
        total_matched = df_joined.count()

    match_ratio = (total_matched / float(total_left)) * 100.0

    print("=" * 70)
    print(" [VERIFICAÇÃO DA TAXA DE CORRESPONDÊNCIA DO JOIN]")
    print(f"   ├─ Registros na Origem (Fato/Esquerda): {total_left:,}")
    print(f"   ├─ Registros correspondentes         : {total_matched:,}")
    print(f"   ├─ Taxa de Correspondência Medida     : {match_ratio:.2f}%")
    print(f"   └─ Limiar configurado                 : {threshold_percent:.2f}%")
    print("=" * 70)

    metrics = {
        "total_left": total_left,
        "total_matched": total_matched,
        "match_ratio": round(match_ratio, 2),
        "threshold_percent": threshold_percent,
    }

    if match_ratio < threshold_percent:
        msg = (
            f"Taxa de correspondência do JOIN ({match_ratio:.2f}%) "
            f"abaixo do limiar definido ({threshold_percent:.2f}%)."
        )
        print(msg)
        if raise_on_failure:
            raise ValueError(msg)
    else:
        print(
            f"Taxa de correspondência do JOIN: {match_ratio:.2f}% "
            f"(limiar: {threshold_percent:.2f}%)."
        )

    return match_ratio, metrics


def check_null_threshold(
    df: DataFrame,
    columns: List[str],
    max_null_percent: float = 5.0,
    raise_on_failure: bool = True,
) -> Dict[str, float]:
    """Valida se o percentual de NULOs está dentro do limite tolerado."""
    total_rows = df.count()
    null_metrics = {}
    if total_rows == 0:
        return null_metrics

    print(" [QUALIDADE - NULOS EM COLUNAS CHAVE]")
    failed_cols = []

    for col in columns:
        if col not in df.columns:
            continue
        null_count = df.filter(F.col(col).isNull()).count()
        null_percent = (null_count / float(total_rows)) * 100.0
        null_metrics[col] = round(null_percent, 2)

        status = " OK" if null_percent <= max_null_percent else " EXCEDIDO"
        print(
            f"   ├─ Coluna '{col}': {null_percent:.2f}% nulos ({null_count:,} linhas) -> {status}"
        )

        if null_percent > max_null_percent:
            failed_cols.append((col, null_percent))

    if failed_cols and raise_on_failure:
        failed_details = [
            f"{column} ({null_percent:.2f}%)" for column, null_percent in failed_cols
        ]
        msg = (
            "FALHA BLOQUEANTE: Colunas acima do limite de valores nulos "
            f"({max_null_percent:.2f}%): {failed_details}."
        )
        raise ValueError(msg)

    return null_metrics


def check_uniqueness(
    df: DataFrame, key_columns: List[str], raise_on_failure: bool = True
) -> Tuple[int, float]:
    """Verifica a unicidade das chaves do dataset."""
    total_rows = df.count()
    if total_rows == 0:
        return 0, 0.0

    distinct_keys = df.select(key_columns).distinct().count()
    duplicate_rows = total_rows - distinct_keys
    duplicate_percent = (duplicate_rows / float(total_rows)) * 100.0

    print(" [QUALIDADE - UNICIDADE DE REGISTROS]")
    print(f"   ├─ Total de Linhas: {total_rows:,} | Chaves Únicas: {distinct_keys:,}")
    print(f"   └─ Linhas Duplicadas: {duplicate_rows:,} ({duplicate_percent:.2f}%)")

    if duplicate_rows > 0 and raise_on_failure:
        msg = f"Encontradas {duplicate_rows:,} linhas duplicadas nas chaves: {key_columns}."
        raise ValueError(msg)

    return duplicate_rows, round(duplicate_percent, 2)


def deduplicate_by_window(
    df: DataFrame,
    key_columns: List[str],
    order_by_cols: Optional[List[str]] = None,
    ascending: bool = False,
) -> DataFrame:
    """
    Deduplica um DataFrame com base em chave primária composta utilizando Window Function (row_number).
    Garante escolha determinística por prioridade (ex: recência de ingestão, notas não-nulas).
    """
    window_spec = Window.partitionBy(key_columns)

    if order_by_cols:
        order_exprs = []
        for c in order_by_cols:
            if c in df.columns:
                col_expr = (
                    F.col(c).asc_nulls_last()
                    if ascending
                    else F.col(c).desc_nulls_last()
                )
                order_exprs.append(col_expr)
        if order_exprs:
            window_spec = window_spec.orderBy(*order_exprs)

    df_dedup = (
        df.withColumn("_row_num", F.row_number().over(window_spec))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )

    return df_dedup


def standardize_dictionary_fields(
    dataframe, dictionary, source_table, columns, input_aliases=None
):
    """Padroniza campos codificados e acrescenta seus valores nominais do dicionário."""
    _validate_dictionary_schema(dictionary)
    missing_flags = []

    for index, column in enumerate(columns):
        _validate_dictionary_target(dataframe, source_table, column)
        mappings = _build_dictionary_mappings(dictionary, source_table, column)
        aliases = _build_dictionary_aliases(
            mappings, source_table, column, input_aliases or {}
        )
        dataframe, missing_flag = _join_dictionary_mapping(
            dataframe, aliases, column, index
        )
        missing_flags.append(missing_flag)

    return _validate_dictionary_matches(dataframe, source_table, columns, missing_flags)


def _validate_dictionary_schema(dictionary):
    """Verifica a estrutura mínima exigida da tabela de dicionário."""
    required = {"id_tabela", "nome_coluna", "chave", "valor"}
    missing = required - set(dictionary.columns)
    if missing:
        raise ValueError(
            "A tabela dicionário não contém as colunas obrigatórias: "
            f"{sorted(missing)}."
        )


def _validate_dictionary_target(dataframe, source_table, column):
    """Valida a coluna codificada e o nome reservado para sua descrição."""
    if column not in dataframe.columns:
        raise ValueError(
            f"A coluna codificada '{column}' não existe na tabela '{source_table}'."
        )
    value_column = f"{column}_descricao"
    if value_column in dataframe.columns:
        raise ValueError(f"A coluna de valor nominal '{value_column}' já existe.")


def _build_dictionary_mappings(dictionary, source_table, column):
    """Seleciona e valida as relações chave/valor de uma coluna do dicionário."""
    mappings = (
        dictionary.filter(
            (F.col("id_tabela") == F.lit(source_table))
            & (F.col("nome_coluna") == F.lit(column))
        )
        .select(
            F.trim(F.col("chave").cast("string")).alias("_dictionary_key"),
            F.trim(F.col("valor").cast("string")).alias("_dictionary_value"),
        )
        .filter(
            F.col("_dictionary_key").isNotNull()
            & F.col("_dictionary_value").isNotNull()
        )
        .dropDuplicates()
    )
    if not mappings.limit(1).count():
        raise ValueError(
            f"O dicionário não contém valores para '{source_table}.{column}'."
        )

    conflicting_key = (
        mappings.groupBy("_dictionary_key")
        .agg(F.countDistinct("_dictionary_value").alias("_value_count"))
        .filter(F.col("_value_count") > 1)
        .limit(1)
        .first()
    )
    if conflicting_key:
        raise ValueError(
            f"O dicionário contém valores nominais conflitantes para "
            f"'{source_table}.{column}' e chave "
            f"'{conflicting_key['_dictionary_key']}'."
        )
    return mappings


def _build_dictionary_aliases(mappings, source_table, column, input_aliases):
    """Cria lookups por chave, descrição e aliases adicionais autorizados."""
    aliases = (
        mappings.select(
            F.col("_dictionary_key").alias("_lookup"),
            F.col("_dictionary_key").alias("_key"),
            F.col("_dictionary_value").alias("_value"),
        )
        .unionByName(
            mappings.select(
                F.col("_dictionary_value").alias("_lookup"),
                F.col("_dictionary_key").alias("_key"),
                F.col("_dictionary_value").alias("_value"),
            )
        )
        .dropDuplicates()
    )
    for alias, canonical_key in input_aliases.items():
        alias_mapping = _build_single_dictionary_alias(
            mappings, alias, canonical_key, source_table, column
        )
        aliases = aliases.unionByName(alias_mapping)

    conflicting_alias = (
        aliases.groupBy("_lookup")
        .agg(F.countDistinct("_key").alias("_key_count"))
        .filter(F.col("_key_count") > 1)
        .limit(1)
        .first()
    )
    if conflicting_alias:
        raise ValueError(
            f"O dicionário contém uma chave/descrição ambígua para "
            f"'{source_table}.{column}': '{conflicting_alias['_lookup']}'."
        )
    return aliases


def _build_single_dictionary_alias(
    mappings, alias, canonical_key, source_table, column
):
    """Resolve um alias para uma chave canônica existente."""
    alias_mapping = (
        mappings.filter(F.col("_dictionary_key") == F.lit(str(canonical_key)))
        .select(
            F.lit(alias).alias("_lookup"),
            F.col("_dictionary_key").alias("_key"),
            F.col("_dictionary_value").alias("_value"),
        )
        .limit(1)
    )
    if not alias_mapping.count():
        raise ValueError(
            f"O alias '{alias}' aponta para a chave inexistente "
            f"'{canonical_key}' em '{source_table}.{column}'."
        )
    return alias_mapping


def _join_dictionary_mapping(dataframe, aliases, column, index):
    """Aplica o lookup ao DataFrame e retorna a flag de não correspondência."""
    value_column = f"{column}_descricao"
    lookup_column = f"_silver_dictionary_lookup_{index}"
    key_column = f"_silver_dictionary_key_{index}"
    nominal_column = f"_silver_dictionary_value_{index}"
    missing_column = f"_silver_dictionary_missing_{index}"
    input_column = f"_silver_dictionary_input_{index}"
    original_type = dataframe.schema[column].dataType

    aliases = aliases.select(
        F.col("_lookup").alias(lookup_column),
        F.col("_key").alias(key_column),
        F.col("_value").alias(nominal_column),
    )
    dataframe = (
        dataframe.withColumn(input_column, F.trim(F.col(column).cast("string")))
        .join(aliases, F.col(input_column) == F.col(lookup_column), "left")
        .withColumn(
            missing_column,
            F.col(input_column).isNotNull() & F.col(nominal_column).isNull(),
        )
        .withColumn(
            column,
            F.coalesce(F.col(key_column), F.col(input_column)).cast(original_type),
        )
        .withColumn(value_column, F.col(nominal_column))
        .drop(input_column, lookup_column, key_column, nominal_column)
    )
    return dataframe, missing_column


def _validate_dictionary_matches(dataframe, source_table, columns, missing_flags):
    """Falha se algum valor informado não possuir correspondência no dicionário."""
    if not missing_flags:
        return dataframe
    missing_counts = dataframe.agg(
        *[
            F.sum(F.when(F.col(flag), F.lit(1)).otherwise(F.lit(0))).alias(flag)
            for flag in missing_flags
        ]
    ).first()
    unresolved = [
        f"{columns[index]} ({missing_counts[flag]:,} linhas)"
        for index, flag in enumerate(missing_flags)
        if missing_counts[flag]
    ]
    if unresolved:
        raise ValueError(
            f"Há valores sem correspondência no dicionário para "
            f"'{source_table}': {', '.join(unresolved)}."
        )
    return dataframe.drop(*missing_flags)


def enrich_municipality_dimension(municipality, directory, attribute_columns):
    """Enriquece municípios por código, sem permitir expansão por chaves duplicadas."""
    key_column = "id_municipio"
    missing_municipality_columns = {key_column} - set(municipality.columns)
    missing_directory_columns = {key_column, *attribute_columns.keys()} - set(
        directory.columns
    )
    if missing_municipality_columns or missing_directory_columns:
        raise ValueError(
            "Colunas ausentes para enriquecer a dimensão municipal: "
            f"municipio={sorted(missing_municipality_columns)}, "
            f"diretorios={sorted(missing_directory_columns)}."
        )

    if (
        municipality.schema[key_column].dataType
        != directory.schema[key_column].dataType
    ):
        raise ValueError(
            "A coluna 'id_municipio' deve ter o mesmo tipo nas tabelas "
            "'municipio' e 'diretorios_brasil_municipio'."
        )

    output_columns = list(attribute_columns.values())
    if len(set(output_columns)) != len(output_columns):
        raise ValueError("Os nomes de saída dos atributos municipais devem ser únicos.")

    overlapping_columns = set(output_columns) & set(municipality.columns)
    if overlapping_columns:
        raise ValueError(
            "A tabela 'municipio' já contém colunas reservadas ao "
            f"enriquecimento: {sorted(overlapping_columns)}."
        )

    duplicate_key = (
        directory.groupBy(key_column)
        .agg(F.count(F.lit(1)).alias("_row_count"))
        .filter(F.col(key_column).isNotNull() & (F.col("_row_count") > 1))
        .limit(1)
        .first()
    )
    if duplicate_key:
        raise ValueError(
            "A tabela 'diretorios_brasil_municipio' possui mais de uma linha "
            f"para id_municipio='{duplicate_key[key_column]}'."
        )

    return municipality.join(
        directory.select(
            key_column,
            *[
                F.col(source_column).alias(output_column)
                for source_column, output_column in attribute_columns.items()
            ],
        ),
        on=key_column,
        how="left",
    )


def add_source_update_date(dataframe):
    """Adds the source update date (_source_date_ref) derived from Bronze partition columns."""
    required_columns = {"ref_ano", "ref_mes", "ref_dia"}
    missing_columns = required_columns - set(dataframe.columns)
    if missing_columns:
        raise ValueError(
            "Colunas ausentes para derivar '_source_date_ref': "
            f"{sorted(missing_columns)}."
        )
    if "_source_date_ref" in dataframe.columns:
        raise ValueError("A coluna '_source_date_ref' já existe.")

    return dataframe.withColumn(
        "_source_date_ref",
        F.expr(
            "try_cast(concat("
            "lpad(cast(ref_ano as string), 4, '0'), '-', "
            "lpad(cast(ref_mes as string), 2, '0'), '-', "
            "lpad(cast(ref_dia as string), 2, '0')"
            ") as date)"
        ),
    )


def build_municipality_geography_lookup(municipality):
    """Returns one stable UF/name mapping per municipality code."""
    required_columns = {"id_municipio", "sigla_uf", "nome_municipio"}
    missing_columns = required_columns - set(municipality.columns)
    if missing_columns:
        raise ValueError(
            "Colunas ausentes na dimensão municipal para o lookup geográfico: "
            f"{sorted(missing_columns)}."
        )

    lookup = municipality.select(
        "id_municipio", "sigla_uf", "nome_municipio"
    ).dropDuplicates()
    conflicting_key = (
        lookup.groupBy("id_municipio")
        .agg(F.count(F.lit(1)).alias("_geography_count"))
        .filter(F.col("id_municipio").isNotNull() & (F.col("_geography_count") > 1))
        .limit(1)
        .first()
    )
    if conflicting_key:
        raise ValueError(
            "A dimensão municipal possui mais de uma combinação de UF/nome "
            f"para id_municipio='{conflicting_key['id_municipio']}'."
        )
    return lookup


def project_curated_students(dataframe):
    """Projects student rows into the contracted Silver fact schema."""
    required_columns = {
        "ano",
        "id_aluno",
        "id_municipio",
        "id_escola",
        "rede",
        "serie",
        "caderno",
        "presenca",
        "preenchimento_caderno",
        "alfabetizado",
        "proficiencia",
        "peso_aluno",
        "sigla_uf",
        "nome_municipio",
        "rede_descricao",
        "serie_descricao",
        "presenca_descricao",
        "preenchimento_caderno_descricao",
        "alfabetizado_descricao",
        "ref_ano",
        "ref_mes",
        "ref_dia",
        "_source",
        "_ingested_at",
        "_processed_silver_at",
    }
    missing_columns = required_columns - set(dataframe.columns)
    if missing_columns:
        raise ValueError(
            "Colunas ausentes para projetar o contrato de alunos Silver: "
            f"{sorted(missing_columns)}."
        )
    dataframe = add_source_update_date(dataframe)

    cast_types = {
        "ano": "int",
        "rede": "int",
        "serie": "int",
        "caderno": "int",
        "presenca": "int",
        "preenchimento_caderno": "int",
        "alfabetizado": "int",
        "proficiencia": "decimal(10,2)",
        "peso_aluno": "decimal(12,6)",
        "_ingested_at": "timestamp",
        "_processed_silver_at": "timestamp",
    }
    safe_casts = {
        column: F.expr(f"try_cast(`{column}` AS {data_type})")
        for column, data_type in cast_types.items()
    }
    source_date_ref = F.col("_source_date_ref")

    cast_failures = dataframe.agg(
        *[
            F.sum(
                F.when(
                    F.col(column).isNotNull() & safe_casts[column].isNull(),
                    F.lit(1),
                ).otherwise(F.lit(0))
            ).alias(f"_invalid_{column}")
            for column, data_type in cast_types.items()
        ],
        F.sum(
            F.when(
                F.col("ref_ano").isNotNull()
                & F.col("ref_mes").isNotNull()
                & F.col("ref_dia").isNotNull()
                & source_date_ref.isNull(),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("_invalid__source_date_ref"),
    ).first()
    invalid_columns = [
        column for column in cast_types if cast_failures[f"_invalid_{column}"]
    ]
    if cast_failures["_invalid__source_date_ref"]:
        invalid_columns.append("_source_date_ref")

    if invalid_columns:
        raise ValueError(
            "Há valores incompatíveis com os tipos do contrato Silver nas "
            f"colunas: {invalid_columns}."
        )

    return dataframe.select(
        safe_casts["ano"].alias("ano"),
        F.col("id_aluno").cast("string").alias("id_aluno"),
        F.col("id_municipio").cast("string").alias("id_municipio"),
        F.col("id_escola").cast("string").alias("id_escola"),
        safe_casts["rede"].alias("rede"),
        F.col("rede_descricao").cast("string").alias("rede_descricao"),
        safe_casts["serie"].alias("serie"),
        F.col("serie_descricao").cast("string").alias("serie_descricao"),
        safe_casts["caderno"].alias("caderno"),
        safe_casts["presenca"].alias("presenca"),
        F.col("presenca_descricao").cast("string").alias("presenca_descricao"),
        safe_casts["preenchimento_caderno"].alias("preenchimento_caderno"),
        F.col("preenchimento_caderno_descricao")
        .cast("string")
        .alias("preenchimento_caderno_descricao"),
        safe_casts["alfabetizado"].alias("alfabetizado"),
        F.col("alfabetizado_descricao").cast("string").alias("alfabetizado_descricao"),
        safe_casts["proficiencia"].alias("proficiencia"),
        safe_casts["peso_aluno"].alias("peso_aluno"),
        F.col("sigla_uf").cast("string").alias("sigla_uf"),
        F.col("nome_municipio").cast("string").alias("nome_municipio"),
        source_date_ref.alias("_source_date_ref"),
        F.col("_source").cast("string").alias("_source"),
        safe_casts["_ingested_at"].alias("_ingested_at"),
        safe_casts["_processed_silver_at"].alias("_processed_silver_at"),
    )


def check_cross_validation(
    df_recalculated: DataFrame,
    calculated_col: str,
    published_col: str,
    max_divergence_percent: float = 2.0,
    raise_on_failure: bool = False,
) -> Tuple[float, Dict[str, float]]:
    """
    Validação Cruzada: Compara a taxa agregada recalculada via microdados de alunos com peso amostral
    contra a taxa oficial publicada pela dimensão territorial (Inep/Base dos Dados).
    """
    df_valid = df_recalculated.filter(
        F.col(calculated_col).isNotNull() & F.col(published_col).isNotNull()
    )
    total_records = df_valid.count()

    if total_records == 0:
        print(" [VALIDAÇÃO CRUZADA] Sem registros pareados para comparação.")
        if raise_on_failure:
            raise ValueError(
                "Validação cruzada bloqueada: não há registros pareados entre "
                "a taxa recalculada e a taxa publicada."
            )
        return 0.0, {"total_records": 0, "avg_divergence": 0.0}

    # Diferença absoluta entre taxa calculada pelo aluno e taxa publicada pelo município
    df_diff = df_valid.withColumn(
        "_diff_abs", F.abs(F.col(calculated_col) - F.col(published_col))
    )

    rows = df_diff.select(F.avg("_diff_abs")).collect()
    avg_divergence = float(rows[0][0]) if rows and rows[0][0] is not None else 0.0

    print("=" * 70)
    print(" [VALIDAÇÃO CRUZADA - MICRODADOS vs. TAXA PUBLICADA]")
    print(f"   ├─ Registros Comparados           : {total_records:,}")
    print(f"   ├─ Divergência Média Absoluta     : {avg_divergence:.3f}%")
    print(f"   └─ Tolerância Máxima Permitida    : {max_divergence_percent:.2f}%")
    print("=" * 70)

    metrics = {
        "total_records": total_records,
        "avg_divergence": round(avg_divergence, 3),
        "tolerance": max_divergence_percent,
    }

    if avg_divergence > max_divergence_percent:
        msg = f" [ALERTA DE DIVERGÊNCIA] Divergência média ({avg_divergence:.3f}%) excedeu a tolerância ({max_divergence_percent}%)."
        print(msg)
        if raise_on_failure:
            raise ValueError(msg)
    else:
        print(f"Validação cruzada concluída. Divergência média: {avg_divergence:.3f}%.")

    return avg_divergence, metrics
