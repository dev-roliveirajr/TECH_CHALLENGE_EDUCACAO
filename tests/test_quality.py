"""
===============================================================================
SUÍTE DE TESTES AUTOMATIZADOS - QUALIDADE DE DADOS (tests/test_quality.py)
===============================================================================
Descrição: Testes unitários com pytest para validar o comportamento do módulo
quality_lib.py (check_join_ratio, check_null_threshold, check_uniqueness
e deduplicate_by_window).
===============================================================================
"""

import os
import shutil
from pathlib import Path

import pytest
from unittest.mock import MagicMock

# Tentativa de importação de módulos PySpark (com fallback gracioso para mocks)
try:
    from pyspark.sql import SparkSession

    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False


# =============================================================================
# FIXTURE DO SPARK (Execução Local quando PySpark está instalado)
# =============================================================================
@pytest.fixture(scope="module")
def spark_session():
    """Cria uma sessão local leve do Spark para testes unitários em memória."""
    if not PYSPARK_AVAILABLE:
        pytest.skip(
            "PySpark não está instalado no ambiente local. Ignorando testes com Spark local."
        )

    java_home = os.environ.get("JAVA_HOME")
    java_from_home = Path(java_home, "bin", "java") if java_home else None
    if not shutil.which("java") and not (
        java_from_home
        and java_from_home.is_file()
        and os.access(java_from_home, os.X_OK)
    ):
        pytest.skip(
            "Java não está instalado ou configurado. Ignorando testes com Spark local."
        )

    spark = (
        SparkSession.builder.appName("TestesUnitarios-QualityLib")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


# =============================================================================
# 1. TESTES PARA check_join_ratio
# =============================================================================
def test_check_join_ratio_success():
    """Valida se o gate de JOIN aprova quando a taxa de correspondência é 100%."""
    from common.quality_lib import check_join_ratio

    df_left = MagicMock()
    df_joined = MagicMock()
    df_left.count.return_value = 1000
    df_joined.count.return_value = 1000

    ratio, metrics = check_join_ratio(
        df_left=df_left,
        df_joined=df_joined,
        threshold_percent=95.0,
        raise_on_failure=False,
    )

    assert ratio == 100.0
    assert metrics["total_left"] == 1000
    assert metrics["total_matched"] == 1000
    assert metrics["match_ratio"] == 100.0


def test_check_join_ratio_failure_raises_exception():
    """Valida se o gate de JOIN lança exceção ValueError quando fica abaixo do limiar."""
    from common.quality_lib import check_join_ratio

    df_left = MagicMock()
    df_joined = MagicMock()
    df_left.count.return_value = 1000
    df_joined.count.return_value = 800  # 80% (abaixo dos 95% exigidos)

    with pytest.raises(ValueError) as exc_info:
        check_join_ratio(
            df_left=df_left,
            df_joined=df_joined,
            threshold_percent=95.0,
            raise_on_failure=True,
        )

    assert "abaixo do limiar definido" in str(exc_info.value)
    assert "80.00%" in str(exc_info.value)


def test_check_join_ratio_zero_left():
    """Tratamento defensivo quando a tabela de origem está vazia (0 registros)."""
    from common.quality_lib import check_join_ratio

    df_left = MagicMock()
    df_joined = MagicMock()
    df_left.count.return_value = 0

    ratio, metrics = check_join_ratio(
        df_left=df_left,
        df_joined=df_joined,
        threshold_percent=95.0,
        raise_on_failure=False,
    )

    assert ratio == 0.0
    assert metrics["total_left"] == 0


# =============================================================================
# 2. TESTES PARA check_null_threshold
# =============================================================================
def test_check_null_threshold_success(spark_session):
    """Verifica se colunas com nulos dentro do limite tolerado são aprovadas."""
    from common.quality_lib import check_null_threshold

    data = [("1302504", "AM"), ("1302603", "AM"), ("1300631", "AM")]
    df = spark_session.createDataFrame(data, ["id_municipio", "sigla_uf"])

    metrics = check_null_threshold(
        df, columns=["id_municipio", "sigla_uf"], max_null_percent=5.0
    )

    assert metrics["id_municipio"] == 0.0
    assert metrics["sigla_uf"] == 0.0


def test_check_null_threshold_exceeded_raises_exception(spark_session):
    """Verifica se lança exceção quando uma coluna excede o limite tolerado de NULOs."""
    from common.quality_lib import check_null_threshold

    # 2 de 4 registros com NULO em id_municipio (50% nulos > 5% limite)
    data = [(None, "AM"), (None, "AM"), ("1302504", "AM"), ("1302603", "AM")]
    df = spark_session.createDataFrame(data, ["id_municipio", "sigla_uf"])

    with pytest.raises(ValueError) as exc_info:
        check_null_threshold(
            df, columns=["id_municipio"], max_null_percent=5.0, raise_on_failure=True
        )

    assert "FALHA BLOQUEANTE" in str(exc_info.value)
    assert "50.00%" in str(exc_info.value)


# =============================================================================
# 3. TESTES PARA check_uniqueness
# =============================================================================
def test_check_uniqueness_success(spark_session):
    """Valida aprovação quando não há linhas duplicadas nas chaves primárias."""
    from common.quality_lib import check_uniqueness

    data = [(2023, "1302504", "ALUNO_1"), (2023, "1302504", "ALUNO_2")]
    df = spark_session.createDataFrame(data, ["ano", "id_municipio", "id_aluno"])

    dup_count, dup_pct = check_uniqueness(
        df, key_columns=["ano", "id_municipio", "id_aluno"]
    )

    assert dup_count == 0
    assert dup_pct == 0.0


def test_check_uniqueness_failure_raises_exception(spark_session):
    """Valida se lança exceção quando detecta duplicidade de chaves primárias."""
    from common.quality_lib import check_uniqueness

    # Registro duplicado para ALUNO_1
    data = [
        (2023, "1302504", "ALUNO_1"),
        (2023, "1302504", "ALUNO_1"),  # DUPLICADO
        (2023, "1302504", "ALUNO_2"),
    ]
    df = spark_session.createDataFrame(data, ["ano", "id_municipio", "id_aluno"])

    with pytest.raises(ValueError) as exc_info:
        check_uniqueness(
            df, key_columns=["ano", "id_municipio", "id_aluno"], raise_on_failure=True
        )

    assert "Encontradas 1 linhas duplicadas" in str(exc_info.value)


# =============================================================================
# 4. TESTES PARA deduplicate_by_window (DEDUPLICAÇÃO ATIVA)
# =============================================================================
def test_deduplicate_by_window_active_deduplication(spark_session):
    """
    Testa se a deduplicação ativa por Janela (Window Function) escolhe o registro correto:
    - Mesma chave composta: (ano=2023, id_municipio="1302504", id_aluno="13015851", rede="3", serie="2")
    - Registro 1: _ingested_at antigo + proficiência NULL
    - Registro 2: _ingested_at recente + proficiência = 750.5 (DEVE SER MANTIDO)
    """
    from common.quality_lib import deduplicate_by_window

    data = [
        # Aluno 1 (Registro Antigo com NOTA NULL)
        (2023, "1302504", "13015851", "3", "2", None, "2026-10-28T10:00:00"),
        # Aluno 1 (Registro Recente com NOTA Preenchida - ESCOLHIDO)
        (2023, "1302504", "13015851", "3", "2", 750.5, "2026-10-28T12:00:00"),
        # Aluno 2 (Único)
        (2023, "1302603", "13030738", "3", "2", 680.0, "2026-10-28T10:00:00"),
    ]

    schema = [
        "ano",
        "id_municipio",
        "id_aluno",
        "rede",
        "serie",
        "proficiencia",
        "_ingested_at",
    ]
    df_mock = spark_session.createDataFrame(data, schema)

    # Act
    df_dedup = deduplicate_by_window(
        df=df_mock,
        key_columns=["id_aluno", "id_municipio", "ano", "rede", "serie"],
        order_by_cols=["_ingested_at", "proficiencia"],
        ascending=False,
    )

    # Assert
    assert df_dedup.count() == 2  # De 3 linhas originais, sobram 2 únicas

    # Valida se o registro mantido do Aluno 1 possui a nota 750.5 e o timestamp mais recente
    aluno_1_row = df_dedup.filter("id_aluno == '13015851'").collect()[0]
    assert aluno_1_row["proficiencia"] == 750.5
    assert aluno_1_row["_ingested_at"] == "2026-10-28T12:00:00"


def test_standardize_dictionary_fields_keeps_key_and_adds_nominal_value(
    spark_session,
):
    from common.quality_lib import standardize_dictionary_fields

    dictionary_rows = [
        ("alunos", "rede", "3", "Municipal"),
        ("alunos", "serie", "2", "2° ano do Ensino Fundamental"),
        ("alunos", "presenca", "0", "Ausente"),
        ("alunos", "presenca", "1", "Presente"),
    ]
    dictionary = spark_session.createDataFrame(
        dictionary_rows, ["id_tabela", "nome_coluna", "chave", "valor"]
    )
    dataframe = spark_session.createDataFrame(
        [
            ("3", "2", "1"),
            ("Municipal", "2", "0"),
        ],
        ["rede", "serie", "presenca"],
    )

    standardized = standardize_dictionary_fields(
        dataframe,
        dictionary,
        source_table="alunos",
        columns=["rede", "serie", "presenca"],
    )

    rows = standardized.orderBy("presenca").collect()
    assert rows[0]["rede"] == "3"
    assert rows[0]["rede_descricao"] == "Municipal"
    assert rows[0]["serie"] == "2"
    assert rows[0]["serie_descricao"] == "2° ano do Ensino Fundamental"
    assert rows[0]["presenca_descricao"] == "Ausente"
    assert rows[1]["rede"] == "3"
    assert rows[1]["rede_descricao"] == "Municipal"
    assert rows[1]["presenca_descricao"] == "Presente"


def test_standardize_dictionary_fields_rejects_unmapped_non_null_values(
    spark_session,
):
    from common.quality_lib import standardize_dictionary_fields

    dictionary = spark_session.createDataFrame(
        [("alunos", "rede", "3", "Municipal")],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    dataframe = spark_session.createDataFrame([("9",)], ["rede"])

    with pytest.raises(ValueError, match="sem correspondência no dicionário"):
        standardize_dictionary_fields(
            dataframe,
            dictionary,
            source_table="alunos",
            columns=["rede"],
        )


def test_standardize_dictionary_fields_rejects_conflicting_dictionary_values(
    spark_session,
):
    from common.quality_lib import standardize_dictionary_fields

    dictionary = spark_session.createDataFrame(
        [
            ("alunos", "rede", "3", "Municipal"),
            ("alunos", "rede", "3", "Rede Municipal"),
        ],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    dataframe = spark_session.createDataFrame([("3",)], ["rede"])

    with pytest.raises(ValueError, match="valores nominais conflitantes"):
        standardize_dictionary_fields(
            dataframe,
            dictionary,
            source_table="alunos",
            columns=["rede"],
        )


def test_standardize_dictionary_fields_uses_dictionary_label_for_input_alias(
    spark_session,
):
    from common.quality_lib import standardize_dictionary_fields

    dictionary = spark_session.createDataFrame(
        [("municipio", "rede", "5", "Pública (Estadual e Municipal)")],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    dataframe = spark_session.createDataFrame([("Pública",)], ["rede"])

    standardized = standardize_dictionary_fields(
        dataframe,
        dictionary,
        source_table="municipio",
        columns=["rede"],
        input_aliases={"Pública": "5"},
    ).first()

    assert standardized["rede"] == "5"
    assert standardized["rede_descricao"] == "Pública (Estadual e Municipal)"


def test_enrich_municipality_dimension_preserves_rows_and_adds_attributes(
    spark_session,
):
    from common.quality_lib import enrich_municipality_dimension

    municipality = spark_session.createDataFrame(
        [("1100015", 2024), ("1100023", 2024)],
        ["id_municipio", "ano"],
    )
    directory = spark_session.createDataFrame(
        [("1100015", "Alta Floresta d'Oeste", 0)],
        ["id_municipio", "nome", "capital_uf"],
    )

    enriched = enrich_municipality_dimension(
        municipality,
        directory,
        {"nome": "nome_municipio", "capital_uf": "capital_uf"},
    )

    assert enriched.count() == municipality.count()
    rows = {row["id_municipio"]: row for row in enriched.collect()}
    assert rows["1100015"]["nome_municipio"] == "Alta Floresta d'Oeste"
    assert rows["1100015"]["capital_uf"] == 0
    assert rows["1100023"]["nome_municipio"] is None


def test_add_source_update_date_derives_date_from_bronze_partition_columns(
    spark_session,
):
    from common.quality_lib import add_source_update_date

    municipality = spark_session.createDataFrame(
        [("1100015", 2024, 11, 30)],
        ["id_municipio", "ref_ano", "ref_mes", "ref_dia"],
    )

    enriched = add_source_update_date(municipality)
    row = enriched.first()

    assert enriched.schema["_source_date_ref"].dataType.simpleString() == "date"
    assert str(row["_source_date_ref"]) == "2024-11-30"


def test_enrich_municipality_dimension_rejects_duplicate_directory_keys(
    spark_session,
):
    from common.quality_lib import enrich_municipality_dimension

    municipality = spark_session.createDataFrame([("1100015",)], ["id_municipio"])
    directory = spark_session.createDataFrame(
        [("1100015", "A"), ("1100015", "B")],
        ["id_municipio", "nome"],
    )

    with pytest.raises(ValueError, match="mais de uma linha"):
        enrich_municipality_dimension(
            municipality, directory, {"nome": "nome_municipio"}
        )


def test_build_municipality_geography_lookup_collapses_repeated_dimension_rows(
    spark_session,
):
    from common.quality_lib import build_municipality_geography_lookup

    municipality = spark_session.createDataFrame(
        [
            ("1100015", "RO", "Alta Floresta d'Oeste", 2023),
            ("1100015", "RO", "Alta Floresta d'Oeste", 2024),
        ],
        ["id_municipio", "sigla_uf", "nome_municipio", "ano"],
    )

    lookup = build_municipality_geography_lookup(municipality)

    assert lookup.count() == 1


def test_build_municipality_geography_lookup_rejects_conflicting_names(
    spark_session,
):
    from common.quality_lib import build_municipality_geography_lookup

    municipality = spark_session.createDataFrame(
        [
            ("1100015", "RO", "Alta Floresta d'Oeste"),
            ("1100015", "RO", "Nome conflitante"),
        ],
        ["id_municipio", "sigla_uf", "nome_municipio"],
    )

    with pytest.raises(ValueError, match="mais de uma combinação"):
        build_municipality_geography_lookup(municipality)


def test_project_curated_students_enforces_exact_schema_and_types(spark_session):
    from common.quality_lib import project_curated_students

    dataframe = spark_session.createDataFrame(
        [
            (
                2024,
                "aluno-1",
                "1100015",
                "escola-1",
                "3",
                "2",
                "1",
                "1",
                "1",
                "0",
                750.55,
                0.123456,
                "RO",
                "Alta Floresta d'Oeste",
                "Municipal",
                "2° ano do Ensino Fundamental",
                "Presente",
                "Prova preenchida",
                "Não",
                2024,
                11,
                30,
                "basededados_bigquery",
                "2024-11-30T12:15:00Z",
                "2024-12-01 10:00:00",
            )
        ],
        [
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
        ],
    )

    projected = project_curated_students(dataframe)
    row = projected.first()

    assert projected.columns == [
        "ano",
        "id_aluno",
        "id_municipio",
        "id_escola",
        "rede",
        "rede_descricao",
        "serie",
        "serie_descricao",
        "caderno",
        "presenca",
        "presenca_descricao",
        "preenchimento_caderno",
        "preenchimento_caderno_descricao",
        "alfabetizado",
        "alfabetizado_descricao",
        "proficiencia",
        "peso_aluno",
        "sigla_uf",
        "nome_municipio",
        "_source_date_ref",
        "_source",
        "_ingested_at",
        "_processed_silver_at",
    ]
    assert projected.schema["ano"].dataType.simpleString() == "int"
    assert projected.schema["proficiencia"].dataType.simpleString() == "decimal(10,2)"
    assert projected.schema["peso_aluno"].dataType.simpleString() == "decimal(12,6)"
    assert projected.schema["_source_date_ref"].dataType.simpleString() == "date"
    assert projected.schema["_ingested_at"].dataType.simpleString() == "timestamp"
    assert row["rede"] == 3
    assert row["rede_descricao"] == "Municipal"
    assert row["presenca"] == 1
    assert row["presenca_descricao"] == "Presente"
    assert str(row["proficiencia"]) == "750.55"
    assert str(row["peso_aluno"]) == "0.123456"
    assert str(row["_source_date_ref"]) == "2024-11-30"


def test_project_curated_students_rejects_unrepresentable_integer_values(
    spark_session,
):
    from common.quality_lib import project_curated_students

    dataframe = spark_session.createDataFrame(
        [
            (
                2024,
                "aluno-1",
                "1100015",
                "escola-1",
                "3",
                "2",
                "letra",
                "1",
                "1",
                "0",
                750.55,
                0.123456,
                "RO",
                "Alta Floresta d'Oeste",
                "Municipal",
                "2° ano do Ensino Fundamental",
                "Presente",
                "Prova preenchida",
                "Não",
                2024,
                11,
                30,
                "basededados_bigquery",
                "2024-11-30T12:15:00Z",
                "2024-12-01 10:00:00",
            )
        ],
        [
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
        ],
    )

    with pytest.raises(ValueError, match="incompatíveis com os tipos"):
        project_curated_students(dataframe)


# Cobertura direta dos helpers extraídos de standardize_dictionary_fields.
def test_dictionary_schema_helper_rejects_missing_required_columns(spark_session):
    from common.quality_lib import _validate_dictionary_schema

    dictionary = spark_session.createDataFrame([("alunos",)], ["id_tabela"])
    with pytest.raises(ValueError, match="colunas obrigatórias"):
        _validate_dictionary_schema(dictionary)


def test_dictionary_target_helper_rejects_missing_and_reserved_columns(spark_session):
    from common.quality_lib import _validate_dictionary_target

    dataframe = spark_session.createDataFrame([("3",)], ["rede"])
    with pytest.raises(ValueError, match="não existe"):
        _validate_dictionary_target(dataframe, "alunos", "serie")
    with pytest.raises(ValueError, match="já existe"):
        _validate_dictionary_target(
            dataframe.withColumn(
                "rede_descricao", __import__("pyspark").sql.functions.lit("Municipal")
            ),
            "alunos",
            "rede",
        )


def test_build_dictionary_mappings_rejects_empty_and_conflicting_mapping(spark_session):
    from common.quality_lib import _build_dictionary_mappings

    empty = spark_session.createDataFrame(
        [], "id_tabela string, nome_coluna string, chave string, valor string"
    )
    with pytest.raises(ValueError, match="não contém valores"):
        _build_dictionary_mappings(empty, "alunos", "rede")
    conflict = spark_session.createDataFrame(
        [("alunos", "rede", "3", "Municipal"), ("alunos", "rede", "3", "Estadual")],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    with pytest.raises(ValueError, match="conflitantes"):
        _build_dictionary_mappings(conflict, "alunos", "rede")


def test_build_dictionary_aliases_rejects_ambiguous_alias(spark_session):
    from common.quality_lib import _build_dictionary_mappings, _build_dictionary_aliases

    dictionary = spark_session.createDataFrame(
        [("alunos", "rede", "3", "Municipal"), ("alunos", "rede", "4", "Estadual")],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    mappings = _build_dictionary_mappings(dictionary, "alunos", "rede")
    with pytest.raises(ValueError, match="ambígua"):
        _build_dictionary_aliases(mappings, "alunos", "rede", {"Municipal": "4"})


def test_build_single_dictionary_alias_rejects_unknown_key(spark_session):
    from common.quality_lib import (
        _build_dictionary_mappings,
        _build_single_dictionary_alias,
    )

    dictionary = spark_session.createDataFrame(
        [("alunos", "rede", "3", "Municipal")],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    mappings = _build_dictionary_mappings(dictionary, "alunos", "rede")
    with pytest.raises(ValueError, match="chave inexistente"):
        _build_single_dictionary_alias(mappings, "Município", "9", "alunos", "rede")


def test_validate_dictionary_matches_returns_dataframe_when_no_flags(spark_session):
    from common.quality_lib import _validate_dictionary_matches

    dataframe = spark_session.createDataFrame([("3",)], ["rede"])
    assert _validate_dictionary_matches(dataframe, "alunos", ["rede"], []) is dataframe
