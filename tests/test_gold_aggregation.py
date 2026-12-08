import os
import shutil
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from common.gold_aggregation import (
    GOLD_TRANSFORM_VERSION,
    aggregate_indicators,
    aggregate_public_indicators,
    attach_municipal_meta_indicators,
    attach_official_municipal_rates,
    build_feature_store,
    compare_to_official_target,
    should_skip_gold_processing,
)


@pytest.fixture(scope="module")
def spark():
    java_home = os.environ.get("JAVA_HOME")
    java_from_home = Path(java_home, "bin", "java") if java_home else None
    if not shutil.which("java") and not (
        java_from_home
        and java_from_home.is_file()
        and os.access(java_from_home, os.X_OK)
    ):
        pytest.skip("Java is required for local Spark aggregation tests.")

    session = (
        SparkSession.builder.appName("gold-aggregation-tests")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def student_rows():
    return [
        {
            "id_municipio": "1",
            "sigla_uf": "AA",
            "ano": 2024,
            "rede": "3",
            "serie": "2",
            "proficiencia": 700.0,
            "peso_aluno": 1.0,
            "alfabetizado": "1",
            "taxa_alfabetizacao_municipio": 70.0,
            "taxa_alfabetizacao_uf": 75.0,
        },
        {
            "id_municipio": "1",
            "sigla_uf": "AA",
            "ano": 2024,
            "rede": "3",
            "serie": "2",
            "proficiencia": 800.0,
            "peso_aluno": 3.0,
            "alfabetizado": "0",
            "taxa_alfabetizacao_municipio": 70.0,
            "taxa_alfabetizacao_uf": 75.0,
        },
        {
            "id_municipio": "2",
            "sigla_uf": "AA",
            "ano": 2024,
            "rede": "3",
            "serie": "2",
            "proficiencia": 800.0,
            "peso_aluno": 1.0,
            "alfabetizado": "1",
            "taxa_alfabetizacao_municipio": 90.0,
            "taxa_alfabetizacao_uf": 75.0,
        },
        {
            "id_municipio": "1",
            "sigla_uf": "AA",
            "ano": 2024,
            "rede": "2",
            "serie": "2",
            "proficiencia": 800.0,
            "peso_aluno": 2.0,
            "alfabetizado": "1",
            "taxa_alfabetizacao_municipio": 70.0,
            "taxa_alfabetizacao_uf": 75.0,
        },
        {
            "id_municipio": "3",
            "sigla_uf": "BB",
            "ano": 2024,
            "rede": "2",
            "serie": "2",
            "proficiencia": 700.0,
            "peso_aluno": 1.0,
            "alfabetizado": "0",
            "taxa_alfabetizacao_municipio": 50.0,
            "taxa_alfabetizacao_uf": 50.0,
        },
        {
            "id_municipio": "3",
            "sigla_uf": "BB",
            "ano": 2024,
            "rede": "3",
            "serie": "2",
            "proficiencia": 700.0,
            "peso_aluno": 1.0,
            "alfabetizado": "1",
            "taxa_alfabetizacao_municipio": 50.0,
            "taxa_alfabetizacao_uf": 50.0,
        },
        {
            "id_municipio": "1",
            "sigla_uf": "AA",
            "ano": 2024,
            "rede": "4",
            "serie": "2",
            "proficiencia": 900.0,
            "peso_aluno": 50.0,
            "alfabetizado": "1",
            "taxa_alfabetizacao_municipio": 100.0,
            "taxa_alfabetizacao_uf": 100.0,
        },
    ]


def _indicators_by_level(spark, student_rows):
    students = spark.createDataFrame(student_rows)
    return {
        "municipio": aggregate_indicators(
            students,
            ["id_municipio", "sigla_uf", "ano", "rede", "serie"],
            "taxa_alfabetizacao_municipio",
        ),
        "uf": aggregate_indicators(
            students,
            ["sigla_uf", "ano", "rede", "serie"],
            "taxa_alfabetizacao_uf",
        ),
        "brasil": aggregate_indicators(
            students,
            ["ano", "rede", "serie"],
        ),
    }


def test_indicators_are_weighted_at_each_geographic_level(spark, student_rows):
    indicators = _indicators_by_level(spark, student_rows)

    municipal = indicators["municipio"].filter("id_municipio = '1' AND rede = '3'")
    assert municipal.select("taxa_alfabetizacao_recalculada").first()[0] == 25.0
    assert municipal.select("taxa_alfabetizacao_oficial_inep").first()[0] == 70.0
    assert municipal.select("total_alunos_alfabetizados").first()[0] == 1

    uf = indicators["uf"].filter("rede = '3' AND sigla_uf = 'AA'")
    assert uf.select("taxa_alfabetizacao_recalculada").first()[0] == 40.0
    assert uf.select("id_municipio").first()[0] is None

    brasil = indicators["brasil"].filter("rede = '2'")
    assert brasil.select("taxa_alfabetizacao_recalculada").first()[0] == 66.67
    assert brasil.select("sigla_uf").first()[0] is None


def test_aggregation_combines_sources_for_the_same_business_group(spark):
    students = spark.createDataFrame(
        [
            ("1", "AA", 2024, "3", "2", 700.0, 1.0, "1", "basededados_bigquery"),
            ("1", "AA", 2024, "3", "2", 800.0, 1.0, "0", "streaming_event"),
        ],
        [
            "id_municipio",
            "sigla_uf",
            "ano",
            "rede",
            "serie",
            "proficiencia",
            "peso_aluno",
            "alfabetizado",
            "_source",
        ],
    )

    indicators = aggregate_indicators(
        students,
        ["id_municipio", "sigla_uf", "ano", "rede", "serie"],
    )

    assert indicators.count() == 1
    row = indicators.first()
    assert row["total_alunos_avaliados"] == 2
    assert row["total_alunos_alfabetizados"] == 1
    assert row["taxa_alfabetizacao_recalculada"] == 50.0
    assert "_source" not in indicators.columns


def test_official_municipal_rates_are_joined_from_the_silver_dimension(spark):
    students = spark.createDataFrame(
        [
            ("1", "AA", 2024, 3, 2, 700.0, 1.0, 1),
            ("1", "AA", 2024, 3, 2, 800.0, 1.0, 0),
        ],
        [
            "id_municipio",
            "sigla_uf",
            "ano",
            "rede",
            "serie",
            "proficiencia",
            "peso_aluno",
            "alfabetizado",
        ],
    )
    municipality_dimension = spark.createDataFrame(
        [("1", 2024, "3", "2", 70.0)],
        [
            "id_municipio",
            "ano",
            "rede",
            "serie",
            "taxa_alfabetizacao_municipio",
        ],
    )

    joined = attach_official_municipal_rates(students, municipality_dimension)
    indicators = aggregate_indicators(
        joined,
        ["id_municipio", "sigla_uf", "ano", "rede", "serie"],
        "taxa_alfabetizacao_municipio",
    )

    row = indicators.first()
    assert row["total_alunos_avaliados"] == 2
    assert row["taxa_alfabetizacao_oficial_inep"] == 70.0
    assert row["taxa_alfabetizacao_recalculada"] == 50.0


def test_official_municipal_rate_join_rejects_duplicate_dimension_keys(spark):
    students = spark.createDataFrame(
        [("1", 2024, 3, 2)],
        ["id_municipio", "ano", "rede", "serie"],
    )
    municipality_dimension = spark.createDataFrame(
        [("1", 2024, "3", "2", 70.0), ("1", 2024, "3", "2", 71.0)],
        [
            "id_municipio",
            "ano",
            "rede",
            "serie",
            "taxa_alfabetizacao_municipio",
        ],
    )

    with pytest.raises(ValueError, match="mais de uma taxa oficial"):
        attach_official_municipal_rates(students, municipality_dimension)


def test_public_indicators_combine_state_and_municipal_networks_by_weight(
    spark, student_rows
):
    students = spark.createDataFrame(student_rows)
    uf = aggregate_public_indicators(
        students,
        ["sigla_uf", "ano", "serie"],
    )
    brasil = aggregate_public_indicators(
        students,
        ["ano", "serie"],
    )

    uf_rows = {
        row["sigla_uf"]: row
        for row in uf.select(
            "sigla_uf",
            "rede",
            "soma_peso_amostral",
            "soma_peso_alfabetizados",
            "taxa_alfabetizacao_recalculada",
            "taxa_alfabetizacao_oficial_inep",
        ).collect()
    }
    assert set(uf_rows) == {"AA", "BB"}
    assert uf_rows["AA"]["rede"] == "5"
    assert uf_rows["AA"]["soma_peso_amostral"] == 7.0
    assert uf_rows["AA"]["soma_peso_alfabetizados"] == 4.0
    assert uf_rows["AA"]["taxa_alfabetizacao_recalculada"] == 57.14
    assert uf_rows["AA"]["taxa_alfabetizacao_oficial_inep"] is None
    assert uf_rows["BB"]["taxa_alfabetizacao_recalculada"] == 50.0

    national = brasil.first()
    assert national["rede"] == "5"
    assert national["soma_peso_amostral"] == 9.0
    assert national["soma_peso_alfabetizados"] == 5.0
    assert national["taxa_alfabetizacao_recalculada"] == 55.56


def test_comparisons_use_year_and_geography_specific_metas(spark, student_rows):
    indicators = _indicators_by_level(spark, student_rows)
    students = spark.createDataFrame(student_rows)

    municipal_metas = spark.createDataFrame(
        [
            ("1", 2024, "Municipal", 60.0, 80.0),
            ("2", 2024, "Municipal", 85.0, 80.0),
            ("3", 2024, "Municipal", 55.0, 80.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "meta_alfabetizacao_2024",
            "meta_alfabetizacao_2030",
        ],
    )
    uf_metas = spark.createDataFrame(
        [
            ("AA", 2024, "Pública", 60.0, 80.0),
            ("BB", 2024, "Pública", 45.0, 80.0),
        ],
        [
            "sigla_uf",
            "ano",
            "rede",
            "meta_alfabetizacao_2024",
            "meta_alfabetizacao_2030",
        ],
    )
    brasil_metas = spark.createDataFrame(
        [(2024, "Pública", 55.0, 80.0)],
        [
            "ano",
            "rede",
            "meta_alfabetizacao_2024",
            "meta_alfabetizacao_2030",
        ],
    )

    municipal = compare_to_official_target(
        indicators["municipio"], "3", municipal_metas, "id_municipio"
    )
    uf = compare_to_official_target(
        aggregate_public_indicators(students, ["sigla_uf", "ano", "serie"]),
        "5",
        uf_metas,
        "sigla_uf",
    )
    brasil = compare_to_official_target(
        aggregate_public_indicators(students, ["ano", "serie"]),
        "5",
        brasil_metas,
        None,
    )

    assert {row["rede"] for row in municipal.select("rede").distinct().collect()} == {
        "3"
    }
    assert {row["rede"] for row in uf.select("rede").distinct().collect()} == {"5"}
    assert {row["rede"] for row in brasil.select("rede").distinct().collect()} == {"5"}

    municipal_below_target = municipal.filter("id_municipio = '1'").first()
    assert municipal_below_target["meta_ano_vigente"] == 60.0
    assert municipal_below_target["meta_pactuada_2030"] == 80.0
    assert municipal_below_target["gap_para_meta"] == -35.0
    assert municipal_below_target["status_meta"] == "Não Atingiu a Meta"
    assert municipal.filter("id_municipio = '2'").first()["status_meta"] == (
        "Atingiu a Meta"
    )
    assert (
        uf.filter("sigla_uf = 'AA'").first()["taxa_alfabetizacao_recalculada"] == 57.14
    )
    assert uf.filter("sigla_uf = 'AA'").first()["meta_ano_vigente"] == 60.0
    assert brasil.first()["taxa_alfabetizacao_recalculada"] == 55.56
    assert brasil.first()["meta_ano_vigente"] == 55.0


def test_municipal_indicators_include_annual_and_2030_meta_fields(spark):
    indicators = spark.createDataFrame(
        [
            ("1", "AA", 2024, "3", "2", 2, 55.0),
            ("1", "AA", 2024, "2", "2", 3, 60.0),
            ("2", "AA", 2024, "3", "2", 1, 80.0),
            ("3", "BB", 2024, "3", "2", 4, 85.0),
            ("4", "BB", 2024, "2", "2", 0, None),
        ],
        [
            "id_municipio",
            "sigla_uf",
            "ano",
            "rede",
            "serie",
            "total_alunos_alfabetizados",
            "taxa_alfabetizacao_recalculada",
        ],
    )
    metas = spark.createDataFrame(
        [
            ("1", 2024, "Municipal", 60.0, 80.0),
            ("3", 2024, "Municipal", 70.0, 80.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "meta_alfabetizacao_2024",
            "meta_alfabetizacao_2030",
        ],
    )

    comparison = compare_to_official_target(indicators, "3", metas, "id_municipio")
    enriched = attach_municipal_meta_indicators(indicators, comparison)
    rows = {(row["id_municipio"], row["rede"]): row for row in enriched.collect()}

    municipal = rows[("1", "3")]
    assert municipal["total_alunos_alfabetizados"] == 2
    assert municipal["meta_alfabetizacao_ano"] == 60.0
    assert municipal["meta_alfabetizacao_2030"] == 80.0
    assert municipal["gap_meta_ano_pp"] == -5.0
    assert municipal["status_meta_ano"] == "Não Atingiu a Meta"
    assert municipal["gap_meta_2030_pp"] == -25.0
    assert municipal["status_meta_2030"] == "Não Atingiu a Meta"

    non_municipal = rows[("1", "2")]
    assert non_municipal["meta_alfabetizacao_ano"] is None
    assert non_municipal["meta_alfabetizacao_2030"] is None
    assert non_municipal["status_meta_ano"] == "Sem Meta Cadastrada"
    assert non_municipal["status_meta_2030"] == "Sem Meta Cadastrada"

    municipality_without_target = rows[("2", "3")]
    assert municipality_without_target["status_meta_ano"] == "Sem Meta Cadastrada"
    assert municipality_without_target["status_meta_2030"] == "Sem Meta Cadastrada"
    municipality_above_target = rows[("3", "3")]
    assert municipality_above_target["status_meta_ano"] == "Atingiu a Meta"
    assert municipality_above_target["status_meta_2030"] == "Atingiu a Meta"
    municipality_without_result = rows[("4", "2")]
    assert municipality_without_result["status_meta_ano"] == "Sem Resultado Calculado"
    assert municipality_without_result["status_meta_2030"] == "Sem Resultado Calculado"


def test_each_year_uses_its_own_annual_meta_column(spark):
    indicators = spark.createDataFrame(
        [
            ("1", 2024, "3", 60.0),
            ("1", 2025, "3", 63.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "taxa_alfabetizacao_recalculada",
        ],
    )
    metas = spark.createDataFrame(
        [
            ("1", 2024, "Municipal", 59.9, 64.0, 80.0),
            ("1", 2025, "Municipal", 59.9, 64.0, 80.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "meta_alfabetizacao_2024",
            "meta_alfabetizacao_2025",
            "meta_alfabetizacao_2030",
        ],
    )

    compared = compare_to_official_target(indicators, "3", metas, "id_municipio")
    rows = {row["ano"]: row for row in compared.collect()}

    assert rows[2024]["meta_ano_vigente"] == 59.9
    assert rows[2024]["gap_para_meta"] == 0.1
    assert rows[2025]["meta_ano_vigente"] == 64.0
    assert rows[2025]["gap_para_meta"] == -1.0


def test_status_distinguishes_missing_result_and_missing_meta(spark):
    indicators = spark.createDataFrame(
        [
            ("1", 2023, "3", "2", "source", 65.0),
            ("2", 2024, "3", "2", "source", None),
            ("3", 2025, "3", "2", "source", 65.0),
            ("4", 2024, "3", "2", "source", 69.0),
            ("5", 2024, "3", "2", "source", 75.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "serie",
            "_source",
            "taxa_alfabetizacao_recalculada",
        ],
    )
    metas = spark.createDataFrame(
        [
            ("1", 2023, "Municipal", "source", 60.0, 70.0, 80.0),
            ("2", 2024, "Municipal", "source", 70.0, 70.0, 80.0),
            ("3", 2025, "Municipal", "source", 60.0, None, 80.0),
            ("4", 2024, "Municipal", "source", 70.0, 70.0, 80.0),
            ("5", 2024, "Municipal", "source", 70.0, 70.0, 80.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "_source",
            "meta_alfabetizacao_2024",
            "meta_alfabetizacao_2025",
            "meta_alfabetizacao_2030",
        ],
    )

    compared = compare_to_official_target(indicators, "3", metas, "id_municipio")
    rows = {row["id_municipio"]: row for row in compared.collect()}

    assert rows["1"]["meta_ano_vigente"] is None
    assert rows["1"]["gap_para_meta"] is None
    assert rows["1"]["status_meta"] == "Sem Meta Cadastrada"
    assert rows["2"]["status_meta"] == "Sem Resultado Calculado"
    assert rows["2"]["gap_para_meta"] is None
    assert rows["3"]["status_meta"] == "Sem Meta Cadastrada"
    assert rows["3"]["meta_ano_vigente"] is None
    assert rows["4"]["status_meta"] == "Não Atingiu a Meta"
    assert rows["4"]["gap_para_meta"] == -1.0
    assert rows["5"]["status_meta"] == "Atingiu a Meta"


def test_join_ignores_source_and_keeps_series_separate(spark):
    indicators = spark.createDataFrame(
        [
            ("1", 2024, "3", "2", "basededados_bigquery", 60.0),
            ("1", 2024, "3", "3", "basededados_bigquery", 75.0),
            ("1", 2024, "3", "4", "streaming_event", 90.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "serie",
            "_source",
            "taxa_alfabetizacao_recalculada",
        ],
    )
    metas = spark.createDataFrame(
        [
            (
                "1",
                2024,
                "Municipal",
                "basededados_bigquery",
                70.0,
                80.0,
            )
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "_source",
            "meta_alfabetizacao_2024",
            "meta_alfabetizacao_2030",
        ],
    )

    compared = compare_to_official_target(indicators, "3", metas, "id_municipio")
    rows = {row["serie"]: row for row in compared.collect()}

    assert len(rows) == 3
    assert rows["2"]["meta_ano_vigente"] == 70.0
    assert rows["2"]["status_meta"] == "Não Atingiu a Meta"
    assert rows["3"]["meta_ano_vigente"] == 70.0
    assert rows["3"]["status_meta"] == "Atingiu a Meta"
    assert rows["4"]["meta_ano_vigente"] == 70.0
    assert rows["4"]["status_meta"] == "Atingiu a Meta"
    assert "_source" not in compared.columns


def test_duplicate_meta_business_keys_raise_error(spark):
    indicators = spark.createDataFrame(
        [("1", 2024, "3", 60.0)],
        ["id_municipio", "ano", "rede", "taxa_alfabetizacao_recalculada"],
    )
    metas = spark.createDataFrame(
        [
            ("1", 2024, "Municipal", 70.0),
            ("1", 2024, "Municipal", 75.0),
        ],
        [
            "id_municipio",
            "ano",
            "rede",
            "meta_alfabetizacao_2024",
        ],
    )

    with pytest.raises(ValueError, match="mais de uma linha por chave"):
        compare_to_official_target(indicators, "3", metas, "id_municipio")


def test_missing_meta_table_is_an_explicit_error(spark):
    indicators = spark.createDataFrame(
        [("1", 2024, "3", 60.0)],
        ["id_municipio", "ano", "rede", "taxa_alfabetizacao_recalculada"],
    )

    with pytest.raises(ValueError, match="obrigatória"):
        compare_to_official_target(indicators, "3", None, "id_municipio")


def test_missing_geographic_key_does_not_broadcast_national_meta(spark):
    indicators = spark.createDataFrame(
        [("1", 2024, "3", 60.0)],
        ["id_municipio", "ano", "rede", "taxa_alfabetizacao_recalculada"],
    )
    national_metas = spark.createDataFrame(
        [(2024, "Municipal", 70.0)],
        ["ano", "rede", "meta_alfabetizacao_2024"],
    )

    with pytest.raises(ValueError, match="chave geográfica"):
        compare_to_official_target(indicators, "3", national_metas, "id_municipio")


def test_feature_stores_exclude_comparison_outputs(spark):
    comparison = spark.createDataFrame(
        [
            (
                "1",
                "AA",
                2024,
                "3",
                "2",
                "source",
                10,
                15.0,
                720.0,
                65.0,
                60.0,
                80.0,
                59.9,
                5.0,
                "Atingiu a Meta",
            )
        ],
        [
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
            "meta_alfabetizacao_2024",
            "gap_para_meta",
            "status_meta",
        ],
    )

    feature_store = build_feature_store(comparison)
    comparison_columns = {
        "taxa_alfabetizacao_recalculada",
        "meta_ano_vigente",
        "meta_pactuada_2030",
        "meta_alfabetizacao_2024",
        "gap_para_meta",
        "status_meta",
        "rotulo_alvo",
    }

    assert feature_store.count() == 1
    assert comparison_columns.isdisjoint(feature_store.columns)
    assert "_source" not in feature_store.columns


def test_gold_skip_requires_the_current_transformation_version():
    assert should_skip_gold_processing(
        "SKIPPED (Already Up-to-Date)",
        True,
        GOLD_TRANSFORM_VERSION,
    )
    assert not should_skip_gold_processing(
        "SKIPPED (Already Up-to-Date)",
        True,
        "previous-version",
    )
    assert not should_skip_gold_processing(
        "SUCCEEDED",
        True,
        GOLD_TRANSFORM_VERSION,
    )
    assert not should_skip_gold_processing(
        "SKIPPED (Already Up-to-Date)",
        False,
        GOLD_TRANSFORM_VERSION,
    )
