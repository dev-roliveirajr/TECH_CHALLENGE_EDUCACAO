"""Testes unitários do processador de eventos streaming."""

import os
import shutil
from pathlib import Path
import pytest

try:
    from pyspark.sql import SparkSession

    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False


def _load_processor():
    import importlib.util

    path = (
        Path(__file__).resolve().parents[1] / "src" / "scripts" / "events_processor.py"
    )
    spec = importlib.util.spec_from_file_location("events_processor_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_processor_can_be_imported_without_starting_streaming_job():
    processor = _load_processor()
    assert processor.spark is None
    assert callable(processor.process_metas_batch)


def test_meta_domain_configuration_covers_supported_domains():
    processor = _load_processor()
    assert processor._get_meta_domain_config("municipio") == {
        "territory_key": "id_municipio",
        "expected_rede": "Municipal",
        "business_keys": ["id_municipio", "ano", "rede"],
    }
    assert processor._get_meta_domain_config("uf")["business_keys"] == [
        "sigla_uf",
        "ano",
        "rede",
    ]
    assert processor._get_meta_domain_config("brasil")["business_keys"] == [
        "ano",
        "rede",
    ]


def test_meta_domain_configuration_rejects_unsupported_domain():
    processor = _load_processor()
    with pytest.raises(ValueError, match="Domínio de meta não suportado"):
        processor._get_meta_domain_config("escola")


@pytest.fixture(scope="module")
def spark_session():
    if not PYSPARK_AVAILABLE:
        pytest.skip("PySpark não está instalado; testes de integração Spark ignorados.")
    java_home = os.environ.get("JAVA_HOME")
    java_from_home = Path(java_home, "bin", "java") if java_home else None
    if not shutil.which("java") and not (
        java_from_home
        and java_from_home.is_file()
        and os.access(java_from_home, os.X_OK)
    ):
        pytest.skip("Java não está instalado ou configurado.")
    spark = (
        SparkSession.builder.appName("TestEventsProcessor")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_meta_invalid_condition_enforces_domain_contract(spark_session, monkeypatch):
    processor = _load_processor()
    monkeypatch.setattr(
        processor, "F", __import__("pyspark.sql.functions", fromlist=["functions"])
    )
    config = processor._get_meta_domain_config("municipio")
    dataframe = spark_session.createDataFrame(
        [
            (
                "e1",
                "META_UPDATE",
                "municipio",
                "2026-01-01T00:00:00",
                2026,
                "Municipal",
                80.0,
                "1100015",
            )
        ],
        [
            "event_id",
            "event_type",
            "domain",
            "event_time",
            "ano",
            "rede",
            "meta_alfabetizacao_2030",
            "id_municipio",
        ],
    )
    invalid = dataframe.filter(
        processor._build_meta_invalid_condition("municipio", config)
    )
    assert invalid.count() == 0
    invalid_domain = dataframe.withColumn(
        "domain", __import__("pyspark.sql.functions", fromlist=["functions"]).lit("uf")
    )
    assert (
        invalid_domain.filter(
            processor._build_meta_invalid_condition("municipio", config)
        ).count()
        == 1
    )
