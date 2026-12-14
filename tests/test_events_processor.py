"""Testes unitários e de integração do processador de eventos streaming."""

import datetime
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

try:
    from pyspark.sql import SparkSession
    import pyspark.sql.functions as F

    PYSPARK_AVAILABLE = True
except ImportError:
    SparkSession = None
    F = None
    PYSPARK_AVAILABLE = False

import shutil
import os


def _load_processor():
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
    assert callable(processor.process_alunos_batch)
    assert callable(processor.process_metas_batch)


def test_meta_domain_configuration_covers_supported_domains():
    processor = _load_processor()
    assert processor._get_meta_domain_config("municipio") == {
        "territory_key": "id_municipio",
        "expected_rede": "Municipal",
        "business_keys": ["id_municipio", "ano", "rede"],
    }
    assert processor._get_meta_domain_config("uf") == {
        "territory_key": "sigla_uf",
        "expected_rede": "Pública",
        "business_keys": ["sigla_uf", "ano", "rede"],
    }
    assert processor._get_meta_domain_config("brasil") == {
        "territory_key": None,
        "expected_rede": "Pública",
        "business_keys": ["ano", "rede"],
    }


def test_meta_domain_configuration_rejects_unsupported_domain():
    processor = _load_processor()
    with pytest.raises(ValueError, match="Domínio de meta não suportado"):
        processor._get_meta_domain_config("escola")


def test_check_local_events_exist(tmp_path):
    processor = _load_processor()

    missing_dir = tmp_path / "nao_existe"
    assert processor.check_local_events_exist(str(missing_dir)) is False

    empty_dir = tmp_path / "vazio"
    empty_dir.mkdir()
    (empty_dir / "ignore.txt").write_text("texto", encoding="utf-8")
    assert processor.check_local_events_exist(str(empty_dir)) is False

    nested_dir = empty_dir / "ref_ano=2026"
    nested_dir.mkdir()
    (nested_dir / "events.json").write_text('{"event_id": "1"}\n', encoding="utf-8")
    assert processor.check_local_events_exist(str(empty_dir)) is True


def test_check_s3_events_exist_and_missing_boto3(monkeypatch):
    processor = _load_processor()

    class FakePaginator:
        def __init__(self, pages):
            self._pages = pages

        def paginate(self, Bucket, Prefix):
            assert Bucket == "bucket-teste"
            assert Prefix == "bronze/events_raw_landing/"
            return self._pages

    class FakeS3Client:
        def __init__(self, pages):
            self._pages = pages

        def get_paginator(self, operation_name):
            assert operation_name == "list_objects_v2"
            return FakePaginator(self._pages)

    fake_boto3_with_json = SimpleNamespace(
        client=lambda service: FakeS3Client(
            [{"Contents": [{"Key": "bronze/events_raw_landing/alunos/a.json"}]}]
        )
    )
    monkeypatch.setattr(processor, "HAS_BOTO3", True)
    monkeypatch.setattr(processor, "boto3", fake_boto3_with_json)
    assert (
        processor.check_s3_events_exist("bucket-teste", "bronze/events_raw_landing/")
        is True
    )

    fake_boto3_without_json = SimpleNamespace(
        client=lambda service: FakeS3Client(
            [{"Contents": [{"Key": "bronze/events_raw_landing/alunos/_SUCCESS"}]}]
        )
    )
    monkeypatch.setattr(processor, "boto3", fake_boto3_without_json)
    assert (
        processor.check_s3_events_exist("bucket-teste", "bronze/events_raw_landing/")
        is False
    )

    monkeypatch.setattr(processor, "HAS_BOTO3", False)
    with pytest.raises(RuntimeError, match="boto3 é necessário"):
        processor.check_s3_events_exist("bucket-teste", "bronze/events_raw_landing/")


def test_check_events_path_exists_and_meta_landing_paths(tmp_path, monkeypatch):
    processor = _load_processor()

    monkeypatch.setattr(processor, "LOCAL_MODE", True)
    monkeypatch.setattr(processor, "EVENTS_LANDING_BASE", str(tmp_path))
    assert processor._meta_landing_paths() == [
        ("municipio", os.path.join(str(tmp_path), "meta_municipio")),
        ("uf", os.path.join(str(tmp_path), "meta_uf")),
        ("brasil", os.path.join(str(tmp_path), "meta_brasil")),
    ]

    landing = tmp_path / "meta_municipio"
    landing.mkdir()
    (landing / "lote.json").write_text("{}\n", encoding="utf-8")
    assert processor.check_events_path_exists(str(landing)) is True

    monkeypatch.setattr(processor, "LOCAL_MODE", False)
    monkeypatch.setattr(processor, "S3_BUCKET", "meu-bucket")
    monkeypatch.setattr(
        processor, "EVENTS_LANDING_BASE", "s3://meu-bucket/bronze/events_raw_landing/"
    )
    assert processor._meta_landing_paths() == [
        ("municipio", "s3://meu-bucket/bronze/events_raw_landing/meta_municipio/"),
        ("uf", "s3://meu-bucket/bronze/events_raw_landing/meta_uf/"),
        ("brasil", "s3://meu-bucket/bronze/events_raw_landing/meta_brasil/"),
    ]
    monkeypatch.setattr(
        processor,
        "check_s3_events_exist",
        lambda bucket, prefix: (bucket, prefix)
        == ("meu-bucket", "bronze/events_raw_landing/meta_uf/"),
    )
    assert (
        processor.check_events_path_exists(
            "s3://meu-bucket/bronze/events_raw_landing/meta_uf/"
        )
        is True
    )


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


def test_get_valid_student_rede_codes_reads_dictionary(spark_session, monkeypatch):
    processor = _load_processor()
    if not hasattr(processor, "_get_valid_student_rede_codes"):
        pytest.skip("_get_valid_student_rede_codes não disponível nesta versão.")

    monkeypatch.setattr(processor, "F", F)

    dictionary = spark_session.createDataFrame(
        [
            ("alunos", "rede", " 2 ", "Estadual"),
            ("alunos", "rede", "3", "Municipal"),
            ("alunos", "rede", "4", "Privada"),
            ("uf", "rede", "5", "Pública"),
            ("alunos", "serie", "2", "2º Ano"),
        ],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    assert processor._get_valid_student_rede_codes(dictionary) == ["2", "3", "4"]

    empty_dictionary = spark_session.createDataFrame(
        [("uf", "rede", "5", "Pública")],
        ["id_tabela", "nome_coluna", "chave", "valor"],
    )
    with pytest.raises(ValueError, match="alunos.rede"):
        processor._get_valid_student_rede_codes(empty_dictionary)


def test_prepare_valid_meta_events_deduplicates_and_standardizes_rede(
    spark_session, monkeypatch
):
    processor = _load_processor()
    monkeypatch.setattr(processor, "F", F)

    df_raw = spark_session.createDataFrame(
        [
            ("e1", "2026-12-14T10:00:00Z", 2024, "Municipal", "4205407", None, None),
            (
                "e2",
                "2026-12-14T10:05:00Z",
                2024,
                "Municipal",
                "4205407",
                "streaming_event",
                None,
            ),
            (
                "e3",
                "2026-12-14T10:00:00Z",
                2024,
                "Pública",
                "SP",
                None,
                "2026-12-14T10:01:00Z",
            ),
        ],
        [
            "event_id",
            "event_time",
            "ano",
            "rede",
            "territorio",
            "_source",
            "_ingested_at",
        ],
    )

    prepared = processor._prepare_valid_meta_events(
        df_raw, ["territorio", "ano", "rede"]
    )
    rows = {row["event_id"]: row.asDict() for row in prepared.collect()}

    assert set(rows) == {"e2", "e3"}
    assert rows["e2"]["_source"] == "streaming_event"
    assert rows["e2"]["_ingested_at"] == "2026-12-14T10:05:00Z"
    assert rows["e2"]["_processed_silver_at"] is not None
    assert rows["e3"]["_source"] == "streaming_event"
    assert rows["e3"]["_ingested_at"] == "2026-12-14T10:01:00Z"

    if "rede_descricao" in prepared.columns:
        assert rows["e2"]["rede"] == "3"
        assert rows["e2"]["rede_descricao"] == "Municipal"
        assert rows["e3"]["rede"] == "5"
        assert rows["e3"]["rede_descricao"] == "Pública"

    if "_source_date_ref" in prepared.columns:
        assert rows["e2"]["_source_date_ref"] == datetime.date(2026, 12, 14)
        assert rows["e3"]["_source_date_ref"] == datetime.date(2026, 12, 14)


def test_quarantine_invalid_meta_events_and_process_metas_batch(
    spark_session, tmp_path, monkeypatch
):
    processor = _load_processor()
    monkeypatch.setattr(processor, "F", F)
    monkeypatch.setattr(processor, "LOCAL_MODE", True)
    monkeypatch.setattr(processor, "HAS_GLUE", False)
    monkeypatch.setattr(
        processor, "QUARANTINE_PATH", str(tmp_path / "quarentena") + "/"
    )
    monkeypatch.setattr(processor, "SILVER_PATH", str(tmp_path / "silver") + "/")
    monkeypatch.setattr(processor, "processed_metas_valid_count", 0)
    monkeypatch.setattr(processor, "processed_metas_quarantine_count", 0)
    monkeypatch.setattr(
        processor,
        "processed_metas_by_domain",
        {"municipio": 0, "uf": 0, "brasil": 0},
    )

    empty_df = spark_session.createDataFrame([], processor.EVENTOS_METAS_SCHEMA)
    assert processor._quarantine_invalid_meta_events(empty_df, "municipio") == 0
    processor.process_metas_batch(empty_df, 0, "municipio")

    batch_rows = [
        (
            "m1",
            "META_UPDATE",
            "municipio",
            "2026-12-14T10:00:00Z",
            2024,
            "Municipal",
            64.75,
            64.75,
            69.7,
            72.8,
            77.16,
            79.88,
            80.0,
            80.0,
            87.73,
            "streaming_event",
            None,
            "4205407",
            None,
            None,
        ),
        (
            "m2",
            "META_UPDATE",
            "municipio",
            "2026-12-14T10:00:00Z",
            2024,
            "Privada",
            62.39,
            62.39,
            65.1,
            69.08,
            72.14,
            76.18,
            78.42,
            80.0,
            87.04,
            "streaming_event",
            None,
            "5300108",
            None,
            None,
        ),
    ]
    df_batch = spark_session.createDataFrame(batch_rows, processor.EVENTOS_METAS_SCHEMA)

    processor.process_metas_batch(df_batch, 0, "municipio")

    assert processor.processed_metas_valid_count == 1
    assert processor.processed_metas_quarantine_count == 1
    assert processor.processed_metas_by_domain["municipio"] == 1

    quarantine_df = spark_session.read.parquet(
        str(tmp_path / "quarentena" / "metas_municipio")
    )
    assert quarantine_df.count() == 1
    assert quarantine_df.first()["event_id"] == "m2"
    assert "_quarantine_reason" in quarantine_df.columns

    silver_df = spark_session.read.parquet(str(tmp_path / "silver" / "metas_municipio"))
    assert silver_df.count() == 1
    silver_row = silver_df.first()
    assert silver_row["id_municipio"] == "4205407"
    if "rede_descricao" in silver_df.columns:
        assert silver_row["rede"] == "3"
        assert silver_row["rede_descricao"] == "Municipal"
    if "_source_date_ref" in silver_df.columns:
        assert silver_row["_source_date_ref"] == datetime.date(2026, 12, 14)
