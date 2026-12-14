from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from common.manifest_lib import (
    get_latest_bronze_manifest,
    get_latest_manifest,
    validate_bronze_manifest,
)

ENTITIES = ["alunos", "municipio", "uf"]


def _manifest(status="SUCCEEDED", entity_status="SUCCEEDED"):
    return {
        "status": status,
        "tables_metrics": [
            {
                "entity": entity,
                "status": entity_status,
                "s3_prefix": f"s3://data-bucket/bronze/{entity}/ref_ano=2026/",
            }
            for entity in ENTITIES
        ],
    }


def test_get_latest_bronze_manifest_paginates_and_reads_latest():
    first_page = {
        "Contents": [
            {
                "Key": "auditoria/bronze/ingestion_date=2026-01-01/run_id=old/manifest.json",
                "LastModified": datetime(2026, 1, 1, tzinfo=timezone.utc),
            }
        ]
    }
    second_page = {
        "Contents": [
            {
                "Key": "auditoria/bronze/ingestion_date=2026-01-02/run_id=new/manifest.json",
                "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc),
            }
        ]
    }
    paginator = MagicMock()
    paginator.paginate.return_value = [first_page, second_page]
    client = MagicMock(get_paginator=MagicMock(return_value=paginator))
    client.get_object.return_value = {
        "Body": MagicMock(read=MagicMock(return_value=b'{"status":"SUCCEEDED"}'))
    }

    manifest = get_latest_bronze_manifest(client, "data-bucket")

    assert manifest == {"status": "SUCCEEDED"}
    client.get_object.assert_called_once_with(
        Bucket="data-bucket",
        Key="auditoria/bronze/ingestion_date=2026-01-02/run_id=new/manifest.json",
    )


def test_get_latest_manifest_paginates_for_requested_layer():
    paginator = MagicMock()
    paginator.paginate.return_value = [
        {
            "Contents": [
                {
                    "Key": "auditoria/silver/ingestion_date=2026-01-03/run_id=run/manifest.json",
                    "LastModified": datetime(2026, 1, 3, tzinfo=timezone.utc),
                }
            ]
        }
    ]
    client = MagicMock(get_paginator=MagicMock(return_value=paginator))
    client.get_object.return_value = {
        "Body": MagicMock(read=MagicMock(return_value=b'{"status":"SUCCEEDED"}'))
    }

    manifest = get_latest_manifest(
        client, "data-bucket", "auditoria/silver/", "Camada Silver"
    )

    assert manifest == {"status": "SUCCEEDED"}
    paginator.paginate.assert_called_once_with(
        Bucket="data-bucket",
        Prefix="auditoria/silver/",
    )


def test_get_latest_bronze_manifest_rejects_missing_or_unsuccessful_manifest():
    paginator = MagicMock()
    paginator.paginate.return_value = []
    client = MagicMock(get_paginator=MagicMock(return_value=paginator))
    with pytest.raises(FileNotFoundError, match="Não há manifesto"):
        get_latest_bronze_manifest(client, "data-bucket")

    paginator.paginate.return_value = [
        {
            "Contents": [
                {
                    "Key": "auditoria/bronze/ingestion_date=2026-01-02/run_id=failed/manifest.json",
                    "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc),
                }
            ]
        }
    ]
    client.get_object.return_value = {
        "Body": MagicMock(read=MagicMock(return_value=b'{"status":"FAILED"}'))
    }
    with pytest.raises(ValueError, match="não representa uma execução concluída"):
        get_latest_bronze_manifest(client, "data-bucket")


def test_validate_bronze_manifest_requires_all_entities_and_valid_prefixes():
    prefixes, all_skipped = validate_bronze_manifest(
        _manifest(entity_status="SKIPPED (Already Up-to-Date)"),
        "data-bucket",
        ENTITIES,
    )

    assert set(prefixes) == set(ENTITIES)
    assert all_skipped is True

    incomplete = _manifest()
    incomplete["tables_metrics"].pop()
    with pytest.raises(ValueError, match="não contém todas as entidades"):
        validate_bronze_manifest(incomplete, "data-bucket", ENTITIES)

    invalid_prefix = _manifest()
    invalid_prefix["tables_metrics"][0]["s3_prefix"] = "s3://other/bronze/alunos/"
    with pytest.raises(ValueError, match="prefixo inválido"):
        validate_bronze_manifest(invalid_prefix, "data-bucket", ENTITIES)


def test_validate_bronze_manifest_does_not_skip_if_any_entity_was_ingested():
    manifest = _manifest(entity_status="SKIPPED (Already Up-to-Date)")
    manifest["tables_metrics"][0]["status"] = "SUCCEEDED"

    _, all_skipped = validate_bronze_manifest(manifest, "data-bucket", ENTITIES)

    assert all_skipped is False


def test_manifest_listing_permission_failure_is_reported():
    paginator = MagicMock()
    paginator.paginate.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "denied"}},
        "ListObjectsV2",
    )
    client = MagicMock(get_paginator=MagicMock(return_value=paginator))

    with pytest.raises(RuntimeError, match="listar os manifestos"):
        get_latest_bronze_manifest(client, "data-bucket")


# Cobertura dos helpers da publicação Gold/Silver e leitura de manifestos.
def _gold_manifest(status="SUCCEEDED", gate="APPROVED", publication="COMMITTED"):
    return {
        "status": status,
        "gate_status": gate,
        "publication_status": publication,
        "gold_s3_prefixes": {"alunos": "s3://data-bucket/gold/runs/run-1/alunos/"},
    }


def _s3_client_for_manifests(manifests, bodies, parquet_keys=None):
    paginator = MagicMock()
    paginator.paginate.return_value = [{"Contents": manifests}]
    client = MagicMock(get_paginator=MagicMock(return_value=paginator))

    def get_object(Bucket, Key):
        from io import BytesIO

        return {"Body": BytesIO(bodies[Key])}

    def paginate(Bucket, Prefix):
        if Prefix.startswith("gold/runs/"):
            return [{"Contents": [{"Key": key} for key in (parquet_keys or [])]}]
        return [{"Contents": manifests}]

    client.get_object.side_effect = get_object
    client.get_paginator.return_value.paginate.side_effect = paginate
    return client


def test_get_latest_approved_gold_manifest_accepts_latest_committed_output():
    import json
    from common.manifest_lib import get_latest_approved_gold_manifest

    key = "auditoria/gold/run=1/manifest.json"
    manifests = [
        {"Key": key, "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc)}
    ]
    client = _s3_client_for_manifests(
        manifests,
        {key: json.dumps(_gold_manifest()).encode()},
        ["gold/runs/run-1/alunos/part-000.parquet"],
    )
    result = get_latest_approved_gold_manifest(client, "data-bucket", ["alunos"])
    assert result["publication_status"] == "COMMITTED"


def test_get_latest_approved_gold_manifest_skips_unapproved_and_returns_none():
    import json
    from common.manifest_lib import get_latest_approved_gold_manifest

    key = "auditoria/gold/run=1/manifest.json"
    manifest = _gold_manifest(gate="REJECTED")
    client = _s3_client_for_manifests(
        [{"Key": key, "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc)}],
        {key: json.dumps(manifest).encode()},
    )
    assert get_latest_approved_gold_manifest(client, "data-bucket", ["alunos"]) is None


def test_get_latest_approved_gold_manifest_rejects_missing_dataset_and_empty_output():
    import json
    from common.manifest_lib import get_latest_approved_gold_manifest

    key = "auditoria/gold/run=1/manifest.json"
    item = [{"Key": key, "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc)}]
    missing = _s3_client_for_manifests(
        item,
        {key: json.dumps(_gold_manifest()).encode()},
        ["gold/runs/run-1/alunos/file.parquet"],
    )
    with pytest.raises(ValueError, match="datasets obrigatórios"):
        get_latest_approved_gold_manifest(missing, "data-bucket", ["alunos", "uf"])

    empty = _s3_client_for_manifests(
        item, {key: json.dumps(_gold_manifest()).encode()}, []
    )
    with pytest.raises(ValueError, match="sem Parquet"):
        get_latest_approved_gold_manifest(empty, "data-bucket", ["alunos"])


def test_get_latest_approved_gold_manifest_rejects_invalid_output_uri():
    import json
    from common.manifest_lib import get_latest_approved_gold_manifest

    key = "auditoria/gold/run=1/manifest.json"
    manifest = _gold_manifest()
    manifest["gold_s3_prefixes"]["alunos"] = "s3://other/gold/runs/run-1/alunos/"
    client = _s3_client_for_manifests(
        [{"Key": key, "LastModified": datetime(2026, 1, 2, tzinfo=timezone.utc)}],
        {key: json.dumps(manifest).encode()},
    )
    with pytest.raises(ValueError, match="prefixo inválido"):
        get_latest_approved_gold_manifest(client, "data-bucket", ["alunos"])


def test_gold_manifest_helpers_validate_approval_and_outputs():
    from common.manifest_lib import _is_approved_commit, _validate_gold_manifest_outputs

    assert _is_approved_commit(_gold_manifest()) is True
    assert _is_approved_commit(_gold_manifest(publication="PENDING")) is False
    client = MagicMock()
    paginator = MagicMock()
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "gold/runs/r1/a.parquet"}]}
    ]
    client.get_paginator.return_value = paginator
    _validate_gold_manifest_outputs(
        client, "data-bucket", "manifest.json", _gold_manifest(), ["alunos"]
    )
