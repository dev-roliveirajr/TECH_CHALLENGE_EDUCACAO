"""
===============================================================================
COLETOR DE MÉTRICAS DE EXECUÇÃO (monitor/metrics_fetcher.py)
===============================================================================
Descrição: Consulta as APIs do AWS Glue, CloudWatch e manifestos S3 para obter
duração, consumo de DPU, custos Multi-Cloud (BigQuery + Egress), armazenamento S3
e estimativas de custo das execuções.
===============================================================================
"""

import json
import os
import boto3
from dotenv import load_dotenv

load_dotenv()

AWS_REGION = os.getenv("AWS_DEFAULT_REGION") or os.getenv("AWS_REGION", "us-east-1")
AWS_ACCOUNT_ID = os.getenv("AWS_ACCOUNT_ID", "")
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "tc-alfabetizacao")

if AWS_ACCOUNT_ID and AWS_ACCOUNT_ID not in S3_BUCKET_NAME:
    FULL_BUCKET_NAME = f"{S3_BUCKET_NAME}-{AWS_ACCOUNT_ID}-{AWS_REGION}"
else:
    FULL_BUCKET_NAME = S3_BUCKET_NAME

COST_PER_DPU_HOUR = float(
    os.getenv("GLUE_COST_PER_DPU_HOUR_USD", "0.44")
)  # Custo médio da AWS por DPU-Hora no AWS Glue
S3_STORAGE_COST_USD_PER_GB = float(
    os.getenv("FINOPS_S3_STORAGE_COST_USD_PER_GB", "0.023")
)

glue_client = boto3.client("glue", region_name=AWS_REGION)
s3_client = boto3.client("s3", region_name=AWS_REGION)

JOBS = [
    "01_bronze_ingestion",
    "02_silver_processing",
    "03_gold_aggregation",
    "04_events_processor",
]


def _fetch_latest_bronze_finops_usd():
    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        manifests = [
            item
            for page in paginator.paginate(
                Bucket=FULL_BUCKET_NAME, Prefix="auditoria/bronze/ingestion_date="
            )
            for item in page.get("Contents", [])
            if item.get("Key", "").endswith("/manifest.json")
        ]
        if not manifests:
            return 0.0
        latest = max(manifests, key=lambda item: item["LastModified"])
        response = s3_client.get_object(Bucket=FULL_BUCKET_NAME, Key=latest["Key"])
        manifest = json.loads(response["Body"].read().decode("utf-8"))
        finops = manifest.get("finops_summary", {})
        return float(finops.get("total_finops_bronze_cost_usd", 0.0))
    except Exception as error:
        print(f" Aviso ao ler FinOps Bronze do S3: {error}")
        return 0.0


def _fetch_s3_storage_metrics():
    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        total_bytes = sum(
            item.get("Size", 0)
            for page in paginator.paginate(Bucket=FULL_BUCKET_NAME)
            for item in page.get("Contents", [])
        )
        total_gb = total_bytes / (1024.0**3)
        monthly_cost_usd = total_gb * S3_STORAGE_COST_USD_PER_GB
        return total_gb, monthly_cost_usd
    except Exception as error:
        print(f" Aviso ao calcular armazenamento S3: {error}")
        return 0.0, 0.0


def fetch_job_metrics():
    print("=" * 60)
    print("Métricas de execução do AWS Glue e FinOps Multi-Cloud")
    print("=" * 60)

    total_glue_cost_usd = 0.0

    for job_name in JOBS:
        try:
            runs = glue_client.get_job_runs(JobName=job_name, MaxResults=1)["JobRuns"]
            if not runs:
                print(f" Nenhuma execução encontrada para {job_name}")
                continue

            last_run = runs[0]
            status = last_run["JobRunState"]
            execution_time_sec = last_run.get("ExecutionTime", 0)
            dpu_seconds = last_run.get("DPUSeconds", 0)

            # Cálculo do custo de execução
            dpu_hours = (
                dpu_seconds / 3600.0
                if dpu_seconds
                else (execution_time_sec / 3600.0) * 2.0
            )
            cost_usd = dpu_hours * float(COST_PER_DPU_HOUR)
            total_glue_cost_usd += cost_usd

            print(f" Job: {job_name}")
            print(f"   ├─ Status: {status}")
            print(f"   ├─ Duração: {execution_time_sec} segundos")
            print(f"   ├─ DPU-Horas Medidas: {dpu_hours:.4f} DPU-h")
            print(f"   └─ Custo Estimado: ${cost_usd:.4f} USD")
            print("-" * 60)
        except Exception as e:
            print(f" Falha ao buscar métricas do Job {job_name}: {str(e)}")

    bronze_gcp_cost_usd = _fetch_latest_bronze_finops_usd()
    storage_gb, storage_monthly_usd = _fetch_s3_storage_metrics()
    total_cycle_cost_usd = total_glue_cost_usd + bronze_gcp_cost_usd

    print(f" Custo Computacional AWS Glue (Jobs): ${total_glue_cost_usd:.6f} USD")
    print(f" Custo GCP BigQuery Scan + Egress   : ${bronze_gcp_cost_usd:.6f} USD")
    print(
        f" Armazenamento S3 ({FULL_BUCKET_NAME}): {storage_gb:.4f} GB "
        f"(~${storage_monthly_usd:.4f} USD/mês)"
    )
    print(
        f"\n CUSTO TOTAL ESTIMADO DA PIPELINE (CICLO): ${total_cycle_cost_usd:.6f} USD"
    )
    print("=" * 60)


if __name__ == "__main__":
    fetch_job_metrics()
