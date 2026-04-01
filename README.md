# Anti-Fraud Real-Time ELT Pipeline POC

**Role:** Senior Data Engineer — McGregor Boyall (Anti-Fraud / Financial Crime)
**Stack:** Python · PySpark · AWS (S3, Lambda, Glue) · Great Expectations · Terraform · Azure DevOps

---

## Architecture

```
Transaction Sources (REST API + S3 Events)
          │
          ▼  ELT Pipeline Layer
  ┌─────────────────────────────────────┐
  │  pipeline/elt_pipeline.py           │
  │  - TransactionExtractor             │  API/S3 ingestion with watermark
  │  - FraudSignalTransformer           │  PySpark-style enrichment logic
  │  - PresentationLoader               │  Write to analytical store
  └─────────────────────────────────────┘
          │
          ▼  Data Quality Gate (Great Expectations)
  ┌─────────────────────────────────────┐
  │  quality/fraud_expectations.py      │
  │  - FraudDataQualityGate             │  Custom expectations for fraud signals
  │  - TransactionVelocityExpectation   │  Statistical anomaly detection
  └─────────────────────────────────────┘
          │
          ▼
  Analytical Store / Fraud Detection Models
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Ingestion | Python (REST API, S3 event-driven) |
| Transformation | PySpark (DataFrame API patterns) |
| Data quality | Great Expectations (custom expectations) |
| Infrastructure | Terraform (AWS: S3, Lambda, IAM, CloudWatch) |
| CI/CD | Azure DevOps YAML pipelines |

---

## Project Structure

```
mcgregor-boyall-antifraud-pipeline-poc/
├── pipeline/
│   └── elt_pipeline.py          # ELT: extract, fraud signal transform, load
├── quality/
│   └── fraud_expectations.py    # Great Expectations fraud quality gate
├── tests/
│   ├── test_elt_pipeline.py
│   └── test_fraud_expectations.py
├── azure-pipelines.yml          # CI/CD: test + GE checkpoint + deploy
└── requirements.txt
```

---

## Key Capabilities Demonstrated

1. **Real-time ELT pipeline** — watermark-based incremental extraction + PySpark transform patterns
2. **Custom Great Expectations** — fraud-specific data quality (velocity limits, referential integrity, null checks)
3. **Fraud signal enrichment** — transaction velocity scoring, anomaly flagging, deduplication
4. **Production-grade test coverage** — pytest with parameterized fraud scenarios
5. **CI/CD integration** — GE checkpoint runs block deployments on quality regression
