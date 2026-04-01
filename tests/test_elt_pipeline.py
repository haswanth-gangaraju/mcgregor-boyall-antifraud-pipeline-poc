"""Tests for ELT pipeline — extraction, fraud signal transformation, and loading."""

import sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).parent.parent))
from pipeline.elt_pipeline import (
    TransactionExtractor,
    FraudSignalTransformer,
    PresentationLoader,
    _is_round_amount,
)

RAW_TRANSACTIONS = [
    {"transaction_id": "T001", "account_id": "A001", "amount": 1000.0, "currency": "GBP",
     "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z"},
    {"transaction_id": "T002", "account_id": "A002", "amount": 250.50, "currency": "EUR",
     "merchant_country": "DE", "event_ts": "2024-01-10T10:05:00Z"},
    {"transaction_id": "T003", "account_id": "A001", "amount": 500.0, "currency": "GBP",
     "merchant_country": "XX", "event_ts": "2024-01-10T10:10:00Z"},
    {"transaction_id": "T001", "account_id": "A001", "amount": 1000.0, "currency": "GBP",
     "merchant_country": "GB", "event_ts": "2024-01-10T10:15:00Z"},  # duplicate
]


# --- Extractor ---

def test_extract_full_load_on_no_watermark():
    ext = TransactionExtractor("api_source")
    result = ext.extract(RAW_TRANSACTIONS, watermark=None)
    assert result.rows_extracted == 4
    assert result.watermark is not None

def test_extract_incremental_filters_older_records():
    ext = TransactionExtractor("api_source")
    result = ext.extract(RAW_TRANSACTIONS, watermark="2024-01-10T10:05:00Z")
    ids = [r["transaction_id"] for r in result.records]
    assert "T001" not in ids or all(r["event_ts"] > "2024-01-10T10:05:00Z" for r in result.records if r["transaction_id"] == "T001")
    assert result.rows_extracted == 2  # T001 (10:15) and T003 (10:10)

def test_extract_updates_watermark():
    ext = TransactionExtractor("api_source")
    result = ext.extract(RAW_TRANSACTIONS, watermark="2024-01-09T00:00:00Z")
    assert result.watermark == "2024-01-10T10:15:00Z"

def test_extract_empty_input():
    ext = TransactionExtractor("api_source")
    result = ext.extract([], watermark=None)
    assert result.rows_extracted == 0


# --- Transformer ---

def test_transformer_deduplicates_by_transaction_id():
    t = FraudSignalTransformer()
    result = t.transform(RAW_TRANSACTIONS)
    ids = [r["transaction_id"] for r in result.records]
    assert ids.count("T001") == 1
    assert result.deduped == 1

def test_transformer_flags_high_velocity():
    # A001 appears twice — meets velocity threshold of 2
    records = [
        {"transaction_id": f"T{i:03d}", "account_id": "A001", "amount": 100.0,
         "currency": "GBP", "merchant_country": "GB", "event_ts": f"2024-01-10T10:{i:02d}:00Z"}
        for i in range(1, 8)  # 7 transactions from A001
    ]
    t = FraudSignalTransformer(velocity_threshold=5)
    result = t.transform(records)
    for r in result.records:
        assert r["is_high_velocity"] is True

def test_transformer_flags_suspicious_country():
    records = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 100.0,
         "currency": "GBP", "merchant_country": "XX", "event_ts": "2024-01-10T10:00:00Z"},
    ]
    t = FraudSignalTransformer()
    result = t.transform(records)
    assert result.records[0]["is_suspicious_country"] is True

def test_transformer_flags_round_amount():
    records = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 500.0,
         "currency": "GBP", "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z"},
    ]
    t = FraudSignalTransformer()
    result = t.transform(records)
    assert result.records[0]["is_round_amount"] is True

def test_transformer_assigns_high_risk_level():
    # Round amount + suspicious country = 2 signals → HIGH
    records = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 200.0,
         "currency": "GBP", "merchant_country": "XX", "event_ts": "2024-01-10T10:00:00Z"},
    ]
    t = FraudSignalTransformer()
    result = t.transform(records)
    assert result.records[0]["fraud_risk_level"] == "HIGH"
    assert result.flags_raised == 1

def test_transformer_assigns_low_risk_for_clean_records():
    records = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 123.45,
         "currency": "GBP", "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z"},
    ]
    t = FraudSignalTransformer()
    result = t.transform(records)
    assert result.records[0]["fraud_risk_level"] == "LOW"

def test_transformer_empty_input():
    t = FraudSignalTransformer()
    result = t.transform([])
    assert result.records == [] and result.rows_in == 0


# --- Loader ---

def test_loader_writes_valid_records():
    enriched = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 100.0,
         "event_ts": "2024-01-10T10:00:00Z", "fraud_risk_level": "LOW", "velocity_score": 1},
    ]
    loader = PresentationLoader("test_store")
    result = loader.load(enriched)
    assert result.rows_written == 1 and result.rows_rejected == 0

def test_loader_rejects_records_missing_required_cols():
    bad = [{"transaction_id": "T001", "amount": 100.0}]  # missing account_id, event_ts, etc.
    loader = PresentationLoader("test_store")
    result = loader.load(bad)
    assert result.rows_rejected == 1 and result.rows_written == 0

def test_loader_high_risk_records_retrievable():
    enriched = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 100.0,
         "event_ts": "2024-01-10T10:00:00Z", "fraud_risk_level": "HIGH", "velocity_score": 6},
        {"transaction_id": "T002", "account_id": "A002", "amount": 50.0,
         "event_ts": "2024-01-10T10:01:00Z", "fraud_risk_level": "LOW", "velocity_score": 1},
    ]
    loader = PresentationLoader()
    loader.load(enriched)
    high = loader.high_risk_records()
    assert len(high) == 1 and high[0]["transaction_id"] == "T001"


# --- Utility ---

def test_is_round_amount_detects_round_numbers():
    assert _is_round_amount(500.0) is True
    assert _is_round_amount(100) is True
    assert _is_round_amount(1000.0) is True

def test_is_round_amount_non_round():
    assert _is_round_amount(123.45) is False
    assert _is_round_amount(99.99) is False
    assert _is_round_amount(50.0) is False  # 50 is not multiple of 100
