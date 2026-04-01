"""Tests for FraudDataQualityGate — Great Expectations-style fraud checkpoint."""

import sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).parent.parent))
from quality.fraud_expectations import FraudDataQualityGate

CLEAN_RECORDS = [
    {"transaction_id": "T001", "account_id": "A001", "amount": 123.45,
     "currency": "GBP", "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z"},
    {"transaction_id": "T002", "account_id": "A002", "amount": 250.00,
     "currency": "EUR", "merchant_country": "DE", "event_ts": "2024-01-10T10:01:00Z"},
]


def test_clean_records_pass_all_expectations():
    gate = FraudDataQualityGate()
    result = gate.run_checkpoint(CLEAN_RECORDS)
    assert result.success is True
    assert result.failed == 0


def test_null_transaction_id_fails():
    records = [
        {"transaction_id": None, "account_id": "A001", "amount": 100.0,
         "currency": "GBP", "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z"},
    ]
    gate = FraudDataQualityGate(max_null_rate=0.0)
    result = gate.run_checkpoint(records)
    assert result.success is False
    failed_names = [r.expectation_name for r in result.results if not r.passed]
    assert any("transaction_id" in n for n in failed_names)


def test_duplicate_transaction_ids_fail():
    dupes = CLEAN_RECORDS + [CLEAN_RECORDS[0]]  # same T001 again
    gate = FraudDataQualityGate()
    result = gate.run_checkpoint(dupes)
    assert result.success is False
    failed = [r for r in result.results if not r.passed and "unique" in r.expectation_name]
    assert len(failed) == 1


def test_amount_out_of_range_fails():
    records = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 2_000_000.0,
         "currency": "GBP", "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z"},
    ]
    gate = FraudDataQualityGate()
    result = gate.run_checkpoint(records)
    assert result.success is False
    failed = [r for r in result.results if not r.passed and "amount" in r.expectation_name]
    assert len(failed) == 1


def test_disallowed_currency_fails():
    records = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 100.0,
         "currency": "XYZ", "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z"},
    ]
    gate = FraudDataQualityGate()
    result = gate.run_checkpoint(records)
    assert result.success is False
    failed = [r for r in result.results if not r.passed and "currency" in r.expectation_name]
    assert len(failed) == 1


def test_velocity_breach_fails():
    # 25 transactions from the same account in one batch
    records = [
        {"transaction_id": f"T{i:03d}", "account_id": "A001", "amount": 50.0,
         "currency": "GBP", "merchant_country": "GB", "event_ts": f"2024-01-10T10:{i:02d}:00Z"}
        for i in range(25)
    ]
    gate = FraudDataQualityGate(max_velocity_per_account=20)
    result = gate.run_checkpoint(records)
    assert result.success is False
    failed = [r for r in result.results if not r.passed and "velocity" in r.expectation_name]
    assert len(failed) == 1


def test_invalid_risk_level_fails():
    records = [
        {"transaction_id": "T001", "account_id": "A001", "amount": 100.0,
         "currency": "GBP", "merchant_country": "GB", "event_ts": "2024-01-10T10:00:00Z",
         "fraud_risk_level": "CRITICAL"},  # not in allowed set
    ]
    gate = FraudDataQualityGate()
    result = gate.run_checkpoint(records)
    assert result.success is False


def test_checkpoint_result_success_pct():
    gate = FraudDataQualityGate()
    result = gate.run_checkpoint(CLEAN_RECORDS)
    assert result.success_pct == 100.0


def test_empty_records_returns_checkpoint_result():
    gate = FraudDataQualityGate()
    result = gate.run_checkpoint([])
    # Empty dataset: null checks pass (no nulls), uniqueness passes (no IDs), velocity passes
    assert isinstance(result.success, bool)
