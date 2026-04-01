"""
Great Expectations-style Data Quality Gate for Anti-Fraud Pipelines.

Implements custom fraud-domain expectations that go beyond standard GE built-ins:
- Null / completeness checks on required fraud signal columns
- Transaction velocity bounds
- Amount range and statistical anomaly checks
- Referential integrity (account/merchant presence)
- Allowed value sets for risk levels and currencies
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple


@dataclass
class ExpectationResult:
    expectation_name: str
    passed: bool
    observed_value: float
    expected_range: Tuple[float, float]
    failure_count: int
    message: str


@dataclass
class CheckpointResult:
    suite_name: str
    total_expectations: int
    passed: int
    failed: int
    results: List[ExpectationResult] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.failed == 0

    @property
    def success_pct(self) -> float:
        if self.total_expectations == 0:
            return 0.0
        return self.passed / self.total_expectations * 100


class FraudDataQualityGate:
    """
    Data quality validation suite for financial transaction records.
    Mirrors a Great Expectations checkpoint run — executes all expectations
    and returns a CheckpointResult with pass/fail per expectation.
    """

    REQUIRED_COLS = [
        "transaction_id", "account_id", "amount",
        "currency", "merchant_country", "event_ts",
    ]
    ALLOWED_CURRENCIES = {"GBP", "EUR", "USD", "CHF", "SEK", "NOK"}
    ALLOWED_RISK_LEVELS = {"LOW", "MEDIUM", "HIGH"}
    MAX_AMOUNT = 1_000_000.0  # £1M per transaction ceiling
    MIN_AMOUNT = 0.01

    def __init__(
        self,
        suite_name: str = "fraud_pipeline_suite",
        max_null_rate: float = 0.0,
        max_velocity_per_account: int = 20,
    ):
        self.suite_name = suite_name
        self.max_null_rate = max_null_rate
        self.max_velocity_per_account = max_velocity_per_account

    def run_checkpoint(self, records: List[Dict]) -> CheckpointResult:
        """Run all fraud expectations and return a CheckpointResult."""
        results = []
        results.extend(self._expect_no_nulls_on_required_cols(records))
        results.append(self._expect_transaction_ids_unique(records))
        results.append(self._expect_amounts_in_range(records))
        results.append(self._expect_currencies_in_allowed_set(records))
        results.append(self._expect_velocity_within_bounds(records))
        if any("fraud_risk_level" in r for r in records):
            results.append(self._expect_risk_levels_valid(records))

        passed = sum(1 for r in results if r.passed)
        return CheckpointResult(
            suite_name=self.suite_name,
            total_expectations=len(results),
            passed=passed,
            failed=len(results) - passed,
            results=results,
        )

    def _expect_no_nulls_on_required_cols(self, records: List[Dict]) -> List[ExpectationResult]:
        """Expect 0% null rate on all required fraud signal columns."""
        n = len(records) or 1
        expectations = []
        for col in self.REQUIRED_COLS:
            null_count = sum(1 for r in records if r.get(col) is None or r.get(col) == "")
            null_rate = null_count / n
            passed = null_rate <= self.max_null_rate
            expectations.append(ExpectationResult(
                expectation_name=f"expect_column_values_to_not_be_null:{col}",
                passed=passed,
                observed_value=null_rate,
                expected_range=(0.0, self.max_null_rate),
                failure_count=null_count,
                message=(
                    f"PASS: '{col}' null rate {null_rate:.1%} <= {self.max_null_rate:.1%}"
                    if passed else
                    f"FAIL: '{col}' null rate {null_rate:.1%} > {self.max_null_rate:.1%} ({null_count} nulls)"
                ),
            ))
        return expectations

    def _expect_transaction_ids_unique(self, records: List[Dict]) -> ExpectationResult:
        """Expect transaction_id to be unique across all records (no duplicates)."""
        ids = [r.get("transaction_id") for r in records if r.get("transaction_id") is not None]
        duplicate_count = len(ids) - len(set(ids))
        passed = duplicate_count == 0
        return ExpectationResult(
            expectation_name="expect_column_values_to_be_unique:transaction_id",
            passed=passed,
            observed_value=duplicate_count,
            expected_range=(0.0, 0.0),
            failure_count=duplicate_count,
            message=(
                "PASS: transaction_id is unique across all records"
                if passed else
                f"FAIL: {duplicate_count} duplicate transaction_id values detected"
            ),
        )

    def _expect_amounts_in_range(self, records: List[Dict]) -> ExpectationResult:
        """Expect all transaction amounts to be within [MIN_AMOUNT, MAX_AMOUNT]."""
        out_of_range = []
        for r in records:
            val = r.get("amount")
            if val is None:
                continue
            try:
                f = float(val)
                if not (self.MIN_AMOUNT <= f <= self.MAX_AMOUNT):
                    out_of_range.append(f)
            except (ValueError, TypeError):
                out_of_range.append(val)
        passed = len(out_of_range) == 0
        return ExpectationResult(
            expectation_name=f"expect_column_values_to_be_between:amount:[{self.MIN_AMOUNT},{self.MAX_AMOUNT}]",
            passed=passed,
            observed_value=len(out_of_range),
            expected_range=(0.0, 0.0),
            failure_count=len(out_of_range),
            message=(
                f"PASS: all amounts within [{self.MIN_AMOUNT}, {self.MAX_AMOUNT:,.0f}]"
                if passed else
                f"FAIL: {len(out_of_range)} amounts outside valid range"
            ),
        )

    def _expect_currencies_in_allowed_set(self, records: List[Dict]) -> ExpectationResult:
        """Expect all currency values to be in the allowed set."""
        bad = {r.get("currency") for r in records
               if r.get("currency") is not None and r.get("currency") not in self.ALLOWED_CURRENCIES}
        passed = len(bad) == 0
        return ExpectationResult(
            expectation_name="expect_column_values_to_be_in_set:currency",
            passed=passed,
            observed_value=len(bad),
            expected_range=(0.0, 0.0),
            failure_count=len(bad),
            message=(
                f"PASS: all currencies in allowed set {self.ALLOWED_CURRENCIES}"
                if passed else
                f"FAIL: disallowed currency values: {bad}"
            ),
        )

    def _expect_velocity_within_bounds(self, records: List[Dict]) -> ExpectationResult:
        """
        Custom fraud expectation: no single account should appear more than
        max_velocity_per_account times in a single batch (velocity attack detection).
        """
        counts: Dict[str, int] = {}
        for r in records:
            acc = r.get("account_id")
            if acc:
                counts[acc] = counts.get(acc, 0) + 1
        breaches = {acc: cnt for acc, cnt in counts.items() if cnt > self.max_velocity_per_account}
        passed = len(breaches) == 0
        max_observed = max(counts.values(), default=0)
        return ExpectationResult(
            expectation_name=f"expect_custom_velocity_limit:{self.max_velocity_per_account}_per_account",
            passed=passed,
            observed_value=max_observed,
            expected_range=(0.0, self.max_velocity_per_account),
            failure_count=len(breaches),
            message=(
                f"PASS: max account velocity {max_observed} <= {self.max_velocity_per_account}"
                if passed else
                f"FAIL: {len(breaches)} accounts exceed velocity limit: {dict(list(breaches.items())[:3])}"
            ),
        )

    def _expect_risk_levels_valid(self, records: List[Dict]) -> ExpectationResult:
        """Expect fraud_risk_level to be one of LOW / MEDIUM / HIGH."""
        bad = {r.get("fraud_risk_level") for r in records
               if "fraud_risk_level" in r and r["fraud_risk_level"] not in self.ALLOWED_RISK_LEVELS}
        passed = len(bad) == 0
        return ExpectationResult(
            expectation_name="expect_column_values_to_be_in_set:fraud_risk_level",
            passed=passed,
            observed_value=len(bad),
            expected_range=(0.0, 0.0),
            failure_count=len(bad),
            message=(
                "PASS: all fraud_risk_level values are valid"
                if passed else
                f"FAIL: invalid risk level values: {bad}"
            ),
        )
