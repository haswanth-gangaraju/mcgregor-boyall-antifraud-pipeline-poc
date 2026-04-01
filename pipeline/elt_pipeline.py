"""
ELT Pipeline — Anti-Fraud / Financial Crime Data Engineering.

Implements the full pipeline lifecycle:
1. TransactionExtractor: watermark-based incremental ingestion from REST API / S3 events
2. FraudSignalTransformer: PySpark-style enrichment (velocity scoring, deduplication, flagging)
3. PresentationLoader: write enriched records to analytical store with schema enforcement
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


@dataclass
class ExtractionResult:
    records: List[Dict]
    watermark: Optional[str]
    source: str
    rows_extracted: int
    rows_skipped: int = 0


@dataclass
class TransformResult:
    records: List[Dict]
    rows_in: int
    rows_out: int
    flags_raised: int
    deduped: int
    enrichment_cols: List[str]


@dataclass
class LoadResult:
    rows_written: int
    rows_rejected: int
    target: str
    rejection_reasons: List[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# 1. Extractor — watermark-based incremental load
# ---------------------------------------------------------------------------

class TransactionExtractor:
    """
    Incremental extractor for financial transaction events.
    Mirrors AWS Lambda event ingestion: processes records newer than watermark,
    tracks max timestamp for next run.
    """

    def __init__(self, source_name: str, watermark_col: str = "event_ts"):
        self.source_name = source_name
        self.watermark_col = watermark_col

    def extract(
        self,
        raw_records: List[Dict],
        watermark: Optional[str] = None,
    ) -> ExtractionResult:
        """
        Filter raw_records to those newer than watermark.
        On first run (watermark=None), returns all records.
        """
        if watermark is None:
            valid = [r for r in raw_records if r.get(self.watermark_col) is not None]
            new_wm = max((str(r[self.watermark_col]) for r in valid), default=None)
            return ExtractionResult(
                records=valid,
                watermark=new_wm,
                source=self.source_name,
                rows_extracted=len(valid),
                rows_skipped=len(raw_records) - len(valid),
            )

        incremental = [
            r for r in raw_records
            if r.get(self.watermark_col) is not None
            and str(r[self.watermark_col]) > watermark
        ]
        all_ts = [str(r[self.watermark_col]) for r in raw_records if r.get(self.watermark_col)]
        new_wm = max(all_ts) if all_ts else watermark

        return ExtractionResult(
            records=incremental,
            watermark=new_wm,
            source=self.source_name,
            rows_extracted=len(incremental),
            rows_skipped=len(raw_records) - len(incremental),
        )


# ---------------------------------------------------------------------------
# 2. Transformer — fraud signal enrichment
# ---------------------------------------------------------------------------

SUSPICIOUS_COUNTRIES = {"XX", "ZZ", "HIGH_RISK"}
HIGH_VELOCITY_THRESHOLD = 5  # transactions per account per hour


class FraudSignalTransformer:
    """
    Enriches transaction records with fraud signals:
    - velocity_score: how many transactions this account has in the batch
    - is_high_velocity: True if account exceeds velocity threshold
    - is_suspicious_country: True if merchant_country in watchlist
    - is_round_amount: True if amount is a round number (common fraud pattern)
    - fraud_risk_level: LOW / MEDIUM / HIGH based on combined signals
    Deduplicates on transaction_id keeping highest event_ts.
    """

    def __init__(self, velocity_threshold: int = HIGH_VELOCITY_THRESHOLD):
        self.velocity_threshold = velocity_threshold

    def transform(self, records: List[Dict]) -> TransformResult:
        rows_in = len(records)
        if not records:
            return TransformResult([], 0, 0, 0, 0, [])

        # Step 1: Deduplication by transaction_id (keep latest event_ts)
        dedup_map: Dict[str, Dict] = {}
        for r in records:
            tid = r.get("transaction_id")
            if tid is None:
                continue
            existing = dedup_map.get(tid)
            if existing is None or str(r.get("event_ts", "")) > str(existing.get("event_ts", "")):
                dedup_map[tid] = r
        deduped_count = rows_in - len(dedup_map)
        deduped_records = list(dedup_map.values())

        # Step 2: Velocity scoring — count per account
        account_counts: Dict[str, int] = {}
        for r in deduped_records:
            acc = r.get("account_id", "")
            account_counts[acc] = account_counts.get(acc, 0) + 1

        # Step 3: Enrich each record
        enriched = []
        flags_raised = 0
        for r in deduped_records:
            acc = r.get("account_id", "")
            velocity = account_counts.get(acc, 0)
            country = r.get("merchant_country", "")
            amount = r.get("amount", 0)

            is_high_vel = velocity >= self.velocity_threshold
            is_suspicious = country in SUSPICIOUS_COUNTRIES
            is_round = _is_round_amount(amount)

            signal_count = sum([is_high_vel, is_suspicious, is_round])
            risk_level = "LOW" if signal_count == 0 else "MEDIUM" if signal_count == 1 else "HIGH"

            if risk_level in ("MEDIUM", "HIGH"):
                flags_raised += 1

            enriched.append({
                **r,
                "velocity_score": velocity,
                "is_high_velocity": is_high_vel,
                "is_suspicious_country": is_suspicious,
                "is_round_amount": is_round,
                "fraud_risk_level": risk_level,
            })

        enrichment_cols = [
            "velocity_score", "is_high_velocity",
            "is_suspicious_country", "is_round_amount", "fraud_risk_level",
        ]
        return TransformResult(
            records=enriched,
            rows_in=rows_in,
            rows_out=len(enriched),
            flags_raised=flags_raised,
            deduped=deduped_count,
            enrichment_cols=enrichment_cols,
        )


def _is_round_amount(amount) -> bool:
    """Round amounts (e.g. 100.00, 500.00) are a common fraud indicator."""
    try:
        f = float(amount)
        return f > 0 and f == int(f) and int(f) % 100 == 0
    except (ValueError, TypeError):
        return False


# ---------------------------------------------------------------------------
# 3. Loader — schema enforcement and write
# ---------------------------------------------------------------------------

REQUIRED_OUTPUT_COLS = {
    "transaction_id", "account_id", "amount", "event_ts",
    "fraud_risk_level", "velocity_score",
}


class PresentationLoader:
    """
    Writes enriched transaction records to the analytical/presentation layer.
    Enforces output schema — rejects records missing required columns.
    Mirrors a Databricks Delta Lake write or AWS Glue catalogue write.
    """

    def __init__(self, target: str = "analytical_store"):
        self.target = target
        self._written: List[Dict] = []

    def load(self, records: List[Dict]) -> LoadResult:
        accepted = []
        rejected = []
        rejection_reasons = []

        for r in records:
            missing = REQUIRED_OUTPUT_COLS - set(r.keys())
            if missing:
                rejected.append(r)
                rejection_reasons.append(f"Missing columns: {sorted(missing)}")
            else:
                accepted.append(r)

        self._written.extend(accepted)
        return LoadResult(
            rows_written=len(accepted),
            rows_rejected=len(rejected),
            target=self.target,
            rejection_reasons=list(set(rejection_reasons)),
        )

    @property
    def store(self) -> List[Dict]:
        return list(self._written)

    def high_risk_records(self) -> List[Dict]:
        return [r for r in self._written if r.get("fraud_risk_level") == "HIGH"]
