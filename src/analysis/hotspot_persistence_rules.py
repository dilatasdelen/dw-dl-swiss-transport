"""Pure-Python reference for RQ4 rules; no AWS writes or Glue dependencies.

Input records are ONE group's weekly aggregates, not raw prediction snapshots.
Call separately per source/status/event type/stop/versioned route/local bucket.
Synthetic checks verify the definition, not real-data coverage or adequacy.
"""

from dataclasses import dataclass
from datetime import date, timedelta


RULE_VERSION = "hotspot-persistence-v2-weekly-draft"


@dataclass(frozen=True)
class Rules:
    # Retain event severity; adjust the count screen using measured frequency coverage.
    # These are project analysis choices, not externally mandated standards.
    severe_delay_seconds: int = 180
    minimum_observations_per_period: int = 10
    severe_period_rate: float = 0.20
    minimum_valid_periods: int = 5
    minimum_valid_period_share: float = 0.50
    minimum_severe_period_share: float = 0.50


def evaluate(periods, eligible_dates, rules=Rules()):
    """Evaluate one fixed group against its explicitly eligible week starts.

    A period record has date (Monday week start), usable_observations, severe_observations.
    Eligible dates must come from approved manifest/source/bucket eligibility;
    they must not be inferred just from dates that happened to have records.
    For weather-specific evaluation, pass records restricted to that weather
    class, retaining the same eligible dates. Counts below the minimum stay
    sparse. Missing days never silently become zero-delay successful days.
    """
    dates = list(eligible_dates)
    if len(set(dates)) != len(dates) or not dates:
        raise ValueError("Provide unique, nonempty eligible dates")
    if any(date.fromisoformat(day).weekday() != 0 for day in dates):
        raise ValueError("Eligible periods must be Monday week starts")
    by_date = {}
    for period in periods:
        day = period["date"]
        n, severe = period["usable_observations"], period["severe_observations"]
        if day not in dates or day in by_date:
            raise ValueError("Unexpected or duplicate period date")
        if type(n) is not int or type(severe) is not int or not 0 <= severe <= n:
            raise ValueError("Observation counts must be nonnegative integers; severe <= usable")
        by_date[day] = period

    # Each date has equal weight in persistence. A busy date cannot overwhelm
    # several reliable dates merely by contributing more stop-event rows.
    valid = [p for p in periods if p["usable_observations"] >= rules.minimum_observations_per_period]
    above = [p for p in valid if p["severe_observations"] / p["usable_observations"]
             >= rules.severe_period_rate]
    coverage = len(valid) / len(dates)
    enough = (len(valid) >= rules.minimum_valid_periods
              and coverage >= rules.minimum_valid_period_share)
    share = len(above) / len(valid) if valid else None
    return {
        "rule_version": RULE_VERSION,
        "eligible_periods": len(dates),
        "observed_periods": len(by_date),
        "missing_periods": len(dates) - len(by_date),
        "valid_periods": len(valid),
        "sparse_observed_periods": len(periods) - len(valid),
        "periods_above_threshold": len(above),
        "valid_period_share": coverage,
        "severe_period_share": share,
        "usable_observations": sum(p["usable_observations"] for p in periods),
        "severe_observations": sum(p["severe_observations"] for p in periods),
        "eligible_date_start": min(dates),
        "eligible_date_end": max(dates),
        "observed_dates": sorted(by_date),
        "valid_dates": sorted(p["date"] for p in valid),
        "sparse_comparison": not enough,
        # Null distinguishes insufficient evidence from a tested non-hotspot.
        "persistent_hotspot": (share >= rules.minimum_severe_period_share) if enough else None,
    }


def check_examples():
    """Boundary and scenario checks requested by the task's acceptance criteria."""
    dates = [(date(2026, 1, 5) + timedelta(weeks=n)).isoformat() for n in range(10)]

    def record(day, severe=0, n=10):
        return {"date": day, "usable_observations": n, "severe_observations": severe}

    isolated = evaluate([record(day, 10 if i == 0 else 0) for i, day in enumerate(dates)], dates)
    assert isolated["periods_above_threshold"] == 1
    assert isolated["persistent_hotspot"] is False

    # Exactly 20% severe on exactly 50% of valid dates meets both boundaries.
    recurring = evaluate([record(day, 2 if i < 5 else 0) for i, day in enumerate(dates)], dates)
    assert recurring["persistent_hotspot"] is True
    sparse = evaluate([record(day, 2) for day in dates[:4]], dates)
    assert sparse["persistent_hotspot"] is None and sparse["missing_periods"] == 6
    under_count = evaluate([record(day, 9, 9) for day in dates], dates)
    assert under_count["valid_periods"] == 0 and under_count["sparse_comparison"]
    empty = evaluate([], dates)
    assert empty["severe_period_share"] is None and empty["persistent_hotspot"] is None

    # Five valid dates alone are insufficient over a much larger eligible span.
    longer = [(date(2026, 1, 5) + timedelta(weeks=n)).isoformat() for n in range(20)]
    poor_coverage = evaluate([record(day, 10) for day in longer[:5]], longer)
    assert poor_coverage["persistent_hotspot"] is None
    return {"single_disruption": isolated, "recurring": recurring,
            "sparse": sparse, "under_count": under_count,
            "no_observations": empty, "poor_date_coverage": poor_coverage}


if __name__ == "__main__":
    import json
    print(json.dumps({"status": "passed", "examples": check_examples()}, indent=2))
