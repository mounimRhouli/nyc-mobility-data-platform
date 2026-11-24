from datetime import date
from types import SimpleNamespace
from src.pipeline.schedule import lagged_month, run_vehicles


def test_lagged_month_crosses_year_boundary():
    assert lagged_month(date(2026, 1, 15), 2) == (2025, 11)


def test_retries_and_reports_only_failed_vehicles():
    calls = []
    def run(command, check):
        calls.append(command[-1])
        return SimpleNamespace(returncode=1 if command[-1] == 'yellow' else 0)
    failures = run_vehicles(2025, 1, ['yellow', 'green'], retries=1, runner=run)
    assert calls == ['yellow', 'yellow', 'green']
    assert failures == ['yellow']
