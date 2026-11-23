from src.dashboard.quality import summarize_run


def test_audit_summary_calculates_rate_from_matching_counts():
    result = summarize_run({'pipeline_name': 'silver', 'status': 'SUCCESS',
                            'output_summary': {'records_read_from_bronze': 100,
                                               'records_quarantined': 5}})
    assert result['quarantine_rate'] == 0.05
    assert result['error_count'] == 0


def test_audit_summary_preserves_missing_measurements():
    result = summarize_run({'output_summary': {'records_quarantined': 1}})
    assert result['records_read'] is None
    assert result['quarantine_rate'] is None
