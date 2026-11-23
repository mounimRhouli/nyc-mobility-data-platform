"""Normalize pipeline audit records for the quality dashboard."""


def summarize_run(run):
    """Extract counts from an audit record without inventing missing measurements."""
    summary = run.get('output_summary') or {}
    incoming = summary.get('records_read_from_bronze')
    rejected = summary.get('records_quarantined')
    rate = None
    if isinstance(incoming, (int, float)) and isinstance(rejected, (int, float)) and incoming > 0:
        rate = rejected / incoming
    return {
        'execution_id': run.get('execution_id'),
        'pipeline': run.get('pipeline_name'),
        'status': run.get('status'),
        'started': run.get('start_time'),
        'duration_seconds': run.get('duration_seconds'),
        'records_read': incoming,
        'records_quarantined': rejected,
        'quarantine_rate': rate,
        'error_count': len(run.get('errors') or []),
    }
