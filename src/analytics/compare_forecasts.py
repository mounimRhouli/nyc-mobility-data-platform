"""Compare SARIMA and a weekly seasonal-naive forecast on one fixed holdout."""
from datetime import datetime, timedelta
from math import isfinite
from statistics import mean


def compare_forecasts(observations, test_start, fit_predict=None):
    """Fit only before the cutoff; forecast the complete holdout without leakage."""
    values = {}
    for timestamp, count in observations:
        if not isinstance(timestamp, datetime) or timestamp.minute or timestamp.second or timestamp.microsecond:
            raise ValueError('timestamps must be hourly datetime values')
        count = float(count)
        if not isfinite(count) or count < 0 or timestamp in values:
            raise ValueError('counts must be nonnegative and timestamps unique')
        values[timestamp] = count
    ordered = sorted(values)
    if any(b - a != timedelta(hours=1) for a, b in zip(ordered, ordered[1:])):
        raise ValueError('timestamps must form a continuous hourly series')
    if test_start not in values:
        raise ValueError('holdout start must match an observation')
    training = [values[t] for t in ordered if t < test_start]
    actual = [values[t] for t in ordered if t >= test_start]
    if len(training) < 168 or not actual:
        raise ValueError('need at least 168 training hours and a nonempty holdout')
    baseline = [training[-168 + (i % 168)] for i in range(len(actual))]
    converged = None
    if fit_predict is None:
        from statsmodels.tsa.statespace.sarimax import SARIMAX
        model = SARIMAX(training, order=(1, 1, 1), seasonal_order=(1, 1, 1, 24),
                        enforce_stationarity=False, enforce_invertibility=False)
        fitted = model.fit(disp=False)
        converged = bool(fitted.mle_retvals.get('converged', False))
        forecast = [float(value) for value in fitted.forecast(steps=len(actual))]
    else:
        forecast = [float(value) for value in fit_predict(training, len(actual))]
    if len(forecast) != len(actual) or not all(isfinite(value) for value in forecast):
        raise ValueError('model returned an invalid forecast')
    return {'train_hours': len(training), 'holdout_hours': len(actual),
            'weekly_baseline_mae': mean(abs(a - b) for a, b in zip(actual, baseline)),
            'sarima_mae': mean(abs(a - b) for a, b in zip(actual, forecast)),
            'sarima_converged': converged,
            'sarima_order': [1, 1, 1], 'seasonal_order': [1, 1, 1, 24]}
