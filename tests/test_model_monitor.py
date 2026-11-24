import numpy as np
import pandas as pd
from src.analytics.model_monitor import FeatureMonitor


class Scaler:
    mean_ = np.array([10., 2.])
    scale_ = np.array([2., 1.])


def test_monitor_reports_shift_and_missing_rate_across_chunks():
    monitor = FeatureMonitor(['fare', 'distance'], Scaler())
    monitor.update(pd.DataFrame({'fare': [20.], 'distance': [None]}))
    monitor.update(pd.DataFrame({'fare': [16.], 'distance': [2.]}))
    report = {item['feature']: item for item in monitor.report()}
    assert report['fare']['current_mean'] == 18
    assert report['fare']['standardized_mean_shift'] == 4
    assert report['fare']['review'] is True
    assert report['distance']['missing_rate'] == 0.5


def test_monitor_has_no_report_without_observations():
    assert FeatureMonitor(['fare', 'distance'], Scaler()).report() == []
