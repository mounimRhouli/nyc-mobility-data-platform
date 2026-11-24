"""Prepare hourly CSV input for forecast evaluation."""
import pandas as pd


def parse_hourly_frame(frame):
    if not {'timestamp', 'trips'}.issubset(frame.columns):
        raise ValueError('CSV must contain timestamp and trips columns')
    if len(frame) > 20000:
        raise ValueError('Select at most 20,000 hourly rows for this dashboard')
    times = pd.to_datetime(frame['timestamp'], utc=True, errors='raise')
    counts = pd.to_numeric(frame['trips'], errors='raise')
    return sorted((timestamp.to_pydatetime(), float(count)) for timestamp, count in zip(times, counts))
