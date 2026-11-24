"""Simple training-versus-inference feature monitoring."""
import numpy as np
import pandas as pd


class FeatureMonitor:
    def __init__(self, features, scaler):
        self.features = list(features)
        self.scaler = scaler
        self.count = 0
        self.sums = np.zeros(len(features), dtype=float)
        self.missing = np.zeros(len(features), dtype=int)

    def update(self, frame):
        values = frame[self.features].apply(pd.to_numeric, errors='raise').replace([np.inf, -np.inf], np.nan)
        self.missing += values.isna().sum().to_numpy(dtype=int)
        self.sums += values.fillna(0).sum().to_numpy(dtype=float)
        self.count += len(values)

    def report(self):
        if not self.count:
            return []
        result = []
        for i, name in enumerate(self.features):
            current = float(self.sums[i] / self.count)
            train_mean = float(self.scaler.mean_[i])
            train_scale = float(self.scaler.scale_[i])
            shift = abs(current - train_mean) / train_scale if train_scale > 0 else None
            result.append({'feature': name, 'current_mean': current, 'training_mean': train_mean,
                           'training_scale': train_scale, 'standardized_mean_shift': shift,
                           'missing_rate': float(self.missing[i] / self.count),
                           'review': shift is not None and shift >= 3})
        return result
