"""
Isolation Forest anomaly detector for ingestion volume monitoring.

Phase 2 implementation — replaces the rolling z-score in IngestionMonitor.

To activate:
    1. pip install scikit-learn
    2. Replace IngestionMonitor._check_volume_anomaly with VolumeAnomalyDetector.
    3. Train the model after ~100 observations per flow.
"""

from __future__ import annotations

from typing import Any

import structlog

logger = structlog.get_logger(__name__)


class VolumeAnomalyDetector:
    """
    Isolation Forest-based anomaly detector for ingestion volume time series.

    Requires scikit-learn (already in dependencies). The model is trained
    incrementally as more data arrives — a minimum of 20 samples is needed
    before predictions are meaningful.
    """

    def __init__(self, contamination: float = 0.05) -> None:
        self.contamination = contamination
        self._model: Any | None = None
        self._trained = False
        self._sample_count = 0

    def train(self, volume_history: list[float]) -> None:
        """Train the Isolation Forest on historical volume data."""
        if len(volume_history) < 20:
            logger.info(
                "anomaly_detector.insufficient_data",
                samples=len(volume_history),
                required=20,
            )
            return

        try:
            import numpy as np
            from sklearn.ensemble import IsolationForest

            X = np.array(volume_history, dtype=float).reshape(-1, 1)
            self._model = IsolationForest(
                contamination=self.contamination,
                random_state=42,
                n_estimators=100,
            )
            self._model.fit(X)
            self._trained = True
            self._sample_count = len(volume_history)
            logger.info("anomaly_detector.trained", samples=len(volume_history))
        except ImportError:
            logger.warning("anomaly_detector.sklearn_not_available")
        except Exception as e:
            logger.error("anomaly_detector.train_failed", error=str(e))

    def predict(self, volume: float) -> bool:
        """Return True if the volume value is anomalous (-1 from IsolationForest)."""
        if not self._trained or self._model is None:
            return False
        try:
            import numpy as np
            result = self._model.predict(np.array([[volume]]))[0]
            return bool(result == -1)
        except Exception as e:
            logger.warning("anomaly_detector.predict_failed", error=str(e))
            return False

    @property
    def is_ready(self) -> bool:
        return self._trained
