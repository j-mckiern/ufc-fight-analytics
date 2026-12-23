"""Makes any classifier indifferent to which fighter is listed first."""

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, ClassifierMixin, clone


class SymmetricClassifier(ClassifierMixin, BaseEstimator):
    """Guarantees P(A beats B) = 1 - P(B beats A).

    Requires features that negate when the corners swap (all A-B differences).
    Each fight is trained on from both corners, and a prediction averages the
    two views.
    """

    def __init__(self, estimator):
        self.estimator = estimator

    def fit(self, X: pd.DataFrame, y):
        y = np.asarray(y)
        self.estimator_ = clone(self.estimator).fit(
            pd.concat([X, -X], ignore_index=True), np.concatenate([y, 1 - y])
        )
        self.classes_ = np.array([0, 1])
        return self

    def predict_proba(self, X: pd.DataFrame) -> np.ndarray:
        as_listed = self.estimator_.predict_proba(X)[:, 1]
        swapped = self.estimator_.predict_proba(-X)[:, 1]
        p = (as_listed + 1 - swapped) / 2
        return np.column_stack([1 - p, p])

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        return (self.predict_proba(X)[:, 1] > 0.5).astype(int)
