"""Provider-independent features over point-in-time observations."""

from quantedge.features.contracts import (
    AlignmentSpec,
    FeatureConfig,
    FeatureKind,
    FeatureManifest,
    FeatureSource,
    FeatureSpec,
    FeatureStatus,
    FeatureValue,
    OHLCFeatureObservation,
    OpeningGapEvidence,
    VolumeFeatureObservation,
    regime_id,
)
from quantedge.features.engine import FeatureEngine, compute_history, compute_views
from quantedge.features.output import FEATURE_SCHEMA, FeatureView, feature_frame
from quantedge.features.regime_contracts import (
    Evidence,
    EvidenceQuality,
    RegimeObservation,
    RegimeScope,
    RegimeSpec,
    TrendDirection,
    TrendStrength,
    VolatilityRegime,
)

__all__ = [
    "FEATURE_SCHEMA",
    "AlignmentSpec",
    "Evidence",
    "EvidenceQuality",
    "FeatureConfig",
    "FeatureEngine",
    "FeatureKind",
    "FeatureManifest",
    "FeatureSource",
    "FeatureSpec",
    "FeatureStatus",
    "FeatureValue",
    "FeatureView",
    "OHLCFeatureObservation",
    "OpeningGapEvidence",
    "RegimeObservation",
    "RegimeScope",
    "RegimeSpec",
    "TrendDirection",
    "TrendStrength",
    "VolatilityRegime",
    "VolumeFeatureObservation",
    "compute_history",
    "compute_views",
    "feature_frame",
    "regime_id",
]
