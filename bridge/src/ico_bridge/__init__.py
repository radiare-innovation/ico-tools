# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""ico-bridge: optional operator-side DuckDB streaming bridge for ico-tools v2."""

from __future__ import annotations

__version__ = "2.0.0"

from ico_bridge.errors import (
    BridgeError,
    BridgeIntegrityError,
    BridgeUsageError,
    ChannelPartnerGateError,
    ManifestValidationError,
    PartialManifestGateError,
    PullTransferError,
    ReconciliationError,
    ServerSideRequiredError,
    UnknownSchemaProfileError,
    UnsupportedHyperscalerError,
)
from ico_bridge.mapping import load_mapping_spec
from ico_bridge.models import (
    BridgeOptions,
    BridgeResult,
    HyperscalerResult,
    OutputArtifact,
    ResolvedDataset,
    ResolvedFile,
    TieOutCheck,
)
from ico_bridge.pull import PullOptions, PullResult, run_pull
from ico_bridge.registries import (
    MANIFEST_SCHEMA_VERSION,
    SCHEMA_PROFILES,
    SCHEMA_PROFILES_BY_HYPERSCALER,
)
from ico_bridge.runner import run_bridge

__all__ = [
    "__version__",
    "BridgeError",
    "BridgeIntegrityError",
    "BridgeOptions",
    "BridgeResult",
    "BridgeUsageError",
    "ChannelPartnerGateError",
    "HyperscalerResult",
    "MANIFEST_SCHEMA_VERSION",
    "ManifestValidationError",
    "OutputArtifact",
    "PartialManifestGateError",
    "PullOptions",
    "PullResult",
    "PullTransferError",
    "ReconciliationError",
    "ServerSideRequiredError",
    "ResolvedDataset",
    "ResolvedFile",
    "SCHEMA_PROFILES",
    "SCHEMA_PROFILES_BY_HYPERSCALER",
    "TieOutCheck",
    "UnknownSchemaProfileError",
    "UnsupportedHyperscalerError",
    "load_mapping_spec",
    "run_bridge",
    "run_pull",
]
