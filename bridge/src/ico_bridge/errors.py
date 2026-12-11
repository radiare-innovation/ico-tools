# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Typed exception hierarchy for ico-bridge with canonical CLI exit codes."""

from __future__ import annotations


class BridgeError(Exception):
    """Base error for operator bridge failures."""

    exit_code: int = 1


class BridgeUsageError(BridgeError):
    """Invalid CLI or option usage."""

    exit_code: int = 2


class ManifestValidationError(BridgeError):
    """Manifest JSON is missing required structure or violates v2 invariants."""

    exit_code: int = 2


class UnknownSchemaProfileError(ManifestValidationError):
    """Fail-fast error raised when a dataset declares an unrecognized schema_profile."""

    exit_code: int = 2


class ChannelPartnerGateError(BridgeError):
    """Raised when commercial_pricing_valid is false without --allow-channel-partner."""

    exit_code: int = 2


class PartialManifestGateError(BridgeError):
    """Raised when a pull manifest has status 'partial' without --allow-partial."""

    exit_code: int = 2


class UnsupportedHyperscalerError(BridgeError):
    """Raised when no bridge handler is registered for the manifest's hyperscaler."""

    exit_code: int = 2


class BridgeIntegrityError(BridgeError):
    """Raised when an enumerated file is missing, unreadable, or fails byte/sha256 checks."""

    exit_code: int = 1


class PullTransferError(BridgeError):
    """Raised when an operator pull encounters a source auth, network, or transfer failure."""

    exit_code: int = 1


class ServerSideRequiredError(BridgeError):
    """Raised when --require-server-side is set and server-side Put Block From URL is unavailable or blocked."""

    exit_code: int = 2


class ReconciliationError(BridgeError):
    """Raised when emitted output fails row-count or tie-out invariants."""

    exit_code: int = 1
