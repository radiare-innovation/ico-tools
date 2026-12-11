# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Shared stdlib test harness for ico-tools v2 collectors and repo contracts."""

from tests.harness.limitations import (
    extract_doc_anchors,
    validate_limitations_doc,
)
from tests.harness.loader import (
    BEGIN_EMBEDDED_PYTHON,
    END_EMBEDDED_PYTHON,
    extract_embedded_python,
    load_embedded_python,
)
from tests.harness.manifest import (
    assert_valid_manifest_v2,
    validate_manifest_v2,
)
from tests.harness.privacy import (
    lint_repo_privacy,
    lint_text_privacy,
)
from tests.harness.registries import (
    ALL_DOC_ANCHORS,
    CROSS_HYPERSCALER_ANCHORS,
    LIMITATION_REGISTRY,
    PROVIDER_DOC_ANCHORS,
    SCHEMA_PROFILES,
    SCHEMA_PROFILES_BY_HYPERSCALER,
    VALID_BILLING_BASES,
    VALID_CHECKSUM_ALGORITHMS,
    VALID_COMPRESSIONS,
    VALID_DATASET_KINDS,
    VALID_DATASET_STATUSES,
    VALID_FORMATS,
    VALID_HYPERSCALERS,
    VALID_MANIFEST_STATUSES,
    VALID_MODES,
    VALID_SEVERITIES,
    LimitationSpec,
)
from tests.harness.runtime import (
    CmdCall,
    CmdResult,
    CmdStream,
    FakeRuntime,
    HttpCall,
    HttpResponse,
    StreamCmdCall,
)

__all__ = [
    "ALL_DOC_ANCHORS",
    "BEGIN_EMBEDDED_PYTHON",
    "CROSS_HYPERSCALER_ANCHORS",
    "END_EMBEDDED_PYTHON",
    "LIMITATION_REGISTRY",
    "PROVIDER_DOC_ANCHORS",
    "SCHEMA_PROFILES",
    "SCHEMA_PROFILES_BY_HYPERSCALER",
    "VALID_BILLING_BASES",
    "VALID_CHECKSUM_ALGORITHMS",
    "VALID_COMPRESSIONS",
    "VALID_DATASET_KINDS",
    "VALID_DATASET_STATUSES",
    "VALID_FORMATS",
    "VALID_HYPERSCALERS",
    "VALID_MANIFEST_STATUSES",
    "VALID_MODES",
    "VALID_SEVERITIES",
    "CmdCall",
    "CmdResult",
    "CmdStream",
    "FakeRuntime",
    "HttpCall",
    "HttpResponse",
    "LimitationSpec",
    "StreamCmdCall",
    "assert_valid_manifest_v2",
    "extract_doc_anchors",
    "extract_embedded_python",
    "lint_repo_privacy",
    "lint_text_privacy",
    "load_embedded_python",
    "validate_limitations_doc",
    "validate_manifest_v2",
]
