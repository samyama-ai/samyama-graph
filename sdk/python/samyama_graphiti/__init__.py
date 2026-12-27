# Copyright 2026 Samyama Graph Database Team
# SPDX-License-Identifier: Apache-2.0
"""Apache-2.0 Samyama GraphDriver adapter for ``graphiti-core`` (Zep Bi-Temporal Agent Memory).

Drop-in 1-line replacement for ``FalkorDriver`` or ``Neo4jDriver`` supporting
both remote Samyama servers and zero-server in-process ``.sgsnap`` embedded mode::

    from samyama_graphiti import SamyamaDriver, SamyamaGraphitiDriver

    # Zero-server embedded mode with portable .sgsnap persistence:
    driver = SamyamaDriver.embedded(path="agent_mem.sgsnap")

    # Or remote multi-tenant Samyama server:
    driver = SamyamaDriver(url="http://localhost:8080", database="agent_prod")
"""

from .driver import (
    EpisodeIngestResult,
    EpisodicFactInput,
    EpisodicEntityInput,
    HybridSearchHit,
    SamyamaDriver,
    SamyamaDriverSession,
    SamyamaGraphitiDriver,
    normalize_graphiti_cypher,
)

__all__ = [
    "EpisodeIngestResult",
    "EpisodicEntityInput",
    "EpisodicFactInput",
    "HybridSearchHit",
    "SamyamaDriver",
    "SamyamaDriverSession",
    "SamyamaGraphitiDriver",
    "normalize_graphiti_cypher",
]
