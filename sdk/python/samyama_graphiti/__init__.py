# Copyright 2026 Samyama Graph Database Team
# SPDX-License-Identifier: Apache-2.0
"""A ``graphiti-core`` driver for Samyama (Zep's bi-temporal agent memory).

    from samyama_graphiti import SamyamaDriver

    driver = SamyamaDriver.embedded(path="agent_mem.sgsnap")  # in process
    driver = SamyamaDriver(url="http://localhost:8080")       # a server

:mod:`samyama_graphiti.driver` lists what differs from Graphiti's Neo4j driver.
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
