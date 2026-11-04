"""Fixture-only durable-inbox shadow feasibility prototype.

This package is deliberately outside ``src/agentbus``: it is a research
prototype, not a production inbox, router, or authorization mechanism.

The only supported entry point creates its own disposable, private fixture
and emits a versioned JSON report. It accepts observation configuration
(recipient, sender allowlist, integer bounds), never source or destination
database paths.
"""

from __future__ import annotations

__all__ = ["SCHEMA_VERSION"]

SCHEMA_VERSION = "inbox-shadow/v1"
