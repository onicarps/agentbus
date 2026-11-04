"""Small exception hierarchy with stable, payload-free error codes."""

from __future__ import annotations


class PrototypeError(RuntimeError):
    """Base class for a bounded prototype failure."""

    code = "prototype_error"

    def __init__(self, message: str, *, detail: str | None = None) -> None:
        super().__init__(message)
        self.detail = detail
        self.message = message


class ConfigError(PrototypeError):
    """Invalid operator configuration; fail closed before doing work."""

    code = "invalid_config"


class FixtureSafetyError(PrototypeError):
    """A fixture path, permission, or alias invariant failed."""

    code = "fixture_safety"


class ObservationIncomplete(PrototypeError):
    """The observation did not cover the declared snapshot and bounds."""

    code = "observation_incomplete"


class SimulationError(PrototypeError):
    """A synthetic simulation could not run or failed verification."""

    code = "simulation_error"


__all__ = [
    "ConfigError",
    "FixtureSafetyError",
    "ObservationIncomplete",
    "PrototypeError",
    "SimulationError",
]
