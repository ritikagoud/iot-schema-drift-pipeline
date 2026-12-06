"""Exception hierarchy. Anything deriving from RejectedRecord is quarantined, never fatal."""


class RejectedRecord(Exception):
    """A message that must go to the dead-letter table; `reason` is a stable machine-readable code."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class SchemaError(RejectedRecord):
    """Payload cannot be mapped to the canonical schema (breaking drift)."""


class QualityError(RejectedRecord):
    """Payload mapped fine but failed a data-quality rule."""


class DuplicateRecord(Exception):
    """Redelivered message; dropped and counted, not dead-lettered."""
