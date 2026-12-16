"""Generator counters."""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["GeneratorStats"]


@dataclass(frozen=True, slots=True)
class GeneratorStats:
    """A snapshot of a generator's counters.

    Attributes:
        ids_generated: IDs issued so far.
        sequence_waits: Times the generator waited for the next time unit.
        clock_backwards_events: Times the clock was seen moving backwards.
        lease_acquisitions: Worker-ID leases acquired.
        lease_renew_failures: Failed lease renewals.
    """

    ids_generated: int = 0
    sequence_waits: int = 0
    clock_backwards_events: int = 0
    lease_acquisitions: int = 0
    lease_renew_failures: int = 0
