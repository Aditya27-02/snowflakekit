"""A recording fake DB-API 2.0 connection for checking SQL text offline.

Every ``cursor.execute`` is logged as an :class:`Executed` entry on a shared
:class:`RecordingDB`, together with ``commit``/``rollback``/``close`` events,
so a test can assert the exact statements, their parameter order and the
transaction shape without a database server. What each statement returns is
decided by a *responder*: ``(sql, params) -> Result``. The default responder
answers every statement with row count 1 and no rows.

Usage::

    db = RecordingDB()
    provider = SqlLeaseProvider(db.connect, dialect=POSTGRES)
    provider.acquire(config)
    db.statements()  # [("BEGIN", ()), ("SELECT ...", ("default", 4)), ...]
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

__all__ = [
    "Executed",
    "RecordingConnection",
    "RecordingCursor",
    "RecordingDB",
    "Responder",
    "Result",
]


@dataclass(frozen=True)
class Result:
    """What one ``execute`` call returns: its row count and fetchable rows."""

    rowcount: int = 1
    rows: Sequence[Sequence[object]] = ()


@dataclass(frozen=True)
class Executed:
    """One ``execute`` call: the SQL text and its parameters (as a tuple)."""

    sql: str
    params: tuple[object, ...]
    connection: int


Responder = Callable[[str, tuple[object, ...]], Result]


def _default_responder(sql: str, params: tuple[object, ...]) -> Result:
    return Result()


@dataclass
class RecordingDB:
    """Shared log and behaviour for every connection made by :meth:`connect`.

    Attributes:
        responder: Decides the result of each statement.
        fail_on: If set, ``execute`` raises ``error`` when the SQL contains
            this substring.
        error: The exception raised for ``fail_on``.
        log: Every event in order: :class:`Executed`, or a tuple
            ``(event, connection_number)`` for ``"connect"``, ``"commit"``,
            ``"rollback"`` and ``"close"``.
    """

    responder: Responder = _default_responder
    fail_on: str | None = None
    error: Exception = field(default_factory=lambda: RuntimeError("driver error"))
    log: list[Executed | tuple[str, int]] = field(default_factory=list)
    _connections: int = 0

    def connect(self) -> RecordingConnection:
        """Open a new recording connection (the ``connect`` callable)."""
        self._connections += 1
        self.log.append(("connect", self._connections))
        return RecordingConnection(self, self._connections)

    def executed(self) -> list[Executed]:
        """Return every executed statement in order."""
        return [e for e in self.log if isinstance(e, Executed)]

    def statements(self) -> list[tuple[str, tuple[object, ...]]]:
        """Return ``(sql, params)`` of every executed statement in order."""
        return [(e.sql, e.params) for e in self.executed()]

    def events(self) -> list[str]:
        """Return the log as short strings: the SQL's first word or the event."""
        out: list[str] = []
        for e in self.log:
            if isinstance(e, Executed):
                out.append(e.sql.split(None, 1)[0].upper())
            else:
                out.append(e[0])
        return out

    def clear(self) -> None:
        """Forget the log."""
        self.log.clear()


class RecordingCursor:
    """DB-API cursor that logs ``execute`` and replays the responder's rows."""

    def __init__(self, db: RecordingDB, connection: int) -> None:
        self._db = db
        self._connection = connection
        self._rows: list[Sequence[object]] = []
        self.rowcount = -1
        self.closed = False

    def execute(self, operation: str, parameters: Sequence[object] = (), /) -> None:
        """Log the statement, then apply the responder's result."""
        if self.closed:
            raise RuntimeError("cursor is closed")
        params = tuple(parameters)
        self._db.log.append(Executed(operation, params, self._connection))
        if self._db.fail_on is not None and self._db.fail_on in operation:
            raise self._db.error
        result = self._db.responder(operation, params)
        self.rowcount = result.rowcount
        self._rows = list(result.rows)

    def fetchall(self) -> list[Sequence[object]]:
        """Return and consume the remaining rows."""
        rows, self._rows = self._rows, []
        return rows

    def fetchone(self) -> Sequence[object] | None:
        """Return and consume the next row, or None."""
        return self._rows.pop(0) if self._rows else None

    def close(self) -> None:
        """Mark the cursor closed."""
        self.closed = True


class RecordingConnection:
    """DB-API connection whose cursors log into a :class:`RecordingDB`."""

    def __init__(self, db: RecordingDB, number: int) -> None:
        self._db = db
        self.number = number
        self.closed = False

    def cursor(self) -> RecordingCursor:
        """Return a new recording cursor."""
        if self.closed:
            raise RuntimeError("connection is closed")
        return RecordingCursor(self._db, self.number)

    def commit(self) -> None:
        """Log a commit."""
        self._db.log.append(("commit", self.number))

    def rollback(self) -> None:
        """Log a rollback."""
        self._db.log.append(("rollback", self.number))

    def close(self) -> None:
        """Log a close."""
        self.closed = True
        self._db.log.append(("close", self.number))
