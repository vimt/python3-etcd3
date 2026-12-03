class Etcd3Exception(Exception):
    pass


class WatchTimedOut(Etcd3Exception):
    pass


class LockTimedOut(Etcd3Exception):
    """A lock used as a context manager was not acquired within its timeout."""


class InternalServerError(Etcd3Exception):
    pass


def _with_detail(summary: str, detail: str) -> str:
    return f"{summary}: {detail}" if detail else summary


class ConnectionFailedError(Etcd3Exception):
    def __str__(self) -> str:
        return _with_detail("etcd connection failed", super().__str__())


class ConnectionTimeoutError(Etcd3Exception):
    def __str__(self) -> str:
        return _with_detail("etcd connection timeout", super().__str__())


class PreconditionFailedError(Etcd3Exception):
    pass


class RevisionCompactedError(Etcd3Exception):
    def __init__(self, compacted_revision: int) -> None:
        self.compacted_revision = compacted_revision
        super().__init__()


class WatchCanceledError(Etcd3Exception):
    """etcd refused or ended a watch; `reason` is the server's cancel reason."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class NoServerAvailableError(Etcd3Exception):
    pass
