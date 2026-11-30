"""Versioned read-result producer. Unknown exceptions never become auth facts."""
import json
import os
import sqlite3

FD_ENV = "MEDIACRAWLER_READ_RESULT_FD"
IDENTITY_ENV = "MEDIACRAWLER_READ_RESULT_IDENTITY"


_phase = "unknown"
_cleanup_failed = False


def set_phase(phase):
    global _phase
    _phase = phase


def cleanup_failed():
    global _cleanup_failed
    _cleanup_failed = True


def enabled():
    return FD_ENV in os.environ


class ReadFailure(RuntimeError):
    def __init__(self, code, kind, scope="unknown"):
        self.code, self.failure_kind, self.fault_scope = code, kind, scope
        super().__init__(code)


class EmptyOutputError(ReadFailure):
    """An actual empty search page/detail, with no inferred account cause."""
    def __init__(self):
        super().__init__("COLLECTION_EMPTY_OUTPUT", "empty_output", "unknown")


class AuthenticationRejected(ReadFailure):
    def __init__(self):
        super().__init__("ACCOUNT_AUTH_INVALID", "auth_invalid", "account")


def facts(error):
    if error is None:
        return "success", "empty", "unknown", "READ_COMPLETE"
    if isinstance(error, ReadFailure):
        return "failed", error.failure_kind, error.fault_scope, error.code
    from tools.collection_route import CollectionRouteError
    if isinstance(error, CollectionRouteError):
        code = error.code
        if code == "SCHEDULER_DATABASE_BUSY":
            return "failed", "sqlite_busy", "unknown", code
        if code in {"PROXY_TRANSPORT_FAILED", "PROXY_CONNECTION_REFUSED"}:
            return "failed", "network", "shared", code
        if code == "PROXY_EXIT_CHANGED":
            return "failed", "exit_changed", "shared", code
        return "failed", "unknown_result", "unknown", code
    if isinstance(error, sqlite3.Error) and getattr(error, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY:
        return "failed", "sqlite_busy", "unknown", "SCHEDULER_DATABASE_BUSY"
    if isinstance(error, TimeoutError):
        return "failed", "search_timeout", "unknown", "READ_TIMEOUT"
    # Explicit producer attributes, never traceback or exception text.
    kind = getattr(error, "read_failure_kind", None)
    if kind:
        return "failed", kind, getattr(error, "read_fault_scope", "unknown"), error.read_failure_code
    from httpx import TransportError
    if isinstance(error, TransportError):
        return "failed", "network", "unknown", "READ_NETWORK_FAILURE"
    return "failed", "unknown_result", "unknown", "READ_RESULT_UNKNOWN"


def initialize():
    if enabled():
        fd = int(os.environ[FD_ENV])
        if fd < 3:
            raise ValueError("READ_RECEIPT_FD_INVALID")
        os.set_inheritable(fd, False)


def publish(error, *, cleanup_complete):
    if not enabled():
        return
    identity = json.loads(os.environ[IDENTITY_ENV])
    status, kind, scope, code = facts(error)
    record = dict(version=1, identity=identity, status=status, kind=kind,
                  scope=scope, code=code, cleanup_complete=cleanup_complete and not _cleanup_failed,
                  producer_phase=_phase, internal_startup_retries=0,
                  effect="mutation" if kind in {"unknown_result", "sqlite_busy"} else "read")
    payload = json.dumps(record, sort_keys=True).encode()
    fd = int(os.environ[FD_ENV])
    os.ftruncate(fd, 0)
    if os.pwrite(fd, payload, 0) != len(payload):
        raise OSError("READ_RECEIPT_SHORT_WRITE")
    os.fsync(fd)
