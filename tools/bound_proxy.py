"""Fixed collection route, isolated exit probes and shared echo limits."""
import asyncio
import errno
import logging
import socket
import ssl
import fcntl
import hashlib
import stat
import threading
import json
import math
import os
import sqlite3
import selectors
import time
from contextlib import asynccontextmanager
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
from tools.collection_route import (
    CollectionRouteError, ProbeGuard, ProbeReceipt, canonical_exit_ip, collection_route_provenance,
    load_route_from_env,
)


BROWSER_ECHO_TIMEOUT_SECONDS = 30
ECHO_DISCONNECT_RETRY_DELAY_SECONDS = 1
# Category counter column, position in a usage checkpoint, and maximum reservations.
PROBE_CATEGORY_LIMITS = {'open': ('opens', 1, 10), 'tick': ('ticks', 2, 24), 'boundary': ('boundaries', 3, 12)}


def _error(code='PROXY_CONFIG_INVALID'):
    raise CollectionRouteError(code)


class _EchoTLSDisconnect(CollectionRouteError):
    """A single HTTP echo attempt failed with an unexpected TLS EOF."""


def _is_echo_tls_disconnect(error):
    if not isinstance(error, httpx.ConnectError):
        return False
    for _ in range(8):
        if isinstance(error, ssl.SSLError):
            return isinstance(error, ssl.SSLEOFError)
        error = error.__cause__ or error.__context__
        if error is None:
            break
    return False


def transport_error_code(error, *, managed=False):
    if isinstance(error, httpx.ProxyError) and '407' in str(error):
        return 'PROXY_AUTH_FAILED'
    if managed and isinstance(error, httpx.ConnectError):
        cause = error
        for _ in range(8):
            if getattr(cause, 'errno', None) == errno.ECONNREFUSED:
                return 'PROXY_CONNECTION_REFUSED'
            cause = getattr(cause, '__cause__', None) or getattr(cause, '__context__', None)
            if cause is None:
                break
        return 'PROXY_TRANSPORT_FAILED'
    return 'PROXY_UNAVAILABLE'


def _probe_transport_cause(error):
    # HTTPX wraps the underlying network exception. Do not log messages or request data.
    for _ in range(8):
        if isinstance(error, socket.gaierror):
            return "dns", error.errno
        if isinstance(error, ssl.SSLError):
            return "tls", None
        if isinstance(error, (httpx.TimeoutException, TimeoutError)):
            return "timeout", getattr(error, "errno", None)
        if isinstance(error, ConnectionError):
            return "connection", error.errno
        if isinstance(error, OSError) and error.errno in errno.errorcode:
            return "os", error.errno
        error = error.__cause__ or error.__context__
        if error is None:
            break
    return "unknown", None


_SSL_DIAGNOSTIC_REASONS = frozenset({
    "CERTIFICATE_VERIFY_FAILED", "UNEXPECTED_EOF_WHILE_READING", "WRONG_VERSION_NUMBER",
    "SSLV3_ALERT_HANDSHAKE_FAILURE", "SSLV3_ALERT_BAD_CERTIFICATE", "SSLV3_ALERT_CERTIFICATE_EXPIRED",
    "TLSV1_ALERT_INTERNAL_ERROR", "TLSV1_ALERT_PROTOCOL_VERSION", "TLSV1_ALERT_UNKNOWN_CA",
    "TLSV1_ALERT_DECODE_ERROR", "TLSV1_ALERT_DECRYPT_ERROR", "DECRYPTION_FAILED_OR_BAD_RECORD_MAC",
    "NO_SHARED_CIPHER", "UNSUPPORTED_PROTOCOL", "CERTIFICATE_REQUIRED",
})


def _probe_tls_diagnostics(error):
    # Only fixed SSL class/reason labels and a bounded X509 code may enter logs.
    for _ in range(8):
        if isinstance(error, ssl.SSLError):
            name = next((name for name in (
                "SSLCertVerificationError", "SSLEOFError", "SSLZeroReturnError",
                "SSLWantReadError", "SSLWantWriteError", "SSLSyscallError",
            ) if isinstance(error, getattr(ssl, name))), "SSLError")
            reason = getattr(error, "reason", None)
            reason = reason if type(reason) is str and reason in _SSL_DIAGNOSTIC_REASONS else "unknown"
            code = getattr(error, "verify_code", None)
            code = code if type(code) is int and 0 <= code <= 255 else "unknown"
            return f" ssl_type={name} ssl_reason={reason} ssl_verify_code={code}"
        error = error.__cause__ or error.__context__
        if error is None:
            break
    return " ssl_type=unknown ssl_reason=unknown ssl_verify_code=unknown"


def fixed_echo_url(value):
    """Only an explicit HTTPS origin/path, no auth, query or fragment."""
    try:
        parsed = urlsplit(value)
        if (parsed.scheme != 'https' or not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.query or parsed.fragment
                or any(ord(c) < 33 for c in value)):
            _error()
        parsed.port
        return value
    except (ValueError, TypeError):
        _error()


def parse_exit_sample(body):
    """Accept a bare IP or exact {ip: string}; never extract from arbitrary text."""
    if not isinstance(body, (str, bytes)) or len(body) > 1024:
        _error('PROXY_UNAVAILABLE')
    try:
        body = body.decode('utf-8') if isinstance(body, bytes) else body
        sample = body.strip()
        if sample.startswith('{'):
            pairs = json.loads(sample, object_pairs_hook=lambda pairs: pairs)
            if not isinstance(pairs, list) or len(pairs) != 1 or pairs[0][0] != 'ip':
                _error('PROXY_UNAVAILABLE')
            sample = pairs[0][1]
        return canonical_exit_ip(sample)
    except (ValueError, UnicodeError, TypeError, CollectionRouteError):
        raise CollectionRouteError('PROXY_UNAVAILABLE') from None


def emit_account_risk(snapshot):
    if not snapshot.managed:
        return False
    try:
        fd = int(os.environ['MEDIACRAWLER_PROXY_RECEIPT_FD'])
        value = dict(type='account_risk',operation_id=snapshot.operation_id,owner_id=snapshot.owner_id,
            lease_version=snapshot.lease_version,snapshot_digest=snapshot.snapshot_digest,context_id=snapshot.context_id,
            reason='ACCOUNT_CHALLENGE')
        data = (json.dumps(value,allow_nan=False)+'\n').encode()
        os.set_blocking(fd,False)
        return os.write(fd,data)==len(data)
    except (OSError,ValueError,KeyError):
        return False


BROWSER_GUARD_REASONS = frozenset({'BOUND_REQUEST_GUARD','BOUND_RUNTIME_GUARD','BOUND_DATABASE_GUARD',
    'SHARED_ADMISSION_GUARD','SHARED_COOLDOWN_GUARD','SHARED_REQUEST_LIMIT','SHARED_ACTIVE_LIMIT',
    'PAGE_REQUEST_LIMIT','PAGE_ROLLING_LIMIT','PAGE_LIFETIME_LIMIT','PAGE_BYTE_LIMIT','PAGE_SIZES_FAILED',
    'CDP_GUARD_TIMEOUT','CDP_GUARD_FAILED','DOCUMENT_GUARD_TIMEOUT','DOCUMENT_GUARD_FAILED',
    'PERIODIC_PROBE_GUARD','BROWSER_QUEUE_LIMIT'})


def emit_browser_guard_stopped(snapshot, reason):
    if not snapshot.managed or reason not in BROWSER_GUARD_REASONS:
        return False
    try:
        fd=int(os.environ['MEDIACRAWLER_PROXY_RECEIPT_FD'])
        value=dict(type='browser_guard_stopped',operation_id=snapshot.operation_id,owner_id=snapshot.owner_id,
            lease_version=snapshot.lease_version,snapshot_digest=snapshot.snapshot_digest,context_id=snapshot.context_id,reason=reason)
        data=(json.dumps(value,allow_nan=False)+'\n').encode()
        os.set_blocking(fd,False)
        return os.write(fd,data)==len(data)
    except (OSError,ValueError,KeyError):
        return False


def _emit_pinned_context(snapshot, *, closed):
    frame = dict(type='pinned_context_closed' if closed else 'pinned_context_ready',
                 operation_id=snapshot.operation_id, lease_id=snapshot.lease_id,
                 context_id=snapshot.context_id, snapshot_digest=snapshot.snapshot_digest)
    try:
        fd = int(os.environ['MEDIACRAWLER_PROXY_RECEIPT_FD'])
        if fd < 3 or not stat.S_ISFIFO(os.fstat(fd).st_mode):
            return False
        data = (json.dumps(frame, separators=(',', ':')) + '\n').encode()
        os.set_blocking(fd, False)
        return os.write(fd, data) == len(data)
    except (KeyError, ValueError, OSError):
        return False


def emit_probe_receipt(snapshot, receipt, *, closed=False, env=None):
    """Best-effort nonblocking public ACK pipe. False means parent must defer."""
    env = os.environ if env is None else env
    raw_fd = env.get('MEDIACRAWLER_PROXY_RECEIPT_FD')
    if raw_fd is None:
        return False
    try:
        if not isinstance(raw_fd, str) or not raw_fd.isdecimal():
            return False
        fd = int(raw_fd)
        if fd < 3 or fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE != os.O_WRONLY or not stat.S_ISFIFO(os.fstat(fd).st_mode):
            return False
        record = dict(schema_version=1, type='receipt_closed' if closed else 'probe_receipt',
                      platform=snapshot.platform, account_id=snapshot.account_id,
                      proxy_id=snapshot.proxy_id, binding_revision=snapshot.binding_revision,
                      config_revision=snapshot.config_revision, context_id=receipt.context_id,
                      ip=receipt.ip, observed_at=receipt.observed_at)
        if snapshot.managed:
            record.update(operation_id=snapshot.operation_id, lease_id=snapshot.lease_id,
                          lease_version=snapshot.lease_version, owner_id=snapshot.owner_id,
                          snapshot_digest=snapshot.snapshot_digest,
                          exit_generation=snapshot.exit_generation)
        data = (json.dumps(record, separators=(',', ':'), allow_nan=False) + '\n').encode('utf-8')
        if len(data) > 2048:
            return False
        os.set_blocking(fd, False)
        return os.write(fd, data) == len(data)
    except (OSError, ValueError, TypeError):
        return False


class SharedProbeBudget:
    """Atomic total/category budget in the same DB across child processes.

    One execution/trial ID must be passed unchanged to every participating child.
    Failed attempts stay counted. Ordinary investigations use count_only so
    required checks keep their shared baseline without a per-job quota.
    """
    def __init__(self, db_path, budget_id, *, max_calls=96, window_seconds=None, count_only=False):
        from tools.authority_ledger import deny_worker_database
        deny_worker_database()
        if not isinstance(budget_id, str) or not budget_id or len(budget_id) > 128 or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-' for c in budget_id):
            _error()
        if type(max_calls) is not int or max_calls < 4 or max_calls > 96:
            _error()
        if window_seconds is not None and (type(window_seconds) not in (float, int)
                or not math.isfinite(window_seconds) or not 0 < window_seconds <= 3600):
            _error()
        if type(count_only) is not bool or (count_only and window_seconds is not None):
            _error()
        self.count_only = count_only
        self.db_path, self.budget_id, self.max_calls = str(db_path), budget_id, max_calls
        self.window_seconds = window_seconds
        try:
            with self._connect() as db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('CREATE TABLE IF NOT EXISTS collection_probe_budget (budget_id TEXT PRIMARY KEY, max_calls INTEGER NOT NULL, used INTEGER NOT NULL DEFAULT 0, initial INTEGER NOT NULL DEFAULT 0, opens INTEGER NOT NULL DEFAULT 0, ticks INTEGER NOT NULL DEFAULT 0, boundaries INTEGER NOT NULL DEFAULT 0)')
                db.execute('CREATE TABLE IF NOT EXISTS collection_route_health (proxy_id TEXT NOT NULL, config_revision INTEGER NOT NULL, stop_code TEXT NOT NULL, PRIMARY KEY(proxy_id,config_revision))')
                db.execute('CREATE TABLE IF NOT EXISTS collection_probe_baseline (budget_id TEXT NOT NULL, proxy_id TEXT NOT NULL, config_revision INTEGER NOT NULL, ip TEXT NOT NULL, PRIMARY KEY(budget_id,proxy_id,config_revision))')
                db.execute('INSERT OR IGNORE INTO collection_probe_budget(budget_id,max_calls) VALUES(?,?)', (budget_id, max_calls))
                row = db.execute('SELECT max_calls,used,opens,ticks,boundaries FROM collection_probe_budget WHERE budget_id=?', (budget_id,)).fetchone()
                if row[0] != max_calls:
                    _error()
                if window_seconds is not None:
                    db.execute('CREATE TABLE IF NOT EXISTS collection_probe_windows (budget_id TEXT PRIMARY KEY, seconds REAL NOT NULL, history TEXT NOT NULL)')
                    # Pre-upgrade charges have no timestamps. Count them in the first window.
                    history = json.dumps([[time.time(), *row[1:]]])
                    db.execute('INSERT OR IGNORE INTO collection_probe_windows VALUES(?,?,?)', (budget_id, window_seconds, history))
                    if db.execute('SELECT seconds FROM collection_probe_windows WHERE budget_id=?', (budget_id,)).fetchone()[0] != window_seconds:
                        _error()
        except sqlite3.Error:
            raise CollectionRouteError('PROXY_UNAVAILABLE') from None

    def _connect(self):
        return sqlite3.connect(self.db_path, timeout=.2)

    def _window_usage(self, db, totals, now):
        raw, = db.execute('SELECT history FROM collection_probe_windows WHERE budget_id=?', (self.budget_id,)).fetchone()
        history = json.loads(raw)
        # Keep one cumulative checkpoint at/before the cutoff, then only the
        # still-active reservations (at most max_calls / 2). This is bounded
        # even across process restarts. Wall-clock rollback delays replenishment.
        cutoff = now - self.window_seconds
        anchor = 0
        for index, entry in enumerate(history):
            if entry[0] <= cutoff:
                anchor = index
        history = history[anchor:]
        previous = history[-1][1:]
        if len(previous) != len(totals) or any(new < old for new, old in zip(totals, previous)):
            _error('PROXY_UNAVAILABLE')
        if previous != totals:
            # A lifetime-budget or older process may share this execution ID.
            history.append([max(now, history[-1][0]), *totals])
        baseline = history[0][1:] if history[0][0] <= cutoff else [0, 0, 0, 0]
        return history, [total - past for total, past in zip(totals, baseline)]

    def _save_window(self, db, history):
        db.execute('UPDATE collection_probe_windows SET history=? WHERE budget_id=?',
                   (json.dumps(history, separators=(',', ':')), self.budget_id))

    def reserve(self, category, *, use_remaining=False):
        """Reserve before probing; login may reallocate unused lifetime budget."""
        if (not isinstance(category, str) or category not in PROBE_CATEGORY_LIMITS or type(use_remaining) is not bool
                or (use_remaining and (category != 'open' or self.window_seconds is not None or self.count_only))):
            _error()
        try:
            with self._connect() as db:
                db.execute('BEGIN IMMEDIATE')
                maximum, used, initial, opens, ticks, boundaries = db.execute('SELECT max_calls,used,initial,opens,ticks,boundaries FROM collection_probe_budget WHERE budget_id=?', (self.budget_id,)).fetchone()
                first = category == 'open' and not initial
                pairs = 2 if first else 1
                totals = [used, opens, ticks, boundaries]
                now = time.time()
                history = None
                usage = totals
                if self.window_seconds is not None:
                    history, usage = self._window_usage(db, totals, now)
                column, position, limit = PROBE_CATEGORY_LIMITS[category]
                if not self.count_only and (usage[0] + 2 * pairs > maximum
                        or (not first and usage[position] >= limit and not use_remaining)):
                    if history is not None:
                        # Commit any newly observed legacy charges even on refusal.
                        self._save_window(db, history)
                        db.commit()
                    _error('PROBE_BUDGET_EXHAUSTED')
                if first:
                    db.execute('UPDATE collection_probe_budget SET used=used+4,initial=1 WHERE budget_id=?', (self.budget_id,))
                else:
                    db.execute('UPDATE collection_probe_budget SET used=used+2,' + column + '=' + column + '+1 WHERE budget_id=?', (self.budget_id,))
                    totals[position] += 1
                if history is not None:
                    totals[0] += 2 * pairs
                    history.append([max(now, history[-1][0]), *totals])
                    self._save_window(db, history)
                return pairs
        except sqlite3.Error:
            raise CollectionRouteError('PROXY_UNAVAILABLE') from None

    def confirm_baseline(self, snapshot, ip):
        try:
            with self._connect() as db:
                db.execute('BEGIN IMMEDIATE')
                key = (self.budget_id, snapshot.proxy_id, snapshot.config_revision)
                row = db.execute('SELECT ip FROM collection_probe_baseline WHERE budget_id=? AND proxy_id=? AND config_revision=?', key).fetchone()
                if row and row[0] != ip:
                    _error('PROXY_EXIT_CHANGED')
                db.execute('INSERT OR IGNORE INTO collection_probe_baseline VALUES(?,?,?,?)', (*key, ip))
        except sqlite3.Error:
            raise CollectionRouteError('PROXY_UNAVAILABLE') from None

    def snapshot(self):
        with self._connect() as db:
            row = db.execute('SELECT max_calls,used,initial,opens,ticks,boundaries FROM collection_probe_budget WHERE budget_id=?', (self.budget_id,)).fetchone()
        return dict(zip(('max_calls', 'used', 'initial', 'opens', 'ticks', 'boundaries'), row))


_PROCESS_ROUTE_UNSET = object()
_process_route = _PROCESS_ROUTE_UNSET


def initialize_bound_route(env=None, *, platform='dy'):
    """Consume FD once at startup; subsequent consumers share one module instance."""
    global _process_route
    if _process_route is _PROCESS_ROUTE_UNSET:
        env = os.environ if env is None else env
        required = env.get('MEDIACRAWLER_PROXY_REQUIRED', '').lower() in ('1', 'true', 'yes')
        _process_route = load_route_from_env(env, account_id=env.get('MEDIACRAWLER_ACCOUNT_ID', ''), platform=platform, proxy_required=required)
    return _process_route


def obtain_route_ack(snapshot, *, env=None, timeout=5.0, previous_ack=None):
    """Request App authorization on inherited pipes before any network I/O."""
    if not snapshot.managed:
        return None
    env = os.environ if env is None else env
    try:
        read_fd = int(env['MEDIACRAWLER_ROUTE_ACK_FD'])
        write_fd = int(env['MEDIACRAWLER_PROXY_RECEIPT_FD'])
        if (min(read_fd, write_fd) < 3 or type(timeout) not in (int,float) or not math.isfinite(timeout) or not 0 < timeout <= 5
                or fcntl.fcntl(read_fd,fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDONLY
                or fcntl.fcntl(write_fd,fcntl.F_GETFL) & os.O_ACCMODE != os.O_WRONLY
                or not stat.S_ISFIFO(os.fstat(read_fd).st_mode) or not stat.S_ISFIFO(os.fstat(write_fd).st_mode)):
            _error()
        request = dict(type='route_ack', operation_id=snapshot.operation_id, owner_id=snapshot.owner_id,
            lease_version=snapshot.lease_version, snapshot_digest=snapshot.snapshot_digest,
            context_id=snapshot.context_id)
        if previous_ack is not None:
            request = dict(type='route_renew', operation_id=uuid4().hex, route_operation_id=snapshot.operation_id, owner_id=snapshot.owner_id, lease_version=previous_ack['lease_version'])
        os.write(write_fd, (json.dumps(request, allow_nan=False) + '\n').encode())
        deadline = time.monotonic()+timeout
        raw = bytearray()
        with selectors.DefaultSelector() as poll:
            poll.register(read_fd,selectors.EVENT_READ)
            while len(raw) < 4096:
                remaining=deadline-time.monotonic()
                if remaining <= 0 or not poll.select(remaining):
                    _error('PROXY_UNAVAILABLE')
                chunk = os.read(read_fd, 1)
                if chunk == b'\n':
                    return snapshot.require_managed_ack(json.loads(raw), lease_version=snapshot.lease_version if previous_ack is None else previous_ack['lease_version']+1)
                if not chunk:
                    break
                raw.extend(chunk)
        _error()
    except (KeyError, ValueError, OSError, TypeError):
        _error('PROXY_REVISION_MISMATCH')


def route_health_key(snapshot, *, operation_identity=''):
    if snapshot.route_mode in {'direct_degraded','legacy_direct'}:
        if snapshot.observed_exit_ip:
            return 'service-direct.'+hashlib.sha256(snapshot.observed_exit_ip.encode()).hexdigest()[:32]+'.'+str(snapshot.exit_generation)
        identity = snapshot.operation_id or operation_identity
        if not identity:
            _error('PROXY_CONFIG_INVALID')
        return 'service-unobserved.'+hashlib.sha256(identity.encode()).hexdigest()[:32]
    return snapshot.proxy_id


class BoundProxySession:
    """A frozen route with one live browser context and a validated receipt."""
    def __init__(self, snapshot, *, echo_url=None, budget_id=None, stop_checker=None,
                 ttl=None, max_calls=None, verify=True, http_client_factory=None,
                 policy=None, maintenance_only=False, trial_id=None, reuse_existing_policy=False,
                 account_policy=None, login_bootstrap=False, ack=None, lease_renewer=None, authority_owner=False,
                 investigation_collection=False):
        self.snapshot = snapshot
        self.authority = None
        if not authority_owner and (os.getenv('MEDIACRAWLER_DY_BROWSER_ENGINE') == 'camoufox'
                or os.getenv('MEDIACRAWLER_REQUEST_AUTHORITY_FD')):
            from tools.request_authority import AuthorityClient
            self.authority = AuthorityClient(snapshot)
        # Managed routes are unusable until the App's redacted ACK has been
        # validated.  This fail-closed check also prevents callers from
        # falling through to an unmanaged automatic proxy pool.
        if ack is not None and (not isinstance(ack,dict) or type(ack.get('lease_version')) is not int or ack['lease_version'] < snapshot.lease_version):
            _error('PROXY_REVISION_MISMATCH')
        self._lease_ack = self.snapshot.require_managed_ack(ack, lease_version=ack.get('lease_version')) if ack is not None else obtain_route_ack(snapshot)
        self._lease_renewer = lease_renewer
        self._authority_owner = authority_owner
        self._lease_lock = threading.RLock()
        if self.authority:
            self.authority.call('initialize')
        if trial_id is not None and not isinstance(trial_id, str):
            _error()
        self._trial_id = trial_id
        if type(login_bootstrap) is not bool:
            _error()
        effective_trial_id = trial_id if trial_id is not None else os.getenv('MEDIACRAWLER_PROXY_TRIAL_ID', '')
        login_bootstrap = login_bootstrap or snapshot.login_bootstrap
        if login_bootstrap and not effective_trial_id and not (snapshot.managed and snapshot.login_bootstrap):
            _error()
        self._login_bootstrap = login_bootstrap
        if type(maintenance_only) is not bool or type(investigation_collection) is not bool:
            _error()
        if snapshot.local_direct_pinned and (not snapshot.managed or snapshot.route_mode != 'legacy_direct'
                or not snapshot.safety_db_path or maintenance_only or effective_trial_id or login_bootstrap
                or snapshot.recovery_claim):
            _error()
        self.pinned_context_active = False
        self.maintenance_only = maintenance_only
        self._maintenance_ip = None
        self.echo_url = fixed_echo_url(echo_url or os.getenv('MEDIACRAWLER_PROXY_ECHO_URL', ''))
        try:
            ttl = float(ttl if ttl is not None else os.getenv('MEDIACRAWLER_PROXY_PROBE_TTL', '300'))
            max_calls = int(max_calls if max_calls is not None else os.getenv('MEDIACRAWLER_PROXY_PROBE_MAX_CALLS', '96'))
        except (ValueError, TypeError):
            _error()
        if not math.isfinite(ttl) or not 0 < ttl <= 300 or verify is False:
            _error()
        self._budget_identity = budget_id or os.getenv('MEDIACRAWLER_PROXY_PROBE_BUDGET_ID', '')
        self._health_operation_identity = snapshot.operation_id or uuid4().hex
        self.guard = ProbeGuard(snapshot, max_calls=max_calls, ttl=ttl)
        if self.authority:
            from tools.request_authority import RemoteBudget
            self.budget = RemoteBudget(self.authority)
        else:
            # Ordinary investigations record every required exit check across children.
            # Their length and number of browser contexts are determined by the job.
            ordinary = not (effective_trial_id or login_bootstrap or snapshot.recovery_claim)
            count_only = investigation_collection and ordinary
            window = None
            if snapshot.managed and ordinary and not maintenance_only and not count_only:
                heartbeat_slots = min(PROBE_CATEGORY_LIMITS['tick'][2], max(1, (max_calls - 4) // 2))
                window = min(3600, min(ttl, 275) * 0.9 * heartbeat_slots)
            self.budget = SharedProbeBudget(snapshot.scheduler_db_path, self._budget_identity,
                max_calls=max_calls, window_seconds=window, count_only=count_only)
        self.stop_checker = stop_checker
        self.verify = verify
        self._http_client_factory = http_client_factory or httpx.AsyncClient
        if type(reuse_existing_policy) is not bool:
            _error()
        self._reuse_existing_policy = reuse_existing_policy
        if account_policy is not None and (not isinstance(account_policy, dict)
                or set(account_policy) != {'min_interval', 'per_minute'}):
            _error('SCHEDULER_POLICY_CONFLICT')
        self._account_policy = dict(account_policy) if account_policy is not None else None
        self._policy = policy
        self.receipt = None
        self.context = None
        self.context_id = None
        self._probe_lock = asyncio.Lock()
        self._periodic_task = None
        self._stopped = None
        self._on_probe_page = None
        self._gate = None
        self._background_tasks = set()
        self._browser_closed = False
        self._opened_context = None
        self._physical_context_closed = False
        self._echo_context_handler = None
        self._receipt_delivered = False
        self._browser_validation_task = None
        self.trial_limits = None
        if self.authority:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            def lost_authority():
                self._stopped = self._stopped or 'PROXY_UNAVAILABLE'
                if loop is not None and not loop.is_closed():
                    loop.call_soon_threadsafe(self._authority_lost)
            self.authority.on_disconnect = lost_authority

    def _accept_authority_ticket(self, result):
        if not self.snapshot.managed:
            return
        if not isinstance(result, dict) or set(result) != {'ack'} or not isinstance(result['ack'], dict):
            _error('PROXY_REVISION_MISMATCH')
        ack = result['ack']
        version = ack.get('lease_version')
        with self._lease_lock:
            previous = self._lease_ack
            if type(version) is not int or version < previous['lease_version']:
                _error('PROXY_REVISION_MISMATCH')
            checked = self.snapshot.require_managed_ack(ack, lease_version=version)
            if version == previous['lease_version'] and checked['expires_at'] != previous['expires_at']:
                _error('PROXY_REVISION_MISMATCH')
            if version > previous['lease_version'] and checked['expires_at'] <= previous['expires_at']:
                _error('PROXY_REVISION_MISMATCH')
            self._lease_ack = checked

    def _next_probe_delay(self):
        pause = self.guard.ttl
        if self.snapshot.managed:
            expires = self._lease_ack['expires_at']
            # At the resource deadline there is no later ticket to renew.
            lead = 0 if expires == self.snapshot.expires_at else 25
            pause = min(pause, max(1, expires - time.time() - lead))
        return pause

    async def check_stop_async(self):
        if self.authority:
            if self._stopped:
                _error(self._stopped)
            self.snapshot.require_not_expired(allow_unknown=True)
            self._accept_authority_ticket(await self.authority.acall('check_stop'))
            if self.stop_checker:
                result = await asyncio.to_thread(self.stop_checker)
                if result:
                    _error(result if isinstance(result, str) else 'PROXY_UNAVAILABLE')
        else:
            self.check_stop()

    async def _validate_browser_safety_async(self):
        if self.authority:
            if self._stopped:
                _error(self._stopped)
            if self._browser_closed:
                _error('PROXY_UNAVAILABLE')
            task = self._browser_validation_task
            if task is not None and task.done():
                self._browser_validation_task = None
                task = None
            if task is None:
                task = asyncio.create_task(self.authority.acall('browser_validate'))
                self._browser_validation_task = task
            try:
                # Coalesce only overlapping validations. No decision is cached
                # after completion, so the next wave reads current pause state.
                await asyncio.shield(task)
                # Another guard may stop this session while validation waits.
                # Do not let an earlier successful decision revive traffic.
                if self._stopped:
                    _error(self._stopped)
                if self._browser_closed:
                    _error('PROXY_UNAVAILABLE')
            except CollectionRouteError as exc:
                if exc.code == 'SCHEDULER_DATABASE_BUSY' and not self._stopped:
                    # Preserve the owner's exhausted contention cause through
                    # the guard's page teardown and subsequent provenance check.
                    self._stopped = exc.code
                raise
            finally:
                if task.done() and self._browser_validation_task is task:
                    self._browser_validation_task = None
        else:
            self._validate_browser_safety()

    def check_stop(self):
        if self.authority:
            if self._stopped:
                _error(self._stopped)
            self.snapshot.require_not_expired(allow_unknown=True)
            self._accept_authority_ticket(self.authority.call('check_stop'))
            if self.stop_checker:
                result = self.stop_checker()
                if result:
                    _error(result if isinstance(result, str) else 'PROXY_UNAVAILABLE')
            return
        if self.snapshot.managed:
            with self._lease_lock:
                if self._lease_ack['expires_at'] <= time.time() and not self._lease_renewer:
                    _error('PROXY_UNAVAILABLE')
                expires = self._lease_ack['expires_at']
                if expires - time.time() < 30 and expires != self.snapshot.expires_at:
                    previous = self._lease_ack
                    renewed = self._lease_renewer(previous) if self._lease_renewer else obtain_route_ack(self.snapshot, previous_ack=previous)
                    if type(renewed.get('lease_version')) is not int or renewed['lease_version'] <= previous['lease_version']:
                        _error('PROXY_REVISION_MISMATCH')
                    self._lease_ack = self.snapshot.require_managed_ack(renewed, lease_version=renewed['lease_version'])
        if self._stopped:
            _error(self._stopped)
        self.snapshot.require_not_expired(allow_unknown=True)
        try:
            row = self._read_route_health()
            if row and not self.maintenance_only:
                _error(row[0])
        except sqlite3.Error:
            if self._authority_owner:
                raise
            _error('PROXY_UNAVAILABLE')
        if self.stop_checker:
            result = self.stop_checker()
            if result:
                _error(result if isinstance(result, str) else 'PROXY_UNAVAILABLE')

    def _read_route_health(self):
        # This exact SELECT has no side effects. Certify retry only after its
        # private connection has closed; renewal above is a separate write.
        db = self.budget._connect()
        error = None
        try:
            row = db.execute(
                'SELECT stop_code FROM collection_route_health WHERE proxy_id=? AND config_revision=?',
                (self._health_key(), self.snapshot.config_revision),
            ).fetchone()
        except sqlite3.Error as exc:
            error = exc
        finally:
            db.close()
        if error is not None:
            error.reservation_step = 'health_read'
            error.reservation_rolled_back = True
            raise error
        return row

    def _event(self, code, receipt=None):
        event = dict(schema_version=1, code=code, proxy_id=self.snapshot.proxy_id,
                     config_revision=self.snapshot.config_revision, account_id=self.snapshot.account_id,
                     observed_exit_ip=receipt.ip if receipt else None,
                     observed_at=receipt.observed_at if receipt else time.time())
        print('COLLECTION_ROUTE_EVENT ' + json.dumps(event, separators=(',', ':'), allow_nan=False), flush=True)
        if self.snapshot.managed and code != 'ROUTE_OBSERVED':
            try:
                fd=int(os.environ['MEDIACRAWLER_PROXY_RECEIPT_FD'])
                data=(json.dumps({'type':'route_fault','event':event},allow_nan=False)+'\n').encode()
                os.set_blocking(fd,False)
                os.write(fd,data)
            except (OSError,ValueError,KeyError):
                pass

    def _health_key(self):
        if self.snapshot.route_mode in {'direct_degraded','legacy_direct'}:
            return route_health_key(self.snapshot, operation_identity=self._health_operation_identity)
        return self.snapshot.proxy_id

    def fail(self, code):
        recoverable = {'PROXY_CONNECTION_REFUSED', 'PROXY_TRANSPORT_FAILED'}
        code = CollectionRouteError(code).code
        # A late transport exception must not erase a prior safety/unknown stop.
        if self._stopped and self._stopped not in recoverable:
            code = self._stopped
        if self.authority:
            try:
                code = CollectionRouteError(self.authority.call('fail', dict(code=code))).code
            except CollectionRouteError as error:
                code = error.code
            if self._stopped and self._stopped not in recoverable:
                code = self._stopped
            self._stopped = code
            if code in {'PROXY_AUTH_FAILED','PROXY_CONNECTION_REFUSED','PROXY_TRANSPORT_FAILED','PROXY_EXPIRED','PROXY_EXIT_CHANGED'}:
                self._event(code)
            return CollectionRouteError(code)
        transport = code in {'PROXY_AUTH_FAILED','PROXY_CONNECTION_REFUSED','PROXY_TRANSPORT_FAILED','PROXY_EXPIRED','PROXY_EXIT_CHANGED'}
        if transport or (not self.snapshot.managed and not self.maintenance_only):
            try:
                with self.budget._connect() as db:
                    # Selection and write share the write transaction. Another
                    # process's hard stop wins over a delayed transport failure.
                    db.execute("""INSERT INTO collection_route_health VALUES(?,?,?)
                        ON CONFLICT(proxy_id,config_revision) DO UPDATE SET stop_code=excluded.stop_code
                        WHERE collection_route_health.stop_code IN
                            ('PROXY_TRANSPORT_FAILED','PROXY_CONNECTION_REFUSED')""",
                        (self._health_key(), self.snapshot.config_revision, code))
                    code = db.execute('SELECT stop_code FROM collection_route_health WHERE proxy_id=? AND config_revision=?',
                        (self._health_key(), self.snapshot.config_revision)).fetchone()[0]
            except sqlite3.Error as error:
                code = ('SCHEDULER_DATABASE_BUSY' if
                    getattr(error, 'sqlite_errorcode', 0) & 255 == sqlite3.SQLITE_BUSY
                    else 'PROXY_UNAVAILABLE')
            if self._stopped and self._stopped not in recoverable:
                code = self._stopped
            self._event(code)
        self._stopped = code
        return CollectionRouteError(code)

    async def open_context(self, context, context_id=None, on_probe_page=None):
        await self.check_stop_async()
        if self.context is not None:
            _error()
        if self.authority:
            loop = asyncio.get_running_loop()
            def lost_authority():
                self._stopped = self._stopped or 'PROXY_UNAVAILABLE'
                if not loop.is_closed():
                    loop.call_soon_threadsafe(self._authority_lost)
            self.authority.on_disconnect = lost_authority
        self.context, self.context_id = context, self.snapshot.context_id if self.snapshot.managed else context_id or uuid4().hex
        self._opened_context = context
        self._physical_context_closed = False
        self._on_probe_page = on_probe_page
        # Login document/resource filtering belongs to the verified Firefox
        # policy. The proxy layer checks route safety without debiting page
        # resources from the business-request budget.
        if callable(getattr(context, 'route', None)) and not self._login_bootstrap:
            # Chromium's implicit favicon request is context-level; page.route
            # alone does not intercept it. Keep an echo-origin-only deny guard.
            parsed_echo = urlsplit(self.echo_url)
            echo_origin = parsed_echo.scheme + '://' + parsed_echo.netloc
            self._echo_pattern = '**/*'
            async def context_echo_only(route):
                request = route.request
                try:
                    is_probe = getattr(request.frame.page, '_collection_proxy_probe', False)
                except Exception:
                    is_probe = False
                if not is_probe and not request.url.startswith(echo_origin + '/'):
                    if self.snapshot.managed:
                        try:
                            await self._validate_browser_safety_async()
                        except (CollectionRouteError, RuntimeError, sqlite3.Error) as exc:
                            reason=getattr(self,'_reservation_stop_reason',None) or ('BOUND_REQUEST_GUARD' if isinstance(exc,CollectionRouteError) else 'BOUND_DATABASE_GUARD' if isinstance(exc,sqlite3.Error) else 'BOUND_RUNTIME_GUARD')
                            self.record_browser_guard_stop(reason)
                            await route.abort()
                            self._stop_background(exc.code if isinstance(exc, CollectionRouteError) else None)
                            return
                    # Preserve later document/page guards and route handlers.
                    await route.fallback()
                    return
                if not is_probe or request.url != self.echo_url or request.method != 'GET' or request.redirected_from is not None:
                    await route.abort()
                    return
                await self._continue_echo(route)
            self._echo_context_handler = context_echo_only
            await context.route(self._echo_pattern, context_echo_only)
        try:
            if self.snapshot.local_direct_pinned:
                if self.authority is None:
                    _error('PROXY_UNAVAILABLE')
                self._native_echo_guard()
                from tools.request_authority import RemoteGate
                result = await self.authority.acall('authorize_pinned_context')
                if not isinstance(result, dict) or set(result) != {'trial_enabled'} or result['trial_enabled'] is not False:
                    _error('PROXY_REVISION_MISMATCH')
                self.authorize_pinned_context(self.context_id)
                self._gate = RemoteGate(self.authority, stop_checker=self.check_stop_async)
                if not _emit_pinned_context(self.snapshot, closed=False):
                    _error('SUPPLEMENT_DEFERRED')
            else:
                await self._probe('open')
        except CollectionRouteError as exc:
            self._stopped = exc.code
            raise
        if not self.maintenance_only:
            self._periodic_task = asyncio.create_task(self._periodic_probe())
        return self.receipt

    def confirm_context_closed(self, context):
        """Launcher calls only after physical context and driver teardown."""
        if self._opened_context is None:
            return False
        if context is not self._opened_context or not self._browser_closed or self.context is not None:
            _error('PROXY_UNAVAILABLE')
        self._physical_context_closed = True
        return True

    async def reopen_after_context_closed(self):
        """Reuse one operation/channel for an explicit persisted-profile check."""
        if (self.snapshot.local_direct_pinned or not self._physical_context_closed or not self._browser_closed or self.context is not None
                or self._periodic_task is not None or any(not task.done() for task in self._background_tasks)):
            _error('PROXY_UNAVAILABLE')
        await self.check_stop_async()
        self._opened_context = None
        self._physical_context_closed = False
        self._browser_closed = False
        self.receipt = None
        self._gate = None
        self._receipt_delivered = False
        self._on_probe_page = None

    async def close(self):
        self._browser_closed=True
        if self.pinned_context_active:
            self.revoke_pinned_context()
            if self.authority:
                try:
                    await self.authority.acall('close_pinned_context')
                except CollectionRouteError:
                    pass  # Disconnected children cannot obtain further grants.
                finally:
                    _emit_pinned_context(self.snapshot, closed=True)
        if self.receipt is not None and not self.maintenance_only:
            emit_probe_receipt(self.snapshot, self.receipt, closed=True)
        task, self._periodic_task = self._periodic_task, None
        if task and task is not asyncio.current_task():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        current = asyncio.current_task()
        closing_tasks = [task for task in self._background_tasks if task is not current]
        for background_task in closing_tasks:
            background_task.cancel()
        if closing_tasks:
            await asyncio.gather(*closing_tasks, return_exceptions=True)
        self._background_tasks.difference_update(closing_tasks)
        # Keep the echo-origin deny guard until the browser actually closes.
        # Removing it first lets a delayed browser favicon escape during teardown.
        self.context = None
        self.receipt = None

    def _spawn_background(self, coroutine):
        task = asyncio.create_task(coroutine)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def record_browser_guard_stop(self, reason):
        if reason not in BROWSER_GUARD_REASONS or getattr(self,'_browser_guard_first_reason',None):
            return
        self._browser_guard_first_reason=reason
        emit_browser_guard_stopped(self.snapshot,reason)

    def _authority_lost(self):
        self._stopped = self._stopped or 'PROXY_UNAVAILABLE'
        if self.context is not None and not self._browser_closed:
            self._spawn_background(self._close_for_authority_loss())

    async def _close_for_authority_loss(self):
        try:
            await self.context.close()
        finally:
            self._browser_closed = True

    def _stop_background(self, reason=None):
        if reason is not None:self.record_browser_guard_stop(reason)
        # Admission and cooldown stops are local safety decisions.
        if self._stopped is None:
            self._stopped = reason if reason in {
                'PROXY_TRANSPORT_FAILED', 'PROXY_CONNECTION_REFUSED',
            } else 'PROXY_UNAVAILABLE'
        if self.context is not None:
            self._spawn_background(self._close_for_stop())

    async def _close_for_stop(self):
        # Close pages, not context: its patched close owns session task cleanup.
        for page in list(self.context.pages):
            try:
                await page.close()
            except Exception:
                pass

    def _validate_browser_safety(self):
        """Fence rendering traffic without consuming business request budgets."""
        self._reservation_stop_reason=None
        if self.authority:
            if self._browser_closed:
                _error('PROXY_UNAVAILABLE')
            self.authority.call('browser_validate')
            return
        if self._browser_closed:
            _error('PROXY_UNAVAILABLE')
        self.check_stop()
        now = time.time()
        fence = self._safety_fence()
        from tools.persistent_request_gate import reservation_transaction, validate_safety_connection
        with reservation_transaction(self.budget._connect(), fence) as db:
            try:
                validate_safety_connection(db, fence, now)
            except RuntimeError as exc:
                if str(exc) != 'ACCOUNT_CHALLENGE':
                    raise
                self._reservation_stop_reason = 'SHARED_ADMISSION_GUARD'
                _error('PROXY_UNAVAILABLE')
            for scope in self.snapshot.scope_ids:
                cooldown=db.execute('SELECT cooldown_until FROM request_scheduler_state WHERE platform=?',(scope,)).fetchone()
                if cooldown and cooldown[0]>now:
                    self._reservation_stop_reason='SHARED_COOLDOWN_GUARD'
                    _error('PROXY_UNAVAILABLE')

    async def _periodic_probe(self):
        try:
            while True:
                await asyncio.sleep(self._next_probe_delay())
                if self.snapshot.local_direct_pinned:
                    await self.check_stop_async()
                    await self._validate_browser_safety_async()
                else:
                    await self._probe('tick')
        except asyncio.CancelledError:
            raise
        except CollectionRouteError as exc:
            self._stopped = exc.code
            if self.context:
                self.record_browser_guard_stop('PERIODIC_PROBE_GUARD')
                await self.context.close()

    def _native_echo_guard(self):
        strict = self.authority is not None or os.getenv('MEDIACRAWLER_DY_BROWSER_ENGINE') == 'camoufox'
        native = (getattr(self.context, '_navigation_policy_guard_ready', False) is True
                  and getattr(self.context, '_collection_native_echo_guard_url', None) == self.echo_url)
        if strict and not native:
            _error('PROXY_UNAVAILABLE')
        return native

    async def _continue_echo(self, route):
        if self._native_echo_guard():
            # Firefox Juggler's header override suppresses native proxy auth.
            # The verified extension strips origin credentials before send.
            await route.continue_()
        else:
            # Test/standalone non-Camoufox contexts retain the old public API
            # contract; no production Camoufox path may take this branch.
            headers = {key: value for key, value in route.request.headers.items()
                       if key.lower() not in ('cookie', 'authorization', 'proxy-authorization')}
            await route.continue_(headers=headers)

    async def _browser_sample(self):
        self._native_echo_guard()
        previous_pending = getattr(self.context, '_collection_proxy_probe_pending', False)
        self.context._collection_proxy_probe_pending = True
        try:
            page = await self.context.new_page()
            page._collection_proxy_probe = True
        except Exception:
            raise CollectionRouteError('PROXY_UNAVAILABLE') from None
        finally:
            self.context._collection_proxy_probe_pending = previous_pending
        try:
            # Firefox exposes new_cdp_session on the shared Playwright API but
            # cannot execute Chromium CDP. The exact page route below guards
            # both echo traffic and implicit/favicon subresources.
            # Mark the page before any navigation so business document guards can
            # explicitly identify this page without widening business allowlists.
            page._collection_proxy_probe = True
            if self._on_probe_page:
                result = self._on_probe_page(page)
                if hasattr(result, '__await__'):
                    await result

            async def echo_only(route):
                request = route.request
                # Exact URL + no redirects; abort subresources and background JS.
                if request.url != self.echo_url or request.method != 'GET' or request.redirected_from is not None:
                    await route.abort()
                    return
                await self._continue_echo(route)
            await page.route('**/*', echo_only)
            # A real browser fetch from about:blank avoids registering echo as
            # a visited storage origin. Exact native header filtering preserves
            # Firefox proxy challenge auth; no Playwright header override is used.
            # Echo explicitly allows CORS from null; no API transport substitute
            # or browser security bypass is used.
            sample = await asyncio.wait_for(page.evaluate("""async url => {
                const response = await fetch(url, {mode: 'cors', credentials: 'omit',
                    redirect: 'error', cache: 'no-store'});
                if (response.status !== 200) return {status: response.status, body: ''};
                const reader = response.body.getReader();
                const chunks = []; let size = 0;
                while (true) {
                    const chunk = await reader.read();
                    if (chunk.done) break;
                    size += chunk.value.byteLength;
                    if (size > 1024) { await reader.cancel(); return {status: 0, body: ''}; }
                    chunks.push(chunk.value);
                }
                const body = new Uint8Array(size); let offset = 0;
                for (const chunk of chunks) {body.set(chunk, offset); offset += chunk.byteLength;}
                return {status: response.status, body: new TextDecoder('utf-8', {fatal: true}).decode(body)};
            }""", self.echo_url), timeout=BROWSER_ECHO_TIMEOUT_SECONDS)
            if not isinstance(sample, dict) or set(sample) != {'status', 'body'} or sample['status'] != 200:
                _error('PROXY_AUTH_FAILED' if isinstance(sample, dict) and sample.get('status') == 407 else 'PROXY_UNAVAILABLE')
            return parse_exit_sample(sample['body'])
        except CollectionRouteError:
            raise
        except Exception as exc:
            # Chromium reports rejected proxy credentials before a Response.
            # Match only documented network auth codes, not generic tunnel errors.
            text = str(exc)
            auth_failed = any(code in text for code in (
                'ERR_INVALID_AUTH_CREDENTIALS', 'ERR_PROXY_AUTH_REQUESTED',
                'ERR_PROXY_AUTH_UNSUPPORTED', 'ERR_MISSING_AUTH_CREDENTIALS'))
            raise CollectionRouteError('PROXY_AUTH_FAILED' if auth_failed else 'PROXY_UNAVAILABLE') from None
        finally:
            try:
                await page.close()
            except Exception:
                pass  # Outer context owner closes it; preserve safe probe error.

    async def _http_sample(self):
        try:
            async with self._http_client_factory(proxy=self.snapshot.httpx_proxy(), trust_env=False,
                                                 verify=self.verify, follow_redirects=False, timeout=10) as client:
                response = await client.get(self.echo_url, headers={
                    'Accept': 'application/json,text/plain',
                    'User-Agent': 'ZhanyunProxyProbe/1.0',
                })
            if response.status_code != 200:
                _error('PROXY_AUTH_FAILED' if response.status_code == 407 else 'PROXY_UNAVAILABLE')
            return parse_exit_sample(response.content)
        except CollectionRouteError:
            raise
        except httpx.HTTPError as exc:
            code = transport_error_code(exc, managed=self.snapshot.managed)
            cause, number = _probe_transport_cause(exc)
            logging.getLogger(__name__).warning(
                "EXIT_PROBE_HTTP_FAILURE code=%s cause=%s errno=%s%s",
                code, cause, number if type(number) is int and -4095 <= number <= 4095 else "unknown",
                _probe_tls_diagnostics(exc) if cause == "tls" else "",
            )
            error_type = _EchoTLSDisconnect if _is_echo_tls_disconnect(exc) else CollectionRouteError
            raise error_type(code) from None
        except Exception:
            raise CollectionRouteError('PROXY_UNAVAILABLE') from None

    async def _reserve_probe_pairs(self, category):
        options = dict(category=category, use_remaining=self._login_bootstrap and category == 'open')
        if self.authority:
            return await self.authority.acall('probe_reserve', options)
        return self.budget.reserve(**options)

    async def _sample_probe_pair(self, category):
        previous_browser_ip = None
        for attempt in range(2):
            if attempt:
                await asyncio.sleep(ECHO_DISCONNECT_RETRY_DELAY_SECONDS)
                await self.check_stop_async()
                # The failed pair remains charged. Reserve both fresh sends,
                # including through the authority in production Camoufox runs.
                pairs = await self._reserve_probe_pairs(category)
                if type(pairs) is not int or pairs != 1:
                    _error('PROXY_UNAVAILABLE')
            if not self.authority and not self.budget.count_only and self.budget.window_seconds is None:
                self.guard.reserve_pair()
            try:
                browser_ip = await self._browser_sample()
            except CollectionRouteError as browser_error:
                if browser_error.code == 'PROXY_AUTH_FAILED' and not self.snapshot.managed:
                    raise browser_error from None
                if browser_error.code in {'PROXY_UNAVAILABLE', 'PROXY_AUTH_FAILED'}:
                    # Diagnose browser failure with the already-charged HTTP
                    # send, but do not turn a browser failure into an EOF retry.
                    try:
                        await self._http_sample()
                    except CollectionRouteError as http_error:
                        if http_error.code in {'PROXY_AUTH_FAILED', 'PROXY_CONNECTION_REFUSED', 'PROXY_TRANSPORT_FAILED'}:
                            raise CollectionRouteError(http_error.code) from None
                    if browser_error.code == 'PROXY_AUTH_FAILED':
                        raise CollectionRouteError('PROXY_UNAVAILABLE') from None
                raise browser_error from None
            if previous_browser_ip is not None and browser_ip != previous_browser_ip:
                _error('PROXY_EXIT_CHANGED')
            previous_browser_ip = browser_ip
            try:
                http_ip = await self._http_sample()
            except _EchoTLSDisconnect:
                if attempt:
                    raise
                logging.getLogger(__name__).warning(
                    'EXIT_PROBE_RETRY cause=tls_eof retry=1 max_retries=1')
                continue
            return browser_ip, http_ip

    async def _probe(self, category):
        try:
            return await self._probe_locked(category)
        except CollectionRouteError as exc:
            if self.authority:
                await asyncio.to_thread(self.fail, exc.code)
            else:
                self.fail(exc.code)
            raise

    async def _probe_locked(self, category):
        async with self._probe_lock:
            await self.check_stop_async()
            if self.context is None:
                _error('PROXY_UNAVAILABLE')
            pairs = await self._reserve_probe_pairs(category)
            # The shared reservation already charged the full attempt, including
            # both sends. A second lifetime debit here would stop healthy runs.
            if type(pairs) is not int or pairs not in (1, 2) or (pairs == 2 and category != 'open'):
                _error('PROXY_UNAVAILABLE')
            for _ in range(pairs):
                browser_ip, http_ip = await self._sample_probe_pair(category)
                if self.maintenance_only:
                    if browser_ip != http_ip or (self._maintenance_ip is not None and self._maintenance_ip != browser_ip):
                        _error('PROXY_EXIT_CHANGED')
                    self._maintenance_ip = browser_ip
                    receipt = ProbeReceipt(self.snapshot.proxy_id, self.snapshot.config_revision,
                                           self.context_id, browser_ip, time.time(),
                                           self.snapshot.exit_generation)
                    # Observe safely without resetting historical baseline/stop.
                    event_code = ('PROXY_EXIT_CHANGED' if self.snapshot.observed_exit_ip is not None
                                  and self.snapshot.observed_exit_ip != browser_ip else 'ROUTE_OBSERVED')
                    self._event(event_code, receipt)
                else:
                    receipt = self.guard.confirm_pair(self.context_id, browser_ip, http_ip)
                    if self.authority:
                        await self.authority.acall('probe_confirm', dict(ip=receipt.ip))
                    else:
                        self.budget.confirm_baseline(self.snapshot, receipt.ip)
                    self._event('ROUTE_OBSERVED', receipt)
                    self._receipt_delivered = emit_probe_receipt(self.snapshot, receipt)
                self.receipt = receipt
            if not self.maintenance_only and (self.snapshot.expires_at is not None or self.snapshot.managed_direct):
                self._gate = await asyncio.to_thread(self._make_gate) if self.authority else self._make_gate()
                if self.trial_limits is None and not self.authority:
                    from tools.trial_limits import from_env
                    try:
                        trial_env = None if self._trial_id is None else {
                            **os.environ, 'MEDIACRAWLER_PROXY_TRIAL_ID': self._trial_id}
                        self.trial_limits = from_env(self.snapshot.scheduler_db_path, env=trial_env)
                    except RuntimeError:
                        _error('PROBE_BUDGET_EXHAUSTED')
            return self.receipt

    def _safety_fence(self):
        if not self.snapshot.safety_db_path:
            return None
        fence = dict(db_path=self.snapshot.safety_db_path, exit_ip=self.snapshot.observed_exit_ip,
            account_id=self.snapshot.account_id, generation=self.snapshot.exit_generation,
            operation_id=self.snapshot.operation_id, ttl=300, recovery_claim=self.snapshot.recovery_claim, owner_id=self.snapshot.owner_id)
        if self.snapshot.local_direct_pinned:
            fence.update(local_direct_pinned=True, binding_revision=self.snapshot.binding_revision,
                         pinned_observed_at=self.snapshot.observed_exit_at)
        return fence

    def authorize_pinned_context(self, context_id):
        if (not self.snapshot.local_direct_pinned or self._browser_closed or self._stopped
                or context_id != self.snapshot.context_id):
            _error('PROXY_UNAVAILABLE')
        self.context_id = context_id
        self.pinned_context_active = True

    def revoke_pinned_context(self):
        self.pinned_context_active = False
        self._gate = None

    def business_scopes(self):
        if self.snapshot.local_direct_pinned:
            if not self.pinned_context_active or self._browser_closed or self._stopped:
                _error('PROXY_UNAVAILABLE')
            return self.snapshot.scope_ids
        return self.guard.require_business(self.receipt, self.context_id)

    def _make_gate(self):
        if self.authority:
            from dataclasses import asdict
            from tools.request_authority import RemoteGate, RemoteTrial
            self.business_scopes()
            result = self.authority.call('make_gate', dict(receipt=asdict(self.receipt)))
            self.trial_limits = RemoteTrial(self.authority) if result['trial_enabled'] else None
            return RemoteGate(self.authority, stop_checker=self.check_stop_async)
        from tools.persistent_request_gate import RequestScheduler, MultiScopeGate, configured_gate
        if self._reuse_existing_policy:
            scopes = self.business_scopes()
            try:
                with self.budget._connect() as db:
                    rows = dict(db.execute('SELECT platform,limits_json FROM request_scheduler_policy'))
                if 'dy' not in rows:
                    _error('SCHEDULER_POLICY_CONFLICT')
                baseline = json.loads(rows['dy'])
                if not isinstance(baseline, list) or len(baseline) != 4:
                    _error('SCHEDULER_POLICY_CONFLICT')
                for scope in scopes:
                    if scope in rows:
                        limits = json.loads(rows[scope])
                    elif scope.startswith('dy:service_exit:') and self.snapshot.route_mode=='direct_degraded':
                        limits=[max(9.0,baseline[0]),min(6,baseline[1]),baseline[2],baseline[3]]
                    elif scope.startswith('dy:account:'):
                        # A new account may have stricter slow-mode limits than
                        # globaldy. Never silently assign it the global quota.
                        fallback = self._account_policy
                        if (fallback is None or type(fallback['per_minute']) is not int
                                or fallback['per_minute'] < 1
                                or type(fallback['min_interval']) not in (int, float)
                                or not math.isfinite(fallback['min_interval'])
                                or fallback['min_interval'] < 0):
                            _error('SCHEDULER_POLICY_CONFLICT')
                        limits = [max(baseline[0], fallback['min_interval']),
                                  min(baseline[1], fallback['per_minute']), baseline[2], baseline[3]]
                    else:
                        limits = baseline
                    if not isinstance(limits, list) or len(limits) != 4:
                        _error('SCHEDULER_POLICY_CONFLICT')
                    RequestScheduler(self.snapshot.scheduler_db_path, platform=scope,
                        min_interval=limits[0], per_minute=limits[1], max_concurrency=limits[2],
                        media_interval=limits[3], replace_policy=False)
                return MultiScopeGate(self.snapshot.scheduler_db_path, scopes,
                                      stop_checker=self.check_stop, safety_fence=self._safety_fence())
            except (ValueError, sqlite3.Error, TypeError, OverflowError):
                raise CollectionRouteError('SCHEDULER_POLICY_CONFLICT') from None
        if self._policy is None:
            import config
            try:
                # Reuse the existing application's conservative env overrides;
                # snapshot DB is authoritative, existing dy policy is not erased.
                global_state = configured_gate(db_path=self.snapshot.scheduler_db_path,
                    min_interval=config.DY_REQUEST_MIN_INTERVAL, per_minute=config.DY_REQUESTS_PER_MINUTE,
                    max_concurrency=config.DY_REQUEST_CONCURRENCY, media_interval=config.DY_MEDIA_REQUEST_INTERVAL,
                    cooldown_seconds=config.DY_REQUEST_COOLDOWN_SECONDS, jitter=config.DY_PACING_JITTER).state
            except (ValueError, sqlite3.Error):
                raise CollectionRouteError('SCHEDULER_POLICY_CONFLICT') from None
            policy = dict(min_interval=global_state.min_interval, per_minute=global_state.per_minute,
                          max_concurrency=global_state.max_concurrency, media_interval=global_state.media_interval,
                          cooldown_seconds=global_state.cooldown_seconds)
            account_policy = {**policy, 'min_interval': config.DY_ACCOUNT_MIN_INTERVAL,
                              'per_minute': config.DY_ACCOUNT_REQUESTS_PER_MINUTE}
        else:
            policy = dict(self._policy)
            account_policy = policy
        scopes = self.business_scopes()
        if self.snapshot.route_mode == 'direct_degraded':
            account_policy = {**account_policy, 'min_interval': max(9.0, account_policy['min_interval']), 'per_minute': min(6, account_policy['per_minute'])}
        try:
            for scope in scopes:
                scope_policy = account_policy if scope.startswith('dy:account:') else policy
                if self.snapshot.route_mode=='direct_degraded' and scope.startswith('dy:service_exit:'):
                    scope_policy={**policy,'min_interval':max(9.0,policy['min_interval']),'per_minute':min(6,policy['per_minute'])}
                RequestScheduler(self.snapshot.scheduler_db_path, platform=scope,
                                 **scope_policy, replace_policy=scope.startswith('dy:account:'))
        except (ValueError, sqlite3.Error):
            raise CollectionRouteError('SCHEDULER_POLICY_CONFLICT') from None
        return MultiScopeGate(self.snapshot.scheduler_db_path, scopes, stop_checker=self.check_stop,
                              cooldown_seconds=policy['cooldown_seconds'], safety_fence=self._safety_fence())

    async def ensure_business(self):
        if self.maintenance_only:
            _error('PROXY_UNAVAILABLE')
        await self.check_stop_async()
        self.snapshot.require_not_expired()
        if self.context is None or (not self.snapshot.local_direct_pinned and self.receipt is None):
            _error('PROXY_UNAVAILABLE')
        if not self.snapshot.local_direct_pinned and time.time() - self.receipt.observed_at >= self.guard.ttl:
            await self._probe('boundary')
        self.business_scopes()
        return self._gate

    @asynccontextmanager
    async def slot(self, operation='api', *, timeout=60, max_wait=300):
        gate = await self.ensure_business()
        try:
            async with gate.slot(operation, timeout=timeout, max_wait=max_wait) as waited:
                await self.check_stop_async()
                self.business_scopes()
                if self.trial_limits is not None:
                    try:
                        if self.authority:
                            await self.authority.acall('trial_operation')
                        else:
                            self.trial_limits.reserve_operation()
                    except RuntimeError:
                        error = await asyncio.to_thread(self.fail, 'PROBE_BUDGET_EXHAUSTED') if self.authority else self.fail('PROBE_BUDGET_EXHAUSTED')
                        raise error from None
                yield waited
        except RuntimeError as exc:
            if str(exc)=='ACCOUNT_CHALLENGE':
                raise CollectionRouteError('PROXY_UNAVAILABLE') from None
            raise

    def enter_cooldown(self, reason, seconds=None):
        if self.maintenance_only:
            _error('PROXY_UNAVAILABLE')
        self.check_stop()
        if self._gate is None:
            _error('PROXY_UNAVAILABLE')
        self._gate.enter_cooldown(reason, seconds)

    def provenance(self, *, observation_id, source_task_id, source_batch_id, collected_at=None):
        if self.maintenance_only:
            _error('PROXY_UNAVAILABLE')
        self.check_stop()
        return collection_route_provenance(self.snapshot, self.receipt, observation_id=observation_id,
                                          source_task_id=source_task_id, source_batch_id=source_batch_id,
                                          collected_at=time.time() if collected_at is None else collected_at,
                                          context_id=self.context_id, pinned_context_active=self.pinned_context_active)

    async def provenance_async(self, *, observation_id, source_task_id, source_batch_id, collected_at=None):
        if self.maintenance_only:
            _error('PROXY_UNAVAILABLE')
        await self.check_stop_async()
        return collection_route_provenance(self.snapshot, self.receipt, observation_id=observation_id,
                                          source_task_id=source_task_id, source_batch_id=source_batch_id,
                                          collected_at=time.time() if collected_at is None else collected_at,
                                          context_id=self.context_id, pinned_context_active=self.pinned_context_active)
