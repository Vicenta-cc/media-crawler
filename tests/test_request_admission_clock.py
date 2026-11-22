"""Reservation accounting must not spend pacing time on admission checks."""

from contextlib import contextmanager
import json
import multiprocessing
import os
import sqlite3
import time

import pytest

from tools import authority_ledger
from tools import persistent_request_gate as gate


SCOPES = ['dy', 'dy:account:a', 'dy:proxy:p', 'dy:exit:192.0.2.1']


def register(db, clock):
    return [gate.RequestScheduler(db, platform=scope, min_interval=.1,
        per_minute=10, max_concurrency=1, media_interval=.2,
        clock=lambda: clock[0]) for scope in SCOPES]


def history(db):
    with sqlite3.connect(db) as connection:
        return [(scope, next_at, json.loads(times)) for scope, next_at, times in
            connection.execute('SELECT platform,next_allowed_at,request_times_json '
                               'FROM request_scheduler_state ORDER BY platform')]


def assert_no_debit(db):
    assert not history(db)
    with sqlite3.connect(db) as connection:
        assert connection.execute('SELECT count(*) FROM request_scheduler_leases').fetchone() == (0,)
        assert connection.execute('SELECT count(*) FROM crawler_authority_process_leases').fetchone() == (0,)


@pytest.mark.parametrize('operation', ['api', 'media'])
def test_identity_check_time_does_not_spend_request_interval(tmp_path, monkeypatch, operation):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    register(db, clock)
    monkeypatch.setattr(gate.time, 'time', lambda: clock[0])

    def slow_identity(pid):
        clock[0] += .06
        return 'same-process'

    monkeypatch.setattr(authority_ledger, 'process_start', slow_identity)
    result = gate.try_reserve_scopes(db, SCOPES, operation, 10)
    admitted = clock[0]
    assert result['delay'] == 0
    assert len(result['scope_tokens']) == 4
    for _, next_at, times in history(db):
        assert times == pytest.approx([admitted])
        assert next_at == pytest.approx(admitted + .1)
    with sqlite3.connect(db) as connection:
        assert [row[0] for row in connection.execute(
            'SELECT expires_at FROM request_scheduler_leases')] == pytest.approx([admitted + 10] * 4)
        if operation == 'media':
            channels = connection.execute('SELECT next_at,last_start FROM request_scheduler_channels').fetchall()
            assert len(channels) == 4
            for next_at, last_start in channels:
                assert next_at == pytest.approx(admitted + .2)
                assert last_start == pytest.approx(admitted)

    gate.release_scope_tokens(db, result['scope_tokens'])
    before = history(db)
    clock[0] = admitted + .095
    waiting = gate.try_reserve_scopes(db, SCOPES, operation, 10)
    assert waiting['delay'] == pytest.approx(.105 if operation == 'media' else .005)
    assert waiting['scope_tokens'] == {}
    assert history(db) == before


def test_scheduler_uses_supplied_clock_after_identity_check(tmp_path, monkeypatch):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    state = register(db, clock)[0]

    def slow_identity(pid):
        clock[0] += .06
        return 'same-process'

    monkeypatch.setattr(authority_ledger, 'process_start', slow_identity)
    delay, token, _ = state.try_acquire(lease_seconds=10)
    assert delay == 0 and token
    assert history(db) == [('dy', pytest.approx(100.16), pytest.approx([100.06]))]


def test_transaction_wait_does_not_spend_request_interval(tmp_path, monkeypatch):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    register(db, clock)
    monkeypatch.setattr(gate.time, 'time', lambda: clock[0])
    original = gate.reservation_transaction

    @contextmanager
    def delayed_transaction(connection, safety_fence):
        clock[0] += .04
        with original(connection, safety_fence) as transaction:
            yield transaction

    monkeypatch.setattr(gate, 'reservation_transaction', delayed_transaction)
    assert gate.try_reserve_scopes(db, SCOPES)['delay'] == 0
    for _, next_at, times in history(db):
        assert times == pytest.approx([100.04])
        assert next_at == pytest.approx(100.14)


def test_explicit_now_remains_a_frozen_clock(tmp_path, monkeypatch):
    db = tmp_path / 'gate.sqlite3'
    clock = [1000.]
    register(db, clock)
    monkeypatch.setattr(gate.time, 'time', lambda: clock[0])

    def slow_identity(pid):
        clock[0] += 10
        return 'same-process'

    monkeypatch.setattr(authority_ledger, 'process_start', slow_identity)
    assert gate.try_reserve_scopes(db, SCOPES, lease_seconds=10, now=100)['delay'] == 0
    for _, next_at, times in history(db):
        assert times == [100.]
        assert next_at == pytest.approx(100.1)


def test_safety_expired_during_identity_check_rolls_back(tmp_path, monkeypatch):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    register(db, clock)
    monkeypatch.setattr(gate.time, 'time', lambda: clock[0])

    def slow_identity(pid):
        clock[0] += .06
        return 'same-process'

    def validate(connection, fence, now):
        if now >= 100.05:
            raise RuntimeError('ACCOUNT_CHALLENGE')

    monkeypatch.setattr(authority_ledger, 'process_start', slow_identity)
    monkeypatch.setattr(gate, 'validate_safety_connection', validate)
    with pytest.raises(RuntimeError, match='ACCOUNT_CHALLENGE'):
        gate.try_reserve_scopes(db, SCOPES, lease_seconds=10)
    assert_no_debit(db)


@pytest.mark.parametrize('invalid', [float('nan'), float('inf'), -float('inf')])
def test_invalid_late_clock_does_not_authorize_or_charge(tmp_path, monkeypatch, invalid):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    register(db, clock)
    monkeypatch.setattr(gate.time, 'time', lambda: clock[0])

    def bad_clock_identity(pid):
        clock[0] = invalid
        return 'same-process'

    monkeypatch.setattr(authority_ledger, 'process_start', bad_clock_identity)
    with pytest.raises(ValueError):
        gate.try_reserve_scopes(db, SCOPES, lease_seconds=10)
    assert_no_debit(db)


def test_backward_clock_during_identity_check_never_backdates_debit(tmp_path, monkeypatch):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    register(db, clock)
    monkeypatch.setattr(gate.time, 'time', lambda: clock[0])

    def backward_clock_identity(pid):
        clock[0] = 99.
        return 'same-process'

    monkeypatch.setattr(authority_ledger, 'process_start', backward_clock_identity)
    assert gate.try_reserve_scopes(db, SCOPES, lease_seconds=10)['delay'] == 0
    for _, next_at, times in history(db):
        assert times == [100.]
        assert next_at == pytest.approx(100.1)


def test_authority_grant_uses_admission_time_and_replay_does_not_charge_again(tmp_path, monkeypatch):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    register(db, clock)
    with sqlite3.connect(db) as connection:
        authority_ledger.initialize(connection)
    request = dict(channel='channel', request_id='request', digest='same', pid=os.getpid())

    def slow_identity(pid):
        clock[0] += .06
        return 'same-process'

    monkeypatch.setattr(authority_ledger, 'process_start', slow_identity)
    result = gate._try_reserve_scopes(db, SCOPES, 'api', 10, clock[0],
        authority=request, clock=lambda: clock[0])
    assert result['grant_expires_at'] == pytest.approx(clock[0] + 5)
    before = history(db)
    clock[0] += 1

    def unexpected_clock_read():
        pytest.fail('idempotent replay resampled the admission clock')

    replay = gate._try_reserve_scopes(db, SCOPES, 'api', 10, clock[0],
        authority=request, clock=unexpected_clock_read)
    assert replay == result
    assert history(db) == before
    with sqlite3.connect(db) as connection:
        assert connection.execute('SELECT count(*) FROM crawler_authority_ledger').fetchone() == (1,)


def test_slow_active_identity_check_cannot_bypass_capacity(tmp_path, monkeypatch):
    db = tmp_path / 'gate.sqlite3'
    clock = [100.]
    register(db, clock)
    monkeypatch.setattr(gate.time, 'time', lambda: clock[0])
    monkeypatch.setattr(authority_ledger, 'process_start', lambda pid: 'same-process')
    held = gate.try_reserve_scopes(db, SCOPES, lease_seconds=.2)
    before = history(db)
    clock[0] += 1

    def slow_identity(pid):
        clock[0] += .5
        return 'same-process'

    monkeypatch.setattr(authority_ledger, 'process_start', slow_identity)
    waiting = gate.try_reserve_scopes(db, SCOPES, lease_seconds=10)
    assert waiting['reason'] == 'concurrency'
    assert waiting['delay'] > 0
    assert waiting['scope_tokens'] == {}
    assert history(db) == before
    with sqlite3.connect(db) as connection:
        tokens = dict(connection.execute('SELECT platform,token FROM request_scheduler_leases'))
    assert tokens == held['scope_tokens']


def delayed_identity_worker(db, barrier, queue, delay_identity):
    original_identity = authority_ledger.process_start
    injected = False

    def slow_identity(pid):
        nonlocal injected
        if delay_identity and not injected and pid == os.getpid():
            injected = True
            time.sleep(.06)
        return original_identity(pid)

    authority_ledger.process_start = slow_identity
    barrier.wait(5)
    for _ in range(2):
        with gate.slot_scopes(db, SCOPES, max_wait=10):
            queue.put(time.time())
            time.sleep(.02)


def test_three_processes_preserve_spacing_with_slow_identity(tmp_path):
    from tests.test_proxy_scoped_request_gate import counts, register as register_real

    db = tmp_path / 'gate.sqlite3'
    states = register_real(db, interval=.1, now=time.time())
    context = multiprocessing.get_context('spawn')
    barrier, queue = context.Barrier(3), context.Queue()
    processes = [context.Process(target=delayed_identity_worker,
        args=(db, barrier, queue, index == 0)) for index in range(3)]
    deadline = time.monotonic() + 15
    try:
        for process in processes:
            process.start()
        for process in processes:
            process.join(max(0, deadline - time.monotonic()))
        assert [process.exitcode for process in processes] == [0, 0, 0]
        starts = sorted(queue.get(timeout=1) for _ in range(6))
        intervals = [b - a for a, b in zip(starts, starts[1:])]
        assert all(interval >= .095 for interval in intervals), intervals
        assert all(state.snapshot()['request_count_last_minute'] == 6 for state in states)
        assert not counts(db)[1]
    finally:
        for process in processes:
            if process.is_alive():
                process.terminate()
                process.join()
        queue.close()
        queue.join_thread()
