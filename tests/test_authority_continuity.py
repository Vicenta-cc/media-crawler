import asyncio
from concurrent.futures import Future
import threading
import time
from types import SimpleNamespace

import pytest
from tools import request_authority as module
from tools.collection_route import CollectionRouteError


def client_with_replies(monkeypatch, *, uncertain=False, hint=True):
    monkeypatch.setattr(module, 'TIMEOUT', .03)
    monkeypatch.setattr(module, 'DATABASE_RECOVERY_SECONDS', .045)
    monkeypatch.setattr(module, 'DATABASE_RECOVERY_DELAY', .015)
    client = object.__new__(module.AuthorityClient)
    client.closed = False
    client.closed_event = threading.Event()
    calls = []
    expiry = time.time()+.3
    def submit(operation, payload=None, *, request_id=None, deadline=None):
        calls.append(request_id)
        future = Future()
        if len(calls) <= 4:
            error = CollectionRouteError('SCHEDULER_DATABASE_BUSY')
            error.retryable = not uncertain
            if hint:
                error.retry_until = expiry
            future.set_exception(error)
        else:
            future.set_result('confirmed')
        return future
    client.submit = submit
    return client, calls


@pytest.mark.parametrize('asynchronous', [False, True])
def test_confirmed_hint_recovers_beyond_legacy_budget_same_id(monkeypatch, asynchronous):
    client, calls = client_with_replies(monkeypatch)
    result = asyncio.run(client.acall('check_stop')) if asynchronous else client.call('check_stop')
    assert result == 'confirmed'
    assert len(calls) == 5 and len(set(calls)) == 1


@pytest.mark.parametrize('uncertain,hint', [(True,True),(False,False)])
@pytest.mark.parametrize('operation', ['reserve', 'consume', 'renew_request'])
def test_unknown_never_replays_and_old_owner_keeps_bounded_budget(monkeypatch, uncertain, hint, operation):
    client, calls = client_with_replies(monkeypatch, uncertain=uncertain, hint=hint)
    with pytest.raises(CollectionRouteError):
        client.call(operation)
    assert len(calls) < 5
    if uncertain:
        assert len(calls) == 1


def test_later_hints_cannot_extend_fixed_wait():
    end, hinted = module.AuthorityClient._recovery_end(SimpleNamespace(retry_until=time.time()+1),0,False)
    later, _ = module.AuthorityClient._recovery_end(SimpleNamespace(retry_until=time.time()+30),end,hinted)
    assert later <= end


@pytest.mark.parametrize('asynchronous', [False, True])
def test_unknown_rpc_timeout_closes_without_replay(monkeypatch, asynchronous):
    client, calls = client_with_replies(monkeypatch)
    def submit(*args, **kwargs):
        calls.append(kwargs['request_id'])
        return Future()
    client.submit = submit
    def close():
        client.closed = True
        client.closed_event.set()
    client.close = close
    with pytest.raises(CollectionRouteError):
        if asynchronous:
            asyncio.run(client.acall('renew_request'))
        else:
            client.call('renew_request')
    assert len(calls) == 1 and client.closed


@pytest.mark.parametrize('operation', ['initialize', 'authorize_pinned_context', 'probe_reserve', 'trial_operation'])
@pytest.mark.parametrize('preoperation', [False, True])
def test_only_proven_preoperation_claim_read_allows_new_operations(monkeypatch, operation, preoperation):
    client, calls = client_with_replies(monkeypatch)
    original = client.submit
    def submit(*args, **kwargs):
        future = original(*args, **kwargs)
        error = future.exception()
        if error is not None and preoperation:
            error.retry_phase = 'execution_claim'
        return future
    client.submit = submit
    if preoperation:
        assert client.call(operation) == 'confirmed'
        assert len(calls) == 5 and len(set(calls)) == 1
    else:
        with pytest.raises(CollectionRouteError):
            client.call(operation)
        assert len(calls) == 1
