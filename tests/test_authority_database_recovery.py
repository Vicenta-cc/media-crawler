import asyncio
import concurrent.futures
import threading
from types import SimpleNamespace

import pytest
from tools import request_authority as module
from tools.collection_route import CollectionRouteError


def client(monkeypatch, failures=2, retryable=True):
    value=object.__new__(module.AuthorityClient)
    value.closed=False
    value.closed_event=threading.Event()
    calls=[]
    def submit(operation,payload=None,**kwargs):
        calls.append((operation,payload,kwargs))
        future=concurrent.futures.Future()
        if len(calls)<=failures:
            error=CollectionRouteError('SCHEDULER_DATABASE_BUSY')
            error.retryable=retryable
            future.set_exception(error)
        else: future.set_result('success')
        return future
    value.submit=submit
    monkeypatch.setattr(module,'DATABASE_RECOVERY_DELAY',.001)
    return value,calls


@pytest.mark.parametrize('asynchronous',[False,True])
def test_recovery_keeps_identity_and_payload(monkeypatch,asynchronous):
    value,calls=client(monkeypatch)
    result=asyncio.run(value.acall('reserve',{'operation':'media'})) if asynchronous else value.call('reserve',{'operation':'media'})
    assert result=='success' and len(calls)==3
    assert len({c[2]['request_id'] for c in calls})==1
    assert all(c[1]=={'operation':'media'} for c in calls)
    assert calls[-1][2]['deadline']>=calls[0][2]['deadline']


@pytest.mark.parametrize('operation,retryable',[('consume',False),('initialize',True)])
def test_uncertain_or_unapproved_operation_never_retries(monkeypatch,operation,retryable):
    value,calls=client(monkeypatch,retryable=retryable)
    with pytest.raises(CollectionRouteError):value.call(operation)
    assert len(calls)==1


def test_budget_is_bounded(monkeypatch):
    value,calls=client(monkeypatch,failures=10000)
    monkeypatch.setattr(module,'DATABASE_RECOVERY_SECONDS',.01)
    with pytest.raises(CollectionRouteError,match='SCHEDULER_DATABASE_BUSY'):value.call('check_stop')
    assert 1<=len(calls)<30


def test_cancel_during_async_backoff(monkeypatch):
    value,calls=client(monkeypatch,failures=10000)
    monkeypatch.setattr(module,'DATABASE_RECOVERY_DELAY',1)
    async def run():
        task=asyncio.create_task(value.acall('browser_validate'))
        while not calls:await asyncio.sleep(.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
    asyncio.run(run())
    assert len(calls)==1


def test_late_reply_to_cancelled_future_is_safe():
    future=concurrent.futures.Future();future.cancel()
    module.AuthorityClient._resolve(future,result='late')
    module.AuthorityClient._resolve(future,error=RuntimeError())
    assert future.cancelled()


def test_many_waiters_recover_without_replaying_identity(monkeypatch):
    async def run():
        clients=[client(monkeypatch)[0] for _ in range(32)]
        assert await asyncio.gather(*(c.acall('browser_validate') for c in clients))==['success']*32
    asyncio.run(run())


def test_real_socket_32_parallel_recoveries(monkeypatch):
    import json
    import os
    import socket
    monkeypatch.setattr(module,'DATABASE_RECOVERY_DELAY',.001)
    parent,child=socket.socketpair()
    snapshot=SimpleNamespace(**{name:'fixture' for name in ('account_id','owner_id','operation_id','lease_id','snapshot_digest','context_id')},lease_version=1)
    value=module.AuthorityClient(snapshot,env={module.ENV_FD:str(child.detach()),module.ENV_CHANNEL:'a'*32})
    seen={}
    def serve():
        with parent, parent.makefile('rb') as stream:
            for line in stream:
                request=json.loads(line);rid=request['request_id']
                seen[rid]=seen.get(rid,0)+1
                reply={'request_id':rid,'ok':seen[rid]>1}
                if reply['ok']:reply['result']='success'
                else:reply.update(error='SCHEDULER_DATABASE_BUSY',retryable=True)
                parent.sendall((json.dumps(reply)+'\n').encode())
    thread=threading.Thread(target=serve);thread.start()
    async def run():
        return await asyncio.gather(*(value.acall('browser_validate') for _ in range(32)))
    try:
        assert asyncio.run(run())==['success']*32
        assert len(seen)==32 and set(seen.values())=={2}
    finally:
        value.close();thread.join(2)
    assert not thread.is_alive()


@pytest.mark.parametrize('asynchronous', [False, True])
def test_short_recovery_tail_preserves_busy_and_open_channel(monkeypatch, asynchronous):
    import json
    import socket
    import time
    monkeypatch.setattr(module, 'DATABASE_RECOVERY_SECONDS', .65)
    monkeypatch.setattr(module, 'DATABASE_RECOVERY_DELAY', .1)
    parent, child = socket.socketpair()
    snapshot = SimpleNamespace(**{name: 'fixture' for name in
        ('account_id', 'owner_id', 'operation_id', 'lease_id', 'snapshot_digest', 'context_id')}, lease_version=1)
    value = module.AuthorityClient(snapshot, env={module.ENV_FD: str(child.detach()), module.ENV_CHANNEL: 'b'*32})
    requests = []
    def serve():
        with parent, parent.makefile('rb') as stream:
            for line in stream:
                request = json.loads(line)
                requests.append(request)
                time.sleep(.2)
                reply = {'request_id': request['request_id'], 'ok': False,
                         'error': 'SCHEDULER_DATABASE_BUSY', 'retryable': True}
                try:
                    parent.sendall((json.dumps(reply)+'\n').encode())
                except OSError:
                    return
    thread = threading.Thread(target=serve)
    thread.start()
    try:
        with pytest.raises(CollectionRouteError, match='SCHEDULER_DATABASE_BUSY'):
            if asynchronous:
                asyncio.run(value.acall('browser_validate'))
            else:
                value.call('browser_validate')
        assert not value.closed
        assert len(requests) == 1
    finally:
        value.close()
        thread.join(2)
    assert not thread.is_alive()


def test_sync_send_backpressure_consumes_round_budget(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(module.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(module, 'TIMEOUT', .2)
    value = object.__new__(module.AuthorityClient)
    budgets = []
    class Pending:
        def result(self, timeout):
            budgets.append(timeout)
            raise concurrent.futures.TimeoutError()
    def slow_submit(*args, **kwargs):
        clock[0] += .15
        return Pending()
    value.submit = slow_submit
    closed = []
    value.close = lambda: closed.append(True)
    with pytest.raises(CollectionRouteError, match='PROXY_UNAVAILABLE'):
        value.call('check_stop')
    assert budgets == [pytest.approx(.05)]
    assert closed == [True]
