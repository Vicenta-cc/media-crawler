"""Real transport and temporary-ledger regression tests; no platform calls."""
import errno
import json
import subprocess
import sys

import httpx
import pytest

from tests.test_bound_proxy_safety_regressions import managed_session
from tests.test_geographic_continuation import setup
from tests.test_geographic_recovery_continuation import configure, rows, summary
from media_platform.douyin import client as client_module
from tools.collection_route import CollectionRouteError
from tools.read_result import facts


@pytest.mark.asyncio
async def test_connection_failure_persists_shared_stop_across_process_and_new_session(tmp_path, monkeypatch, caplog):
    session, context = managed_session(tmp_path, account='a', mode='legacy_direct')
    calls = []
    def fail(request):
        calls.append(request.method)
        raise httpx.ConnectError('credential-secret https://private.invalid/path') from ConnectionRefusedError(errno.ECONNREFUSED, 'private-host')
    monkeypatch.setattr(client_module, 'make_async_client', lambda **kw:
        httpx.AsyncClient(transport=httpx.MockTransport(fail)))
    try:
        await session.open_context(context)
        client = client_module.DouYinClient(headers={}, playwright_page=None,
            cookie_dict={}, bound_proxy_session=session)
        with pytest.raises(CollectionRouteError) as caught:
            await client._send('GET', 'https://business.invalid/comments')
        assert calls == ['GET']
        messages = [m for m in caplog.messages if m.startswith('BUSINESS_HTTP_FAILURE')]
        assert messages == [f'BUSINESS_HTTP_FAILURE code=PROXY_CONNECTION_REFUSED cause=connection errno={errno.ECONNREFUSED}']
        assert 'credential-secret' not in caplog.text and 'private-host' not in caplog.text
        assert caught.value.code == 'PROXY_CONNECTION_REFUSED'
        assert caught.value.__suppress_context__ is True
        assert facts(caught.value) == ('failed', 'network', 'shared', 'PROXY_CONNECTION_REFUSED')
    finally:
        await session.close()

    # A second OS process uses the real session health lookup, not a copied flag.
    probe = r'''
import asyncio,json,sys
from pathlib import Path
from tests.test_bound_proxy_safety_regressions import managed_session
from tools.read_result import facts
def offline(event,args):
    if event in {'socket.connect','socket.getaddrinfo'}:raise RuntimeError('OFFLINE_NETWORK_FORBIDDEN')
sys.addaudithook(offline)
async def run():
    result=[]
    for account,ip in [('b','203.0.113.10'),('c','203.0.113.11')]:
        s,_=managed_session(Path(sys.argv[1]),account=account,exit_ip=ip,mode='legacy_direct')
        try:
            s.check_stop(); result.append({'account':account,'allowed':True})
        except Exception as e:
            result.append({'account':account,'code':e.code,'facts':facts(e)})
            s._stop_background(e.code)
            result[-1]['after_guard']=s._stopped
        finally:await s.close()
    print(json.dumps(result))
asyncio.run(run())
'''
    result = subprocess.run([sys.executable, '-c', probe, str(tmp_path)],
        capture_output=True, text=True, timeout=30, check=True)
    result = json.loads(result.stdout.splitlines()[-1])
    assert result[0]['code'] == 'PROXY_CONNECTION_REFUSED'
    assert result[0]['after_guard'] == 'PROXY_CONNECTION_REFUSED'
    assert result[1] == {'account': 'c', 'allowed': True}

@pytest.mark.asyncio
@pytest.mark.parametrize('wrapped', [True, False])
async def test_geographic_partial_comment_failure_and_next_attempt(setup, monkeypatch, wrapped):
    configure(setup, monkeypatch, 'one')
    first = setup.crawler()
    original = first.dy_client.get_aweme_all_comments.side_effect
    calls = []
    (setup.root / 'transport').mkdir()
    bound, context = managed_session(setup.root / 'transport', account='a', mode='legacy_direct')
    def fail(request):
        calls.append(request.method)
        raise httpx.ConnectError('offline fixture')
    monkeypatch.setattr(client_module, 'make_async_client', lambda **kw:
        httpx.AsyncClient(transport=httpx.MockTransport(fail)))
    client = client_module.DouYinClient(headers={}, playwright_page=None,
        cookie_dict={}, bound_proxy_session=bound)
    async def comments(**kw):
        if kw['aweme_id'] == '3':
            if wrapped:
                await client._send('GET', 'https://business.invalid/comments')
            raise httpx.ConnectError('raw network control')
        await original(**kw)
    first.dy_client.get_aweme_all_comments.side_effect = comments
    try:
        await bound.open_context(context)
        with pytest.raises(Exception) as caught:
            await first.search()
    finally:
        await bound.close()
    state = rows(setup, 'SELECT content_id,status FROM geo_items ORDER BY content_id')
    assert state[:2] == [('1', 'complete'), ('2', 'complete')]
    configure(setup, monkeypatch, 'two', account='b')
    second = setup.crawler(account='b')
    assert facts(caught.value)[1] == 'network'
    assert state[2] == ('3', 'abandoned')
    assert rows(setup, 'SELECT status FROM geo_operations') == [('failed',)]
    # The second attempt is an App-authorized fresh session substitute. It does
    # not clear or bypass the first session's shared health stop.
    await second.search()
    assert len(setup.contents) == len({x['aweme_id'] for x in setup.contents}) == 10
    assert summary(setup)['aggregate']['search_requests'] == 2
    if wrapped:
        assert calls == ['GET']

@pytest.mark.asyncio
async def test_browser_guard_preserves_shared_transport_code(tmp_path):
    from tests.test_bound_proxy_safety_regressions import automatic_request
    first, first_context = managed_session(tmp_path, account='a', mode='legacy_direct')
    second, second_context = managed_session(tmp_path, account='b', mode='legacy_direct')
    try:
        await first.open_context(first_context)
        await second.open_context(second_context)
        first.fail('PROXY_TRANSPORT_FAILED')
        intercepted = await automatic_request(second_context)
        intercepted.abort.assert_awaited_once()
        intercepted.fallback.assert_not_awaited()
        assert second._stopped == 'PROXY_TRANSPORT_FAILED'
    finally:
        await first.close()
        await second.close()

@pytest.mark.parametrize('code', ['PROXY_UNAVAILABLE', 'PROXY_AUTH_FAILED',
    'PROXY_CONFIG_INVALID', 'PROXY_EXPIRED', 'PROXY_BUSY'])
def test_other_route_failures_remain_unknown(code):
    assert facts(CollectionRouteError(code)) == ('failed', 'unknown_result', 'unknown', code)

@pytest.mark.parametrize('stopped', ['PROXY_EXIT_CHANGED', 'SCHEDULER_DATABASE_BUSY', 'PROXY_UNAVAILABLE'])
def test_transport_guard_does_not_override_existing_safety_stop(tmp_path, stopped):
    session, _ = managed_session(tmp_path)
    session._stopped = stopped
    session._stop_background('PROXY_TRANSPORT_FAILED')
    assert session._stopped == stopped


def test_network_receipt_keeps_cleanup_uncertainty(tmp_path, monkeypatch):
    from tools import read_result
    monkeypatch.setattr(read_result, '_cleanup_failed', True)
    monkeypatch.setenv(read_result.IDENTITY_ENV, json.dumps({'operation_token': 'one'}))
    with (tmp_path / 'receipt').open('w+b') as output:
        monkeypatch.setenv(read_result.FD_ENV, str(output.fileno()))
        read_result.publish(CollectionRouteError('PROXY_TRANSPORT_FAILED'), cleanup_complete=True)
        output.seek(0)
        result = json.load(output)
    assert (result['kind'], result['scope'], result['effect']) == ('network', 'shared', 'read')
    assert result['cleanup_complete'] is False


@pytest.mark.asyncio
@pytest.mark.parametrize('prior', ['PROXY_EXIT_CHANGED', 'SCHEDULER_DATABASE_BUSY', 'PROXY_UNAVAILABLE'])
@pytest.mark.parametrize('source', ['local', 'other_process'])
async def test_inflight_connect_error_cannot_replace_prior_stop(tmp_path, monkeypatch, prior, source):
    session, context = managed_session(tmp_path, account='a', mode='legacy_direct')
    calls = []
    def fail(request):
        calls.append(request.method)
        if source == 'local':
            assert session.fail(prior).code == prior
        else:
            script = '''import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
 db.execute('INSERT OR REPLACE INTO collection_route_health VALUES(?,?,?)',(sys.argv[2],int(sys.argv[3]),sys.argv[4]))
'''
            subprocess.run([sys.executable, '-c', script, str(session.snapshot.scheduler_db_path),
                session._health_key(), str(session.snapshot.config_revision), prior], check=True, timeout=10)
        raise httpx.ConnectError('offline delayed connection failure')
    monkeypatch.setattr(client_module, 'make_async_client', lambda **kw:
        httpx.AsyncClient(transport=httpx.MockTransport(fail)))
    try:
        await session.open_context(context)
        client = client_module.DouYinClient(headers={}, playwright_page=None,
            cookie_dict={}, bound_proxy_session=session)
        with pytest.raises(CollectionRouteError) as caught:
            await client._send('GET', 'https://business.invalid/search')
        assert calls == ['GET']
        assert caught.value.code == session._stopped == prior
        assert facts(caught.value)[1] != 'network'
        if source == 'other_process' or prior == 'PROXY_EXIT_CHANGED':
            assert session._read_route_health() == (prior,)
    finally:
        await session.close()


@pytest.mark.parametrize('parent_code', ['PROXY_EXIT_CHANGED', 'SCHEDULER_DATABASE_BUSY', 'PROXY_UNAVAILABLE'])
@pytest.mark.parametrize('raises', [False, True])
def test_child_fail_uses_authority_selected_stop(tmp_path, parent_code, raises):
    from types import SimpleNamespace
    session, _ = managed_session(tmp_path)
    def call(operation, payload):
        assert operation == 'fail' and payload == {'code': 'PROXY_TRANSPORT_FAILED'}
        if raises:
            raise CollectionRouteError(parent_code)
        return parent_code
    session.authority = SimpleNamespace(call=call)
    assert session.fail('PROXY_TRANSPORT_FAILED').code == parent_code
    assert session._stopped == parent_code


def test_transport_health_write_busy_does_not_publish_known_network(tmp_path):
    import sqlite3
    session, _ = managed_session(tmp_path)
    with sqlite3.connect(session.snapshot.scheduler_db_path) as lock:
        lock.execute('BEGIN IMMEDIATE')
        error = session.fail('PROXY_TRANSPORT_FAILED')
    assert error.code == 'SCHEDULER_DATABASE_BUSY'
    assert facts(error)[1] == 'sqlite_busy'
