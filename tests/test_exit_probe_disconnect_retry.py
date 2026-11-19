"""Transient echo disconnects may retry without bypassing route admission."""
import asyncio
import ssl
from unittest.mock import AsyncMock

import httpx
import pytest

from tests.test_bound_proxy_safety_regressions import managed_session
from tools import bound_proxy as bound
from tools.collection_route import CollectionRouteError


def install_http_outcomes(session, outcomes):
    calls, options = [], []

    def handler(request):
        calls.append(request)
        result = outcomes[min(len(calls) - 1, len(outcomes) - 1)]
        if isinstance(result, BaseException):
            raise httpx.ConnectError('private fixture', request=request) from result
        return httpx.Response(result, text='203.0.113.10')

    def factory(**kwargs):
        options.append(kwargs)
        return httpx.AsyncClient(transport=httpx.MockTransport(handler))

    session._http_client_factory = factory
    return calls, options


@pytest.fixture(autouse=True)
def immediate_retry(monkeypatch):
    monkeypatch.setattr(bound, 'ECHO_DISCONNECT_RETRY_DELAY_SECONDS', 0, raising=False)


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['legacy_direct', 'proxy_required'])
async def test_tls_eof_retries_full_pair_and_charges_budget(tmp_path, mode):
    session, context = managed_session(tmp_path, mode=mode)
    try:
        await session.open_context(context)
        calls, options = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200])
        before = session.budget.snapshot()['used']
        receipt = await session._probe('tick')
        assert receipt.ip == '203.0.113.10'
        assert len(calls) == 2
        assert len(context.urls) == 4  # Two bootstrap samples, two fresh tick samples.
        assert session.budget.snapshot()['used'] == before + 4
        assert session.budget.snapshot()['ticks'] == 2
        assert session._stopped is None and not context.closed
        assert all(o == options[0] for o in options)
        assert options[0] == dict(proxy=session.snapshot.httpx_proxy(), trust_env=False,
                                 verify=True, follow_redirects=False, timeout=10)
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_bootstrap_still_requires_two_successful_pairs(tmp_path):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200, 200])
    try:
        await session.open_context(context)
        assert len(calls) == len(context.urls) == 3
        assert session.budget.snapshot()['used'] == 6
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_repeated_eof_stops_after_one_retry(tmp_path):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    try:
        await session.open_context(context)
        calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private')])
        with pytest.raises(CollectionRouteError, match='PROXY_TRANSPORT_FAILED'):
            await session._probe('tick')
        assert len(calls) == 2
        assert session._stopped == 'PROXY_TRANSPORT_FAILED'
        with pytest.raises(CollectionRouteError, match='PROXY_TRANSPORT_FAILED'):
            session.check_stop()
    finally:
        await session.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome,code', [
    (ssl.SSLCertVerificationError('private'), 'PROXY_TRANSPORT_FAILED'),
    (ssl.SSLError('wrong TLS protocol'), 'PROXY_TRANSPORT_FAILED'),
    (ConnectionRefusedError('private'), 'PROXY_TRANSPORT_FAILED'),
    (407, 'PROXY_AUTH_FAILED'),
    (503, 'PROXY_UNAVAILABLE'),
])
async def test_other_errors_are_not_retried(tmp_path, outcome, code):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    try:
        await session.open_context(context)
        calls, _ = install_http_outcomes(session, [outcome, 200])
        with pytest.raises(CollectionRouteError, match=code):
            await session._probe('tick')
        assert len(calls) == 1
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_retry_budget_refusal_sends_no_second_pair(tmp_path, monkeypatch):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    try:
        await session.open_context(context)
        calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200])
        reserve = session.budget.reserve

        def limited(category, **kwargs):
            if session.budget.snapshot()['ticks']:
                raise CollectionRouteError('PROBE_BUDGET_EXHAUSTED')
            return reserve(category, **kwargs)

        monkeypatch.setattr(session.budget, 'reserve', limited)
        with pytest.raises(CollectionRouteError, match='PROBE_BUDGET_EXHAUSTED'):
            await session._probe('tick')
        assert len(calls) == 1 and len(context.urls) == 3
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_retry_does_not_accept_a_changed_browser_exit(tmp_path, monkeypatch):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    try:
        await session.open_context(context)
        calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200])
        monkeypatch.setattr(session, '_browser_sample', AsyncMock(
            side_effect=['203.0.113.10', '203.0.113.11']))
        with pytest.raises(CollectionRouteError, match='PROXY_EXIT_CHANGED'):
            await session._probe('tick')
        assert len(calls) == 1
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_cancellation_during_retry_does_not_record_network_fault(tmp_path, monkeypatch):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    try:
        await session.open_context(context)
        calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200])
        monkeypatch.setattr(bound.asyncio, 'sleep', AsyncMock(side_effect=asyncio.CancelledError))
        with pytest.raises(asyncio.CancelledError):
            await session._probe('tick')
        assert len(calls) == 1 and session._stopped is None
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_stop_during_delay_prevents_retry_reservation_and_send(tmp_path, monkeypatch):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    try:
        await session.open_context(context)
        calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200])

        async def stop(_):
            session.stop_checker = lambda: 'PROXY_UNAVAILABLE'

        monkeypatch.setattr(bound.asyncio, 'sleep', stop)
        with pytest.raises(CollectionRouteError, match='PROXY_UNAVAILABLE'):
            await session._probe('tick')
        assert len(calls) == 1 and session.budget.snapshot()['ticks'] == 1
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_lifetime_guard_charges_retry_pair(tmp_path):
    from tests.test_proxy_exit_observation import session as lifetime_session
    session, context, _ = lifetime_session(tmp_path, browser_ip='203.0.113.10', http_ip='203.0.113.10')
    try:
        await session.open_context(context)
        assert session.budget.window_seconds is None
        assert session.guard.calls_used == 4
        calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200])
        await session._probe('tick')
        assert len(calls) == 2
        assert session.guard.calls_used == session.budget.snapshot()['used'] == 8
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_browser_failure_diagnostic_eof_is_not_retried(tmp_path, monkeypatch):
    session, context = managed_session(tmp_path, mode='legacy_direct')
    try:
        await session.open_context(context)
        calls, _ = install_http_outcomes(session, [ssl.SSLEOFError('private'), 200])
        monkeypatch.setattr(session, '_browser_sample', AsyncMock(
            side_effect=CollectionRouteError('PROXY_UNAVAILABLE')))
        with pytest.raises(CollectionRouteError, match='PROXY_TRANSPORT_FAILED'):
            await session._probe('tick')
        assert len(calls) == 1 and session.budget.snapshot()['ticks'] == 1
    finally:
        await session.close()
