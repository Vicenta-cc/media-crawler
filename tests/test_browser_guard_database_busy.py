"""Guard transport preserves exhausted database contention without authorizing traffic."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.test_proxy_exit_observation import session
from tools.collection_route import CollectionRouteError


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['SCHEDULER_DATABASE_BUSY', 'PROXY_UNAVAILABLE', None])
@pytest.mark.parametrize('terminal_during_wait', [None, 'stopped', 'closed'])
async def test_guard_waits_then_aborts_or_continues(tmp_path, monkeypatch, failure, terminal_during_wait):
    value, context, _ = session(tmp_path)
    started, finish = asyncio.Event(), asyncio.Event()

    async def validate(operation):
        assert operation == 'browser_validate'
        started.set()
        await finish.wait()
        if failure:
            raise CollectionRouteError(failure)

    value.authority = SimpleNamespace(acall=validate)
    value.snapshot = SimpleNamespace(managed=True, local_direct_pinned=False, context_id='fixture')
    monkeypatch.setattr(value, 'check_stop_async', AsyncMock())
    monkeypatch.setattr(value, '_probe', AsyncMock())
    monkeypatch.setattr(value, 'record_browser_guard_stop', lambda reason: None)
    value.maintenance_only = True  # Avoid periodic probe; exercise the real context guard.
    context.route = AsyncMock()
    await value.open_context(context)
    page = await context.new_page()
    route = SimpleNamespace(request=SimpleNamespace(frame=SimpleNamespace(page=page),
        url='https://content.invalid/item'), abort=AsyncMock(), fallback=AsyncMock())
    pending = asyncio.create_task(value._echo_context_handler(route))
    await started.wait()
    route.abort.assert_not_awaited()
    route.fallback.assert_not_awaited()
    if terminal_during_wait == 'stopped':
        value._stopped = 'SCHEDULER_DATABASE_BUSY'
    elif terminal_during_wait == 'closed':
        value._browser_closed = True
    finish.set()
    await pending
    expected_failure = failure
    if terminal_during_wait == 'stopped':
        expected_failure = 'SCHEDULER_DATABASE_BUSY'
    elif terminal_during_wait == 'closed' and not failure:
        expected_failure = 'PROXY_UNAVAILABLE'
    if expected_failure:
        route.abort.assert_awaited_once()
        route.fallback.assert_not_awaited()
        # A new request must not revive the stopped session, even if the
        # owner would now succeed while page teardown is still scheduled.
        value.authority.acall = AsyncMock(return_value=None)
        later = SimpleNamespace(request=route.request, abort=AsyncMock(), fallback=AsyncMock())
        await value._echo_context_handler(later)
        later.abort.assert_awaited_once()
        later.fallback.assert_not_awaited()
        value.authority.acall.assert_not_awaited()
        await asyncio.gather(*list(value._background_tasks))
        assert page.closed
        assert value._stopped == expected_failure
        # Disconnect still closes the context without erasing the first cause.
        value.authority.on_disconnect()
        await asyncio.sleep(0)
        await asyncio.gather(*list(value._background_tasks))
        assert value._stopped == expected_failure
        monkeypatch.undo()
        value.maintenance_only = False
        with pytest.raises(CollectionRouteError, match=expected_failure):
            await value.provenance_async(observation_id='o', source_task_id='t', source_batch_id='b')
    else:
        route.fallback.assert_awaited_once()
        route.abort.assert_not_awaited()
        assert not page.closed
