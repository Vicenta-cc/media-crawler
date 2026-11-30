import json
import sqlite3
from contextlib import contextmanager
from unittest.mock import AsyncMock

import pytest

import config
from tests.test_geographic_continuation import setup, page
from tools.geographic_continuation_v3 import ContinuationStore, VERSION, parse_options
from tools.read_result import IDENTITY_ENV, ReadFailure, facts


def configure(setup, monkeypatch, token, *, account='a', generation='generation-1', batch='1', compatibility='unknown'):
    identity = dict(operation_token=token, attempt_id='attempt-' + token, account_id=account, phase='search', payload_hash='hash-' + batch)
    options = dict(version=VERSION, state_path=setup.options['state_path'], scope_id='task-1', query_id='q1', batch_id=batch,
                   read_identity=identity, auth_generation=generation, cursor_compatibility=compatibility)
    monkeypatch.setenv(IDENTITY_ENV, json.dumps(identity))
    monkeypatch.setattr(config, 'DY_GEOGRAPHIC_CONTINUATION', options)
    return options


def summary(setup):
    return json.loads((setup.root / 'output/douyin/collection_status/geographic_summary.json').read_text())


def rows(setup, sql):
    with sqlite3.connect(setup.options['state_path']) as db:
        return db.execute(sql).fetchall()


@pytest.mark.asyncio
async def test_same_account_batches_reuse_fetched_page_and_charges(setup, monkeypatch):
    configure(setup, monkeypatch, 'one')
    first = setup.crawler({0: page(1), 15: page(16, last=True)})
    await first.search()
    initial = summary(setup)
    configure(setup, monkeypatch, 'two', batch='2')
    second = setup.crawler({0: page(1), 15: page(16, last=True)})
    await second.search()
    result = summary(setup)
    assert result['session_id'] == initial['session_id']
    assert result['aggregate'] == dict(search_requests=2, author_requests=1)
    assert second.dy_client.search_info_by_keyword.await_args.kwargs['offset'] == 15
    assert result['read_identity']['operation_token'] == 'two'


@pytest.mark.asyncio
@pytest.mark.parametrize('compatibility,reason', [('unknown', 'cursor_compatibility_unverified'), ('rejected', 'cursor_rejected'), ('verified', 'cursor_compatibility_unverified')])
async def test_cross_account_restart_dedup_and_explicit_degradation(setup, monkeypatch, compatibility, reason):
    configure(setup, monkeypatch, 'one')
    first = setup.crawler({0: page(1), 15: page(16, last=True)})
    await first.search()
    old = summary(setup)
    configure(setup, monkeypatch, 'two', account='b', batch='2', compatibility=compatibility)
    second = setup.crawler({0: page(1), 15: page(16, last=True)}, account='b')
    await second.search()
    result = summary(setup)
    assert result['session_id'] != old['session_id']
    assert result['continuity'] == dict(mode='restart_degraded', reason=reason, source_session_id=old['session_id'], unused_old_page_disposition='retained_not_reused')
    assert [c.kwargs['offset'] for c in second.dy_client.search_info_by_keyword.await_args_list] == [0, 15]
    assert [x['aweme_id'] for x in setup.contents] == list(map(str, range(1, 21)))
    assert result['aggregate'] == dict(search_requests=3, author_requests=2)
    assert rows(setup, 'SELECT count(*) FROM geo_pages')[0][0] == 3


@pytest.mark.asyncio
async def test_a_b_a_creates_new_sessions_without_replenishing_author_or_page_budget(setup, monkeypatch):
    for index, account in enumerate(['a', 'b', 'a']):
        configure(setup, monkeypatch, str(index), account=account, batch=str(index))
        await setup.crawler({0: page(1), 15: page(16, last=True)}, account=account).search()
    assert rows(setup, 'SELECT count(*) FROM geo_sessions')[0][0] == 3
    assert summary(setup)['aggregate'] == dict(search_requests=5, author_requests=2)
    assert len({x['aweme_id'] for x in setup.contents}) == 30


@pytest.mark.asyncio
async def test_known_page_failure_retains_charge_then_other_account_continues(setup, monkeypatch):
    configure(setup, monkeypatch, 'one')
    first = setup.crawler()
    first.dy_client.search_info_by_keyword = AsyncMock(side_effect=TimeoutError())
    with pytest.raises(TimeoutError):
        await first.search()
    assert rows(setup, 'SELECT status FROM geo_operations') == [('failed',)]
    assert rows(setup, 'SELECT in_flight,requested FROM geo_queries') == [(0, 1)]
    configure(setup, monkeypatch, 'two', account='b')
    await setup.crawler(account='b').search()
    assert summary(setup)['aggregate']['search_requests'] == 2
    assert summary(setup)['continuity']['mode'] == 'restart_degraded'


@pytest.mark.asyncio
async def test_partial_item_failure_retains_completed_sources_and_retires_pending(setup, monkeypatch):
    configure(setup, monkeypatch, 'one')
    first = setup.crawler()

    async def provenance_a(item):
        item['collection_route_provenance'] = {'account_id': 'a'}

    first._attach_route_provenance = provenance_a
    original = first.dy_client.get_aweme_all_comments.side_effect

    async def comments(**kwargs):
        if kwargs['aweme_id'] == '3':
            raise TimeoutError()
        await original(**kwargs)

    first.dy_client.get_aweme_all_comments.side_effect = comments
    with pytest.raises(TimeoutError):
        await first.search()
    assert rows(setup, 'SELECT content_id,status FROM geo_items ORDER BY content_id') == [('1', 'complete'), ('2', 'complete'), ('3', 'abandoned')]
    configure(setup, monkeypatch, 'two', account='b')
    second = setup.crawler(account='b')

    async def provenance_b(item):
        item['collection_route_provenance'] = {'account_id': 'b'}

    second._attach_route_provenance = provenance_b
    await second.search()
    assert len(setup.contents) == 10
    assert [x['collection_route_provenance']['account_id'] for x in setup.contents] == ['a', 'a'] + ['b'] * 8
    assert summary(setup)['continuity']['reason'] == 'unfinished_item_retired'
    assert rows(setup, "SELECT count(*) FROM geo_items WHERE status='abandoned'") == [(1,)]


@pytest.mark.asyncio
async def test_unknown_commit_result_blocks_new_account_and_has_no_read_failure_receipt(setup, monkeypatch):
    configure(setup, monkeypatch, 'one')
    original = ContinuationStore.save_page

    def committed_then_lost(self, payload):
        original(self, payload)
        raise RuntimeError('lost acknowledgement after write')

    with monkeypatch.context() as patch:
        patch.setattr(ContinuationStore, 'save_page', committed_then_lost)
        with pytest.raises(RuntimeError, match='RESULT_UNKNOWN') as caught:
            await setup.crawler().search()
    assert facts(caught.value)[1] == 'unknown_result'
    assert rows(setup, 'SELECT status FROM geo_operations') == [('active',)]
    configure(setup, monkeypatch, 'two', account='b')
    second = setup.crawler(account='b')
    with pytest.raises(RuntimeError, match='RESULT_UNKNOWN'):
        await second.search()
    second.dy_client.search_info_by_keyword.assert_not_awaited()
    assert rows(setup, 'SELECT count(*) FROM geo_sessions') == [(1,)]


@pytest.mark.asyncio
async def test_reconciliation_commit_unknown_cannot_be_classified_as_timeout(setup, monkeypatch):
    configure(setup, monkeypatch, 'one')
    first = setup.crawler()
    first.dy_client.search_info_by_keyword = AsyncMock(side_effect=TimeoutError())
    monkeypatch.setattr(ContinuationStore, 'reconcile_failure', lambda *args: (_ for _ in ()).throw(sqlite3.OperationalError('database locked')))
    with pytest.raises(RuntimeError, match='RESULT_UNKNOWN') as caught:
        await first.search()
    assert facts(caught.value)[1] == 'unknown_result'
    assert rows(setup, 'SELECT status FROM geo_operations') == [('active',)]


@pytest.mark.asyncio
async def test_page_budget_is_logical_and_does_not_reset_on_switch(setup, monkeypatch):
    monkeypatch.setattr(config, 'DY_SEARCH_MAX_PAGES', 1)
    configure(setup, monkeypatch, 'one')
    await setup.crawler().search()
    configure(setup, monkeypatch, 'two', account='b', batch='2')
    second = setup.crawler(account='b')
    with pytest.raises(ReadFailure, match='SEARCH_PAGE_BUDGET_EXHAUSTED') as caught:
        await second.search()
    assert facts(caught.value)[1] == 'request_budget'
    second.dy_client.search_info_by_keyword.assert_not_awaited()
    assert rows(setup, 'SELECT sum(requested) FROM geo_queries') == [(1,)]
    assert rows(setup, 'SELECT status FROM geo_operations') == [('complete',), ('failed',)]


def test_read_identity_and_strict_version_boundary(setup, monkeypatch):
    options = configure(setup, monkeypatch, 'one')
    assert parse_options(options) == options
    monkeypatch.setenv(IDENTITY_ENV, json.dumps(dict(options['read_identity'], account_id='b')))
    with pytest.raises(ValueError, match='protected producer'):
        ContinuationStore(options)
    assert not (setup.root / 'state.sqlite').exists()
    with pytest.raises(ValueError):
        parse_options(dict(options, arbitrary=True))


@pytest.mark.asyncio
async def test_verified_carry_requires_internal_verifier_not_caller_flag(setup, monkeypatch):
    monkeypatch.setattr(config, 'CRAWLER_MAX_NOTES_COUNT', 15)
    configure(setup, monkeypatch, 'one')
    await setup.crawler({0: page(1), 15: page(16, last=True)}).search()
    configure(setup, monkeypatch, 'two', account='b', batch='2', compatibility='verified')
    original = ContinuationStore.__init__

    def trusted_fixture(self, options):
        original(self, options, cursor_verifier=lambda old, identity, generation: old['account_id'] == 'a' and identity['account_id'] == 'b')

    monkeypatch.setattr(ContinuationStore, '__init__', trusted_fixture)
    second = setup.crawler({15: page(16, last=True)}, account='b')
    await second.search()
    assert second.dy_client.search_info_by_keyword.await_args.kwargs['offset'] == 15
    assert second.dy_client.search_info_by_keyword.await_args.kwargs['search_id'] == 'search-1'
    assert summary(setup)['continuity']['mode'] == 'carry_verified'
    assert summary(setup)['aggregate']['search_requests'] == 2


@pytest.mark.asyncio
async def test_completed_batch_republication_keeps_identity_and_rejects_cross_account(setup, monkeypatch):
    configure(setup, monkeypatch, 'one')
    await setup.crawler().search()
    original_summary = summary(setup)
    configure(setup, monkeypatch, 'two')
    replay = setup.crawler()
    await replay.search()
    replay.dy_client.search_info_by_keyword.assert_not_awaited()
    result = summary(setup)
    assert result == dict(original_summary, read_identity=dict(original_summary['read_identity'], operation_token='two', attempt_id='attempt-two'))
    configure(setup, monkeypatch, 'three', account='b')
    refused = setup.crawler(account='b')
    with pytest.raises(RuntimeError, match='RESULT_UNKNOWN'):
        await refused.search()
    refused.dy_client.search_info_by_keyword.assert_not_awaited()
    assert rows(setup, 'SELECT count(*) FROM geo_sessions') == [(1,)]
    stored = json.loads(rows(setup, 'SELECT summary FROM geo_v3_batches')[0][0])
    assert stored == original_summary


def test_independent_process_crash_after_request_charge_blocks_other_account_and_query(setup, monkeypatch):
    import subprocess
    import sys
    options = configure(setup, monkeypatch, 'one')
    script = '''
import json,os,sys
from tools.geographic_continuation_v3 import ContinuationStore
from tools.read_result import IDENTITY_ENV
options=json.loads(sys.argv[1])
os.environ[IDENTITY_ENV]=json.dumps(options['read_identity'])
store=ContinuationStore(options)
store.begin({'account_id':'a','keyword':'test','start_page':0},10)
store.start_page(3)
os._exit(73)
'''
    result = subprocess.run([sys.executable, '-c', script, json.dumps(options)], timeout=10, capture_output=True, text=True)
    assert result.returncode == 73, result.stderr
    assert rows(setup, 'SELECT requested,in_flight FROM geo_queries') == [(1, 1)]
    for query in ('q1', 'q2'):
        replacement = configure(setup, monkeypatch, 'next-' + query, account='b')
        replacement['query_id'] = query
        store = ContinuationStore(replacement)
        try:
            with pytest.raises(Exception, match='geographic_capture_uncertain'):
                store.begin({'account_id':'b','keyword':'test','start_page':0},10)
        finally:
            store.close()
    assert rows(setup, 'SELECT count(*) FROM geo_sessions') == [(1,)]
    assert rows(setup, 'SELECT status FROM geo_operations') == [('active',)]


def test_independent_process_race_has_one_active_read_claim(setup, monkeypatch):
    import subprocess
    import sys
    options = configure(setup, monkeypatch, 'one')
    alternate = dict(options, read_identity=dict(options['read_identity'], operation_token='two', attempt_id='attempt-two', account_id='b'))
    script = '''
import json,os,sys
from tools.geographic_continuation_v3 import ContinuationStore
from tools.read_result import IDENTITY_ENV
options=json.loads(sys.argv[1]); os.environ[IDENTITY_ENV]=json.dumps(options['read_identity'])
try:
 store=ContinuationStore(options)
 store.begin({'account_id':options['read_identity']['account_id'],'keyword':'test','start_page':0},10)
 store.start_page(3)
except Exception:
 sys.exit(17)
finally:
 if 'store' in locals(): store.close()
'''
    children = [subprocess.Popen([sys.executable, '-c', script, json.dumps(value)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for value in (options, alternate)]
    outputs = [child.communicate(timeout=10) for child in children]
    assert sorted(child.returncode for child in children) == [0, 17], outputs
    assert rows(setup, 'SELECT count(*) FROM geo_operations') == [(1,)]
    assert rows(setup, 'SELECT sum(requested) FROM geo_queries') == [(1,)]


@pytest.mark.asyncio
async def test_cancellation_preserves_active_checkpoint_and_cancellation_signal(setup, monkeypatch):
    import asyncio
    configure(setup, monkeypatch, 'one')
    first = setup.crawler()
    first.dy_client.search_info_by_keyword = AsyncMock(side_effect=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await first.search()
    assert rows(setup, 'SELECT status FROM geo_operations') == [('active',)]
    assert rows(setup, 'SELECT in_flight,requested FROM geo_queries') == [(1, 1)]


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['verification', 'rate_limit', 'exit_changed'])
async def test_safety_failure_kind_is_preserved_after_checkpoint_settlement(setup, monkeypatch, kind):
    from media_platform.douyin.exception import PlatformVerificationError, PlatformRateLimitedError
    from tools.collection_route import CollectionRouteError
    errors = dict(verification=PlatformVerificationError('ACCOUNT_VERIFY'), rate_limit=PlatformRateLimitedError('429'), exit_changed=CollectionRouteError('PROXY_EXIT_CHANGED'))
    configure(setup, monkeypatch, 'one')
    first = setup.crawler()
    first.dy_client.search_info_by_keyword = AsyncMock(side_effect=errors[kind])
    with pytest.raises(type(errors[kind])) as caught:
        await first.search()
    assert facts(caught.value)[1] == kind
    assert rows(setup, 'SELECT status FROM geo_operations') == [('failed',)]
    assert json.loads(rows(setup, 'SELECT result FROM geo_operations')[0][0])['kind'] == kind
