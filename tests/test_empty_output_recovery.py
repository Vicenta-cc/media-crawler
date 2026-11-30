"""Actual crawler pages/details, isolated from browser and external services."""
import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import config
from media_platform.douyin.core import DouYinCrawler
from tools.read_result import EmptyOutputError, facts
from tests.test_geographic_continuation import setup, page
from tests.test_geographic_recovery_continuation import configure, rows, summary


@pytest.mark.asyncio
@pytest.mark.parametrize('account', ['a', 'b'])
async def test_empty_page_keeps_partial_items_and_budget_for_recovery(setup, monkeypatch, account):
    monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_FD', '9')
    monkeypatch.setattr(config, 'CRAWLER_MAX_NOTES_COUNT', 20)
    configure(setup, monkeypatch, 'empty')
    first = setup.crawler({0: page(1, count=10), 15: {'data': [], 'has_more': 0}})
    async def source_a(item):
        item['collection_route_provenance'] = {'source_account_id': 'a'}
    first._attach_route_provenance = source_a
    with pytest.raises(EmptyOutputError) as error:
        await first.search()
    assert facts(error.value) == ('failed', 'empty_output', 'unknown', 'COLLECTION_EMPTY_OUTPUT')
    assert rows(setup, "SELECT count(*) FROM geo_items WHERE status='complete'") == [(10,)]
    assert rows(setup, 'SELECT requested,in_flight,exhausted FROM geo_queries') == [(2, 0, 0)]
    assert rows(setup, 'SELECT status FROM geo_operations') == [('failed',)]
    assert rows(setup, 'SELECT summary FROM geo_v3_batches') == [(None,)]
    configure(setup, monkeypatch, 'recovered', account=account)
    recovered = setup.crawler({0: page(1), 15: page(16, last=True)}, account=account)
    async def source_recovered(item):
        item['collection_route_provenance'] = {'source_account_id': account}
    recovered._attach_route_provenance = source_recovered
    await recovered.search()
    result = summary(setup)
    assert result['count'] == 20
    assert result['aggregate']['search_requests'] == 4
    assert result['continuity']['reason'] == 'empty_result_restart'
    assert {item['aweme_id'] for item in setup.contents} == set(map(str, range(1, 21)))
    assert rows(setup, "SELECT count(*) FROM geo_items WHERE status='complete'") == [(20,)]
    assert all(item['collection_route_provenance']['source_account_id'] ==
               ('a' if int(item['aweme_id']) <= 10 else account) for item in setup.contents)


@pytest.mark.asyncio
@pytest.mark.parametrize('optin', [False, True])
async def test_ordinary_actual_empty_page_only_changes_recovery_callers(setup, monkeypatch, optin):
    monkeypatch.setattr(config, 'DY_GEOGRAPHIC_CONTINUATION', None)
    monkeypatch.setattr(config, 'DY_REUSABLE_CONTENT_DB', '')
    monkeypatch.setattr(config, 'DY_SKIP_AWEME_IDS_FILE', '')
    if optin:
        monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_FD', '9')
    else:
        monkeypatch.delenv('MEDIACRAWLER_READ_RESULT_FD', raising=False)
    crawler = DouYinCrawler.__new__(DouYinCrawler)
    crawler._bound_proxy_session = None
    crawler.dy_client = SimpleNamespace(search_info_by_keyword=AsyncMock(return_value={'data': [], 'has_more': 0}))
    if optin:
        with pytest.raises(EmptyOutputError):
            await crawler.search()
    else:
        await crawler.search()
    assert crawler.dy_client.search_info_by_keyword.await_count == 1


@pytest.mark.asyncio
async def test_actual_detail_empty_is_typed_without_cause_analysis(setup, monkeypatch):
    monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_FD', '9')
    crawler = DouYinCrawler.__new__(DouYinCrawler)
    crawler.dy_client = SimpleNamespace(get_video_by_id=AsyncMock(return_value={}))
    @asynccontextmanager
    async def slot(*args):
        yield
    crawler.content_request_slot = slot
    with pytest.raises(EmptyOutputError):
        await crawler.get_aweme_detail('123', asyncio.Semaphore(1))
    assert crawler.dy_client.get_video_by_id.await_count == 1

@pytest.mark.asyncio
@pytest.mark.parametrize('last_nonempty', [False, True])
async def test_ordinary_partial_page_retained_and_nonempty_terminal_page_valid(setup, monkeypatch, last_nonempty):
    monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_FD', '9')
    identity = dict(operation_token='read', attempt_id='attempt', account_id='a', phase='search', payload_hash='hash')
    monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_IDENTITY', json.dumps(identity))
    for name, value in {'DY_GEOGRAPHIC_CONTINUATION': None, 'DY_REUSABLE_CONTENT_DB': '',
                        'DY_SKIP_AWEME_IDS_FILE': '', 'CRAWLER_MAX_NOTES_COUNT': 20}.items():
        monkeypatch.setattr(config, name, value)
    crawler = DouYinCrawler.__new__(DouYinCrawler)
    crawler._bound_proxy_session = None
    crawler.dy_client = SimpleNamespace(search_info_by_keyword=AsyncMock(side_effect=[
        page(1, count=10, last=last_nonempty), {'data': [], 'has_more': 0}]))
    for name in ('wait_for_content_slot', 'get_aweme_media', 'batch_get_note_comments',
                 '_enrich_author_profile', '_attach_route_provenance'):
        setattr(crawler, name, AsyncMock())
    monkeypatch.setattr('media_platform.douyin.core.jittered_sleep', AsyncMock(return_value=0))
    if last_nonempty:
        await crawler.search()
        assert crawler.dy_client.search_info_by_keyword.await_count == 1
    else:
        with pytest.raises(EmptyOutputError):
            await crawler.search()
        assert crawler.dy_client.search_info_by_keyword.await_count == 2
    assert [item['aweme_id'] for item in setup.contents] == list(map(str, range(1, 11)))
    markers = [json.loads(p.read_text()) for p in (setup.root/'output/douyin/collection_status').glob('search-*.json')]
    assert len(markers) == 10 and all(m['read_identity'] == identity and m['status'] == 'complete' for m in markers)

@pytest.mark.asyncio
async def test_detail_client_empty_does_not_become_inferred_verification(monkeypatch):
    from media_platform.douyin.client import DouYinClient
    from media_platform.douyin import pacing
    monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_FD', '9')
    monkeypatch.setattr(pacing, '_single_detail_target', True)
    client = DouYinClient.__new__(DouYinClient)
    client.headers = {}
    client.cookie_dict = {}
    client.get = AsyncMock(return_value={'aweme_detail': {}, 'status_code': 0})
    with pytest.raises(EmptyOutputError):
        await client.get_video_by_id('123')

@pytest.mark.asyncio
@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('failure_stage', ['next_page', 'comments'])
@pytest.mark.parametrize('network', [False, True])
async def test_read_failure_retains_only_confirmed_page_markers(setup, monkeypatch, stream, failure_stage, network):
    from media_platform.douyin.exception import PlatformVerificationError
    identity = dict(operation_token='read-verified', attempt_id='attempt-1',
                    account_id='a', phase='search', payload_hash='payload-hash')
    monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_FD', '9')
    monkeypatch.setenv('MEDIACRAWLER_READ_RESULT_IDENTITY', json.dumps(identity))
    for name, value in {'DY_GEOGRAPHIC_CONTINUATION': None, 'DY_REUSABLE_CONTENT_DB': '',
                        'DY_SKIP_AWEME_IDS_FILE': '', 'CRAWLER_MAX_NOTES_COUNT': 30,
                        'STREAM_ITEMS': stream}.items():
        monkeypatch.setattr(config, name, value)
    crawler = DouYinCrawler.__new__(DouYinCrawler)
    crawler._bound_proxy_session = None
    from tools.collection_route import CollectionRouteError
    rejection = CollectionRouteError('PROXY_TRANSPORT_FAILED') if network else PlatformVerificationError('ACCOUNT_VERIFY')
    second = rejection if failure_stage == 'next_page' else page(11, count=10)
    crawler.dy_client = SimpleNamespace(search_info_by_keyword=AsyncMock(side_effect=[page(1, count=10), second]))
    for name in ('wait_for_content_slot', 'get_aweme_media', '_enrich_author_profile', '_attach_route_provenance'):
        setattr(crawler, name, AsyncMock())
    async def comments(ids):
        if failure_stage == 'comments' and '11' in ids:
            raise rejection
    crawler.batch_get_note_comments = AsyncMock(side_effect=comments)
    monkeypatch.setattr('media_platform.douyin.core.jittered_sleep', AsyncMock(return_value=0))
    with pytest.raises(type(rejection)):
        await crawler.search()
    markers = [json.loads(p.read_text()) for p in (setup.root/'output/douyin/collection_status').glob('search-*.json')]
    assert {m['content_id'] for m in markers} == set(map(str, range(1, 11)))
    assert all(m['read_identity'] == identity and m['status'] == 'complete' for m in markers)
    assert all(set(m) == {'platform', 'content_id', 'stage', 'status', 'reason', 'updated_at', 'read_identity'} for m in markers)
