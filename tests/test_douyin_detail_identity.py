import asyncio
import json
from unittest.mock import AsyncMock

import httpx
import pytest

import config
from media_platform.douyin.client import DouYinClient
from media_platform.douyin.core import DouYinCrawler
from media_platform.douyin.exception import DataFetchError
from tools import read_result


@pytest.mark.asyncio
@pytest.mark.parametrize('primary', [True, False])
async def test_detail_uses_current_same_account_identity_without_mutating_shared_headers(primary):
    client = DouYinClient.__new__(DouYinClient)
    client.headers = {'Origin': 'https://www.douyin.com/', 'Cookie': 'test', 'uifid': 'stale'}
    client.cookie_dict = {'UIFID_TEMP': 'temporary', 's_v_web_id': 'same-account-fp'}
    if primary:
        client.cookie_dict['UIFID'] = 'primary'
    client.get = AsyncMock(return_value={'aweme_detail': {'aweme_id': '123'}})
    assert await client.get_video_by_id('123', operation='media_refresh') == {'aweme_id': '123'}
    _, params, headers = client.get.await_args.args
    assert params['uifid'] == headers['uifid'] == ('primary' if primary else 'temporary')
    assert params['verifyFp'] == params['fp'] == 'same-account-fp'
    assert headers['x-tt-argus'] == '1' and 'Origin' not in headers
    assert client.get.await_args.kwargs == {'operation': 'media_refresh'}
    assert client.headers == {'Origin': 'https://www.douyin.com/', 'Cookie': 'test', 'uifid': 'stale'}


@pytest.mark.asyncio
async def test_gateway_rejection_still_fails_after_identity_compatibility():
    client = DouYinClient.__new__(DouYinClient)
    client._host = 'https://www.douyin.com'
    client._bound_proxy_session = None
    client.headers = {'User-Agent': 'test'}
    client.cookie_dict = {'UIFID': 'identity', 's_v_web_id': 'fp'}
    client._DouYinClient__process_req_params = AsyncMock()
    client._send = AsyncMock(return_value=httpx.Response(403, text='Blocked by ArgusSecurityPlugin Signature Not Found'))
    with pytest.raises(DataFetchError, match='ACCOUNT_VERIFY'):
        await client.get_video_by_id('123')


@pytest.fixture
def detail_client():
    client = DouYinClient.__new__(DouYinClient)
    client._host = 'https://www.douyin.com'
    client.headers = {}
    client.cookie_dict = {}
    client._DouYinClient__process_req_params = AsyncMock()
    return client


@pytest.mark.asyncio
@pytest.mark.parametrize('content_type', ['text/plain; charset=utf-8', 'application/json'])
async def test_zero_byte_detail_publishes_failed_read(monkeypatch, tmp_path, detail_client, content_type):
    monkeypatch.setattr(config, 'CRAWLER_TYPE', 'detail')
    monkeypatch.setattr(config, 'SAVE_DATA_PATH', str(tmp_path))
    crawler = DouYinCrawler()
    crawler.dy_client = detail_client
    detail_client._send = AsyncMock(return_value=httpx.Response(200, headers={'Content-Type': content_type}))
    with (tmp_path / 'receipt.json').open('w+b') as receipt:
        monkeypatch.setenv(read_result.FD_ENV, str(receipt.fileno()))
        monkeypatch.setenv(read_result.IDENTITY_ENV, '{}')
        with pytest.raises(read_result.EmptyOutputError) as error:
            await crawler.get_aweme_detail('123', asyncio.Semaphore(1))
        read_result.publish(error.value, cleanup_complete=True)
        receipt.seek(0)
        record = json.load(receipt)
    assert (record['status'], record['kind'], record['code'], record['effect']) == (
        'failed', 'empty_output', 'COLLECTION_EMPTY_OUTPUT', 'read')
    detail_client._send.assert_awaited_once()
    status, = (tmp_path / 'douyin/collection_status').glob('detail-*.json')
    assert json.loads(status.read_text())['reason'] == 'empty_output'


@pytest.mark.asyncio
@pytest.mark.parametrize('receipt_enabled,mode,operation,response', [
    (False, 'detail', 'api', httpx.Response(200, headers={'Content-Type': 'text/plain'})),
    (True, 'creator', 'api', httpx.Response(200, headers={'Content-Type': 'text/plain'})),
    (True, 'detail', 'media_refresh', httpx.Response(200, headers={'Content-Type': 'text/plain'})),
    (True, 'detail', 'api', httpx.Response(200, headers={'Content-Type': 'text/plain', 'Retry-After': '60'})),
    (True, 'detail', 'api', httpx.Response(200, headers={'Content-Type': 'text/html'})),
    (True, 'detail', 'api', httpx.Response(200, text=' ')),
    (True, 'detail', 'api', httpx.Response(200, text='invalid json')),
    (True, 'detail', 'api', httpx.Response(403)),
])
async def test_other_detail_failures_keep_their_classification(
        monkeypatch, detail_client, receipt_enabled, mode, operation, response):
    monkeypatch.setattr(config, 'CRAWLER_TYPE', mode)
    if receipt_enabled:
        monkeypatch.setenv(read_result.FD_ENV, '9')
    else:
        monkeypatch.delenv(read_result.FD_ENV, raising=False)
    detail_client._send = AsyncMock(return_value=response)
    with pytest.raises(DataFetchError):
        await detail_client.get_video_by_id('123', operation=operation)
    detail_client._send.assert_awaited_once()
