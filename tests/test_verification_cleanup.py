"""Original failure and physical cleanup evidence have separate lifetimes."""
import asyncio
from types import SimpleNamespace

import pytest

from media_platform.douyin.core import DouYinCrawler
from media_platform.douyin.exception import PlatformVerificationError
from tools import read_result


@pytest.mark.asyncio
@pytest.mark.parametrize('interrupted', [True, False])
async def test_failed_close_retains_context_and_primary_error(monkeypatch,interrupted):
    import main
    monkeypatch.setattr(read_result,'_cleanup_failed',False)
    entered=asyncio.Event()
    calls=[]
    async def close():
        calls.append('close')
        if len(calls)==1:
            entered.set()
            if interrupted:
                await asyncio.Event().wait()
            raise RuntimeError('offline close failure')
    context=SimpleNamespace(close=close)
    crawler=object.__new__(DouYinCrawler)
    crawler.cdp_manager=None; crawler.browser_context=context
    original=PlatformVerificationError('offline verification')
    async def body():
        async with crawler._browser_lifetime():
            raise original
    task=asyncio.create_task(body())
    await entered.wait()
    if interrupted:task.cancel()
    with pytest.raises(PlatformVerificationError) as error:
        await task
    assert error.value is original
    assert crawler.browser_context is context
    assert read_result._cleanup_failed is True
    monkeypatch.setattr(main,'crawler',crawler)
    monkeypatch.setattr(main.config,'SAVE_DATA_OPTION','jsonl')
    await main._async_cleanup()
    assert calls==['close','close']
    # A later close cannot erase prior uncertainty from this producer attempt.
    assert read_result._cleanup_failed is True


@pytest.mark.asyncio
async def test_successful_close_releases_reference_only_after_completion(monkeypatch):
    monkeypatch.setattr(read_result,'_cleanup_failed',False)
    entered=asyncio.Event();release=asyncio.Event()
    async def close():
        entered.set();await release.wait()
    crawler=object.__new__(DouYinCrawler)
    crawler.cdp_manager=None;context=SimpleNamespace(close=close);crawler.browser_context=context
    task=asyncio.create_task(crawler._close_current_browser())
    await entered.wait()
    assert crawler.browser_context is context
    release.set();await task
    assert crawler.browser_context is None
    assert not read_result._cleanup_failed
