from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from httpx import ConnectError
from tools.read_result import facts, AuthenticationRejected
from tools.collection_route import CollectionRouteError
from media_platform.douyin.core import DouYinCrawler
from media_platform.douyin.exception import BrowserInitializationError, PlatformRateLimitedError, PlatformVerificationError


@pytest.mark.parametrize("error,kind,scope,code", [
    (ConnectError("network unavailable"), "network", "unknown", "READ_NETWORK_FAILURE"),
    (TimeoutError(), "search_timeout", "unknown", "READ_TIMEOUT"),
    (AuthenticationRejected(), "auth_invalid", "account", "ACCOUNT_AUTH_INVALID"),
    (RuntimeError("ACCOUNT_AUTH_INVALID"), "unknown_result", "unknown", "READ_RESULT_UNKNOWN"),
    (PlatformVerificationError("denied"), "verification", "account", "ACCOUNT_VERIFY"),
    (PlatformRateLimitedError("429"), "rate_limit", "shared", "PLATFORM_RATE_LIMITED"),
    (BrowserInitializationError("timeout"), "browser_start", "unknown", "BROWSER_INITIALIZATION_FAILED"),
    (CollectionRouteError("SCHEDULER_DATABASE_BUSY"), "sqlite_busy", "unknown", "SCHEDULER_DATABASE_BUSY"),
    (CollectionRouteError("PROXY_UNAVAILABLE"), "unknown_result", "unknown", "PROXY_UNAVAILABLE"),
])
def test_structural_facts(error,kind,scope,code):
    assert facts(error) == ("failed",kind,scope,code)


@pytest.mark.asyncio
@pytest.mark.parametrize("ready,negative", [(False,False),(True,False),(True,True)])
async def test_readiness_requires_explicit_negative(monkeypatch,ready,negative):
    monkeypatch.setenv("MEDIACRAWLER_READ_RESULT_FD","9")
    crawler=DouYinCrawler()
    crawler.LOGIN_READINESS_TIMEOUT_SECONDS=0
    crawler.context_page=SimpleNamespace(evaluate=AsyncMock(return_value=ready))
    crawler.browser_context=SimpleNamespace()
    crawler.dy_client=SimpleNamespace(pong=AsyncMock(return_value=False),_explicit_auth_negative=negative)
    if ready and negative:
        assert await crawler._wait_for_login_readiness() is False
    else:
        with pytest.raises(BrowserInitializationError):
            await crawler._wait_for_login_readiness()
    if not ready:
        crawler.dy_client.pong.assert_not_awaited()


@pytest.mark.asyncio
async def test_optin_disables_internal_startup_retries(monkeypatch):
    monkeypatch.setenv("MEDIACRAWLER_READ_RESULT_FD","9")
    crawler=DouYinCrawler()
    assert not await crawler._retry_page_initialization()
    assert not hasattr(crawler,"_page_retry_count")


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, AuthenticationRejected()])
async def test_main_publishes_only_after_cleanup(monkeypatch, failure):
    import main
    from tools import read_result
    events=[]
    async def body():
        events.append("body")
        if failure:
            raise failure
    async def cleanup():
        events.append("cleanup")
    monkeypatch.setattr(main,"_main",body)
    monkeypatch.setattr(main,"_async_cleanup",cleanup)
    monkeypatch.setattr(main,"_read_error",None)
    monkeypatch.setattr(main,"_read_main_finished",False)
    monkeypatch.setattr(read_result,"publish",lambda error,**kw: events.append(("receipt",error,kw)))
    if failure:
        with pytest.raises(AuthenticationRejected):
            await main.main()
    else:
        await main.main()
    assert events == ["body"]
    await main.async_cleanup()
    assert events == ["body","cleanup",("receipt",failure,{"cleanup_complete":True})]


@pytest.mark.asyncio
async def test_main_cleanup_failure_publishes_no_receipt(monkeypatch):
    import main
    from tools import read_result
    monkeypatch.setattr(main,"_read_main_finished",True)
    monkeypatch.setattr(main,"_async_cleanup",AsyncMock(side_effect=RuntimeError("close failed")))
    publish=AsyncMock()
    monkeypatch.setattr(read_result,"publish",publish)
    with pytest.raises(RuntimeError,match="close failed"):
        await main.async_cleanup()
    publish.assert_not_called()
