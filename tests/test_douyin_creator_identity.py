import json
from unittest.mock import AsyncMock

import httpx
import pytest

import config
from media_platform.douyin import client as module
from media_platform.douyin.exception import DataFetchError


def client():
    value = module.DouYinClient.__new__(module.DouYinClient)
    value.headers = {"Cookie": "private-cookie", "Origin": "https://www.douyin.com/", "uifid": "stale"}
    value.cookie_dict = {"UIFID": "current", "UIFID_TEMP": "fallback", "s_v_web_id": "current-fp"}
    value._host = "https://www.douyin.com"
    value._DouYinClient__process_req_params = AsyncMock()
    return value


@pytest.mark.asyncio
async def test_creator_pages_refresh_identity_preserve_cursor_and_deduplicate(monkeypatch):
    monkeypatch.setattr(config, "CRAWLER_MAX_NOTES_COUNT", 3)
    value = client()
    original_headers = value.headers.copy()
    calls = []

    async def send(method, url, **kwargs):
        calls.append((kwargs["params"].copy(), kwargs["headers"].copy()))
        if len(calls) == 1:
            value.cookie_dict = {"UIFID_TEMP": "refreshed", "s_v_web_id": "refreshed-fp"}
            payload = {"status_code": 0, "aweme_list": [{"aweme_id": "1"}], "has_more": 1, "max_cursor": 42}
        else:
            payload = {"status_code": 0, "aweme_list": [{"aweme_id": "1"}, {"aweme_id": "2"}], "has_more": 0}
        return httpx.Response(200, json=payload)

    value._send = send
    callback = AsyncMock()
    rows = await value.get_all_user_aweme_posts("creator-id", callback)
    assert [x["aweme_id"] for x in rows] == ["1", "2"]
    assert callback.await_count == 2
    assert calls[0][0]["max_cursor"] == ""
    assert calls[1][0]["max_cursor"] == 42
    for (params, headers), identity, fp in zip(calls, ["current", "refreshed"], ["current-fp", "refreshed-fp"]):
        assert params["uifid"] == headers["uifid"] == identity
        assert params["verifyFp"] == params["fp"] == fp
        assert headers["Referer"] == "https://www.douyin.com/user/creator-id"
        assert headers["x-tt-argus"] == "1"
        assert "Origin" not in headers
    assert value.headers == original_headers


@pytest.mark.asyncio
async def test_creator_does_not_overwrite_existing_argus_header():
    value = client()
    value.headers["x-tt-argus"] = "existing-value"
    value.get = AsyncMock(return_value={})
    await value.get_user_aweme_posts("creator-id")
    assert value.get.await_args.kwargs["headers"]["x-tt-argus"] == "existing-value"


@pytest.mark.asyncio
async def test_missing_identity_does_not_reuse_stale_header_or_make_one_up():
    value = client()
    value.cookie_dict = {}
    value.get = AsyncMock(return_value={})
    await value.get_user_aweme_posts("creator/id?token=private")
    params = value.get.await_args.args[1]
    headers = value.get.await_args.kwargs["headers"]
    assert not {"uifid", "verifyFp", "fp"}.intersection(params)
    assert "uifid" not in headers
    assert headers["Referer"].endswith("creator%2Fid%3Ftoken%3Dprivate")


@pytest.mark.asyncio
@pytest.mark.parametrize("status,body,reason", [
    (403, "Blocked by ArgusSecurityPlugin Uifid Not Found", "gateway_missing_uifid"),
    (403, "Blocked by ArgusSecurityPlugin Signature Not Found", "gateway_missing_signature"),
    (403, "denied private-cookie secret-token", "http_forbidden"),
    (401, "unauthorized private-cookie", "http_unauthorized"),
    (200, "<html>captcha private-cookie</html>", "verification_signal"),
])
async def test_creator_denial_stops_without_retry_or_delivering_empty_success(status, body, reason):
    value = client()
    value._send = AsyncMock(return_value=httpx.Response(status, text=body))
    callback = AsyncMock()
    with pytest.raises(DataFetchError, match="ACCOUNT_VERIFY") as error:
        await value.get_all_user_aweme_posts("private-creator", callback)
    value._send.assert_awaited_once()
    callback.assert_not_awaited()
    diagnostic = json.loads(str(error.value).split(": ", 1)[1])
    assert diagnostic["reason"] == reason
    assert diagnostic["endpoint"] == "creator_posts"
    assert diagnostic["http_status"] == status
    assert not any(x in str(error.value) for x in ["private-cookie", "secret-token", "private-creator"])


def test_diagnostic_never_copies_untrusted_status_or_url_query():
    result = module.DouYinClient._response_diagnostic(
        httpx.Response(403, text="private-response"),
        {"status_code": "secret-token"},
        "https://www.douyin.com/user/private-creator?token=secret-token",
        reason="verification_signal",
    )
    assert result["platform_status"] is None
    assert result["endpoint"] == "other"
    assert "private" not in json.dumps(result)
    assert "secret" not in json.dumps(result)


@pytest.mark.asyncio
@pytest.mark.parametrize("body,content_type,reason,reported_type", [
    (b"", "", "empty_body", "missing"),
    (b"  ", "application/json", "empty_body", "application/json"),
    (b"<html>private-response</html>", "text/html; private-param=x", "invalid_json", "text/html"),
    (b"null", "private-type", "json_null", "other"),
])
async def test_unreadable_profile_stops_once_with_redacted_metadata(body, content_type, reason, reported_type):
    value = client()
    value._send = AsyncMock(return_value=httpx.Response(200, content=body, headers={"Content-Type": content_type}))
    with pytest.raises(DataFetchError, match="platform response is empty or not valid JSON") as error:
        await value.get_user_info("private-creator")
    value._send.assert_awaited_once()
    diagnostic = json.loads(str(error.value).split(": ", 1)[1])
    assert diagnostic == {
        "endpoint": "creator_profile", "http_status": 200, "platform_status": None,
        "reason": reason, "body_bytes": len(body), "content_type": reported_type,
    }


@pytest.fixture
def creator_task(monkeypatch):
    from types import SimpleNamespace
    from media_platform.douyin import core

    crawler = core.DouYinCrawler()
    crawler.dy_client = client()
    crawler._bound_proxy_session = SimpleNamespace(
        snapshot=SimpleNamespace(managed=True), check_stop_async=AsyncMock(),
    )
    crawler.fetch_creator_video_detail = AsyncMock()
    monkeypatch.setattr(config, "DY_CREATOR_ID_LIST", ["https://www.douyin.com/user/MS4wLjABtest"])
    monkeypatch.setattr(config, "STREAM_ITEMS", True)
    monkeypatch.setattr(core.douyin_store, "save_creator", AsyncMock())
    monkeypatch.setattr(core.asyncio, "sleep", AsyncMock())
    return crawler


def empty_profile(content_type="application/json; charset=utf-8"):
    return httpx.Response(200, headers={"Content-Type": content_type})


@pytest.mark.asyncio
@pytest.mark.parametrize("second_response,expected_province", [
    (httpx.Response(200, json={"user": {"ip_location": "浙江"}}), "浙江"),
    (empty_profile(), None),
])
async def test_search_enrichment_retries_empty_profile_once_before_caching(
    creator_task, monkeypatch, second_response, expected_province
):
    monkeypatch.setattr(config, "DY_FETCH_AUTHOR_PROFILE", True)
    creator_task.dy_client._send = AsyncMock(side_effect=[empty_profile(), second_response])
    for _ in range(2):
        item = {"author": {"sec_uid": "test-author"}}
        await creator_task._enrich_author_profile(item)
        assert item["author"].get("ip_location") == expected_province
    assert creator_task.dy_client._send.await_count == 2
    creator_task._bound_proxy_session.check_stop_async.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", ["application/json", "text/plain", "text/plain; charset=utf-8"])
async def test_creator_task_recovers_and_reads_posts(creator_task, content_type):
    task = creator_task
    profile = {"status_code": 0, "user": {"sec_uid": "MS4wLjABtest"}}
    posts = [{"aweme_id": "1"}]
    task.dy_client._send = AsyncMock(side_effect=[
        empty_profile(content_type), httpx.Response(200, json=profile),
        httpx.Response(200, json={"status_code": 0, "aweme_list": posts, "has_more": 0}),
    ])
    await task.get_creators_and_videos()
    urls = [call.args[1] for call in task.dy_client._send.await_args_list]
    assert len(urls) == 3 and urls[0] == urls[1] and urls[2].endswith("/aweme/post/")
    task._bound_proxy_session.check_stop_async.assert_awaited_once()
    task.fetch_creator_video_detail.assert_awaited_once_with(posts)


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", ["application/json", "text/plain", "text/plain; charset=utf-8"])
async def test_creator_task_stops_on_two_empty_responses(creator_task, content_type):
    creator_task.dy_client._send = AsyncMock(return_value=empty_profile(content_type))
    with pytest.raises(DataFetchError, match="主页资料连续两次返回 0 字节"):
        await creator_task.get_creators_and_videos()
    assert creator_task.dy_client._send.await_count == 2
    creator_task.fetch_creator_video_detail.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("content_type", ["application/json", "text/plain", "text/plain; charset=utf-8"])
async def test_stop_during_retry_wait_prevents_second_request(creator_task, content_type):
    creator_task.dy_client._send = AsyncMock(return_value=empty_profile(content_type))
    creator_task._bound_proxy_session.check_stop_async.side_effect = RuntimeError("stopped")
    with pytest.raises(RuntimeError, match="stopped"):
        await creator_task.get_creators_and_videos()
    creator_task.dy_client._send.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    httpx.Response(401), httpx.Response(403),
    httpx.Response(200, json={"need_verify": True}),
    httpx.Response(200, headers={"Content-Type": "application/json", "Retry-After": "60"}),
    httpx.Response(200, headers={"Content-Type": "text/plain", "Retry-After": "60"}),
    httpx.Response(200, headers={"Content-Type": "text/plain"}, content=b"bad-json"),
    httpx.Response(200, headers={"Content-Type": "text/plain"}, content=b"  "),
    httpx.Response(200, text="<html></html>"),
    httpx.Response(200, headers={"Content-Type": "application/json"}, content=b"bad-json"),
    module.PlatformRateLimitedError("PLATFORM_RATE_LIMITED"),
])
async def test_creator_task_does_not_retry_other_failures(creator_task, response):
    creator_task.dy_client._send = AsyncMock(side_effect=[response])
    with pytest.raises(DataFetchError):
        await creator_task.get_creators_and_videos()
    creator_task.dy_client._send.assert_awaited_once()
    creator_task.fetch_creator_video_detail.assert_not_awaited()


@pytest.mark.asyncio
async def test_plain_empty_profile_requires_managed_route_for_retry(creator_task):
    creator_task._bound_proxy_session.snapshot.managed = False
    creator_task.dy_client._send = AsyncMock(return_value=empty_profile("text/plain"))
    with pytest.raises(DataFetchError):
        await creator_task.get_creators_and_videos()
    creator_task.dy_client._send.assert_awaited_once()
    creator_task._bound_proxy_session.check_stop_async.assert_not_awaited()
    creator_task.fetch_creator_video_detail.assert_not_awaited()


@pytest.mark.asyncio
async def test_plain_empty_posts_do_not_become_retryable_profile_error():
    value = client()
    value._send = AsyncMock(return_value=empty_profile("text/plain"))
    with pytest.raises(DataFetchError) as error:
        await value.get_all_user_aweme_posts("private-creator", AsyncMock())
    assert not isinstance(error.value, module.EmptyCreatorProfileError)
    value._send.assert_awaited_once()
