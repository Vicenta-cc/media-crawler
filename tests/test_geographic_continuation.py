import json
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import config
from media_platform.douyin.core import DouYinCrawler
from media_platform.douyin.exception import DataFetchError, EmptyCreatorProfileError, PlatformRateLimitedError
from var import source_keyword_var
from tools.collection_status import CollectionIncompleteError
from tools.geographic_continuation import ContinuationStore, parse_options, read_summary


def page(first, *, last=False, count=15, author="shared"):
    return {"data": [{"aweme_info": {"aweme_id": str(i), "desc": "旅游",
                "author": {"sec_uid": author, "nickname": "作者"}}}
                for i in range(first, first + count)],
            "extra": {"logid": f"search-{first}"}, "has_more": 0 if last else 1}


@pytest.fixture
def setup(monkeypatch, tmp_path):
    options = dict(state_path=str(tmp_path / "state.sqlite"), scope_id="task-1", query_id="q1", batch_id="1")
    for name, value in {
        "DY_GEOGRAPHIC_CONTINUATION": options, "KEYWORDS": "新疆", "START_PAGE": 1,
        "DY_SEARCH_PAGE_SIZE": 15, "DY_SEARCH_MAX_PAGES": 10,
        "DY_SEARCH_MAX_NO_PROGRESS_PAGES": 2, "DY_SEARCH_SORT": "general",
        "DY_QUERY_CORRECT_TYPE": 1, "PUBLISH_TIME_TYPE": 0,
        "CRAWLER_MAX_NOTES_COUNT": 10, "ENABLE_GET_MEIDAS": False,
        "ENABLE_GET_COMMENTS": True, "ENABLE_GET_SUB_COMMENTS": False,
        "CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES": 2,
        "DY_FETCH_AUTHOR_PROFILE": True, "DY_SKIP_PROFILE_VERIFY_REGEX": "",
        "CRAWLER_MAX_SLEEP_SEC": 0, "SAVE_DATA_PATH": str(tmp_path / "output"),
    }.items():
        monkeypatch.setattr(config, name, value)
    contents, comments = [], []

    async def save_content(*, aweme_item):
        contents.append({**json.loads(json.dumps(aweme_item)), "source_keyword": source_keyword_var.get()})

    async def save_comment(aweme_id, item):
        comments.append((aweme_id, item))

    monkeypatch.setattr("media_platform.douyin.geographic_search.douyin_store.update_douyin_aweme", save_content)
    monkeypatch.setattr("media_platform.douyin.geographic_search.douyin_store.update_dy_aweme_comment", save_comment)
    monkeypatch.setattr("media_platform.douyin.geographic_search.jittered_sleep", AsyncMock())

    def crawler(pages=None, profile=None, account="a"):
        value = DouYinCrawler.__new__(DouYinCrawler)
        value._bound_proxy_session = SimpleNamespace(
            snapshot=SimpleNamespace(managed=True, account_id=account), check_stop_async=AsyncMock())
        value.wait_for_content_slot = AsyncMock()
        value._attach_route_provenance = AsyncMock()

        async def search(**kwargs):
            return (pages or {0: page(1, last=True)})[kwargs["offset"]]

        async def collect(**kwargs):
            key = kwargs["aweme_id"]
            await kwargs["callback"](key, [{"aweme_id": key, "cid": f"c-{key}", "text": "新疆"}])

        value.dy_client = SimpleNamespace(
            search_info_by_keyword=AsyncMock(side_effect=search),
            get_user_info=profile or AsyncMock(return_value={"user": {"follower_count": 12, "ip_location": "新疆"}}),
            get_aweme_all_comments=AsyncMock(side_effect=collect))
        return value

    return SimpleNamespace(options=options, crawler=crawler, contents=contents, comments=comments, root=tmp_path)


@pytest.mark.asyncio
async def test_three_ten_item_batches_retain_fifteen_item_pages_and_author_cache(setup):
    offsets = []
    for batch in range(1, 4):
        setup.options["batch_id"] = str(batch)
        crawler = setup.crawler({0: page(1), 15: page(16, last=True)})
        await crawler.search()
        offsets += [call.kwargs["offset"] for call in crawler.dy_client.search_info_by_keyword.await_args_list]
        assert crawler.dy_client.get_user_info.await_count == (1 if batch == 1 else 0)
        summary = json.loads((setup.root / "output/douyin/collection_status/geographic_summary.json").read_text())
        assert summary["count"] == 10
        assert summary["exhausted"] is (batch == 3)
        if batch == 2:
            assert crawler.dy_client.search_info_by_keyword.await_args.kwargs["search_id"] == "search-1"
    assert offsets == [0, 15]
    assert [item["aweme_id"] for item in setup.contents] == list(map(str, range(1,31)))
    assert len(setup.comments) == 30
    with sqlite3.connect(setup.options["state_path"]) as db:
        assert db.execute("SELECT count(*) FROM geo_pages").fetchone()[0] == 2


@pytest.mark.asyncio
async def test_replaying_completed_batch_republishes_without_business_requests(setup):
    await setup.crawler().search()
    first = list(setup.contents)
    setup.contents.clear()
    setup.comments.clear()
    replay = setup.crawler()
    await replay.search()
    assert setup.contents == first
    assert len(setup.comments) == 10
    replay.dy_client.search_info_by_keyword.assert_not_awaited()
    replay.dy_client.get_user_info.assert_not_awaited()
    replay.dy_client.get_aweme_all_comments.assert_not_awaited()


@pytest.mark.asyncio
async def test_profile_empty_response_retains_existing_one_retry_and_cache(setup, monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr("media_platform.douyin.core.asyncio.sleep", sleep)
    profile = AsyncMock(side_effect=[EmptyCreatorProfileError("empty"), {"user": {"ip_location": "新疆"}}])
    await setup.crawler(profile=profile).search()
    assert profile.await_count == 2
    sleep.assert_awaited_once_with(10)
    setup.options["batch_id"] = "2"
    second = setup.crawler()
    await second.search()
    second.dy_client.get_user_info.assert_not_awaited()
    with sqlite3.connect(setup.options["state_path"]) as db:
        assert db.execute("SELECT status,attempts FROM geo_authors").fetchone() == ("complete", 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("response,status", [({"user": {"follower_count": 5}}, "missing_ip"),
                                             (DataFetchError("profile failure"), "failed")])
async def test_missing_ip_and_failed_request_are_distinct_and_not_retried_each_round(setup, response, status):
    profile = AsyncMock(side_effect=response) if isinstance(response, Exception) else AsyncMock(return_value=response)
    await setup.crawler(profile=profile).search()
    assert profile.await_count == 1
    setup.options["batch_id"] = "2"
    replay = setup.crawler()
    await replay.search()
    replay.dy_client.get_user_info.assert_not_awaited()
    with sqlite3.connect(setup.options["state_path"]) as db:
        assert db.execute("SELECT status,attempts FROM geo_authors").fetchone() == (status, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [PlatformRateLimitedError("limited"), DataFetchError("ACCOUNT_VERIFY")])
async def test_account_stop_signals_propagate_and_unfinished_batch_cannot_restart(setup, error):
    crawler = setup.crawler(profile=AsyncMock(side_effect=error))
    with pytest.raises(type(error)):
        await crawler.search()
    replay = setup.crawler()
    with pytest.raises(CollectionIncompleteError, match="geographic_capture_uncertain"):
        await replay.search()
    replay.dy_client.search_info_by_keyword.assert_not_awaited()
    replay.dy_client.get_user_info.assert_not_awaited()


@pytest.mark.asyncio
async def test_query_and_scope_cannot_be_rebound_or_author_cache_shared_across_accounts(setup):
    await setup.crawler().search()
    setup.options["batch_id"] = "2"
    with pytest.raises(ValueError, match="query mismatch"):
        await setup.crawler(account="other-account").search()
    setup.options["query_id"] = "q2"
    other = setup.crawler({0: page(16, last=True)}, account="other-account")
    await other.search()
    other.dy_client.get_user_info.assert_awaited_once()
    setup.options["scope_id"] = "other-task"
    with pytest.raises(ValueError, match="scope mismatch"):
        await setup.crawler().search()


@pytest.mark.asyncio
async def test_duplicate_posts_across_keywords_keep_risk_inputs_and_share_author_cache(setup, monkeypatch):
    await setup.crawler().search()
    setup.options["query_id"] = "q2"
    monkeypatch.setattr(config, "KEYWORDS", "北疆")
    second = setup.crawler({0: page(1, last=True)})
    await second.search()
    assert [i["aweme_id"] for i in setup.contents] == list(map(str, range(1, 11))) * 2
    assert [i["source_keyword"] for i in setup.contents] == ["新疆"] * 10 + ["北疆"] * 10
    assert second.dy_client.get_user_info.await_count == 0
    assert second.dy_client.get_aweme_all_comments.await_count == 10


@pytest.mark.asyncio
async def test_stalled_pagination_remains_an_error(setup, monkeypatch):
    monkeypatch.setattr(config, "CRAWLER_MAX_NOTES_COUNT", 20)
    with pytest.raises(CollectionIncompleteError, match="search_pagination_stalled"):
        await setup.crawler({0: page(1), 15: page(1), 30: page(1)}).search()


@pytest.mark.asyncio
async def test_completed_summary_is_stable_after_later_batches(setup):
    await setup.crawler().search()
    first = read_summary(setup.options["state_path"], "task-1", "q1", "1")
    setup.options["batch_id"] = "2"
    await setup.crawler().search()
    assert read_summary(setup.options["state_path"], "task-1", "q1", "1") == first


def test_state_file_must_be_private_and_not_symlinked(setup):
    target = setup.root / "real.sqlite"
    target.touch(mode=0o600)
    (setup.root / "state.sqlite").symlink_to(target)
    with pytest.raises(ValueError, match="absolute"):
        parse_options(setup.options)
    (setup.root / "state.sqlite").unlink()
    (setup.root / "state.sqlite").touch(mode=0o644)
    with pytest.raises(ValueError, match="private"):
        ContinuationStore(setup.options)


@pytest.mark.asyncio
async def test_safe_item_checkpoint_resumes_without_refetching_page_or_author(setup, monkeypatch):
    def crash_after_item(self, **kwargs):
        raise RuntimeError("process interrupted after item commit")

    with monkeypatch.context() as patch:
        patch.setattr(ContinuationStore, "advance", crash_after_item)
        with pytest.raises(RuntimeError, match="interrupted"):
            await setup.crawler().search()
    crawler = setup.crawler()
    await crawler.search()
    assert len(setup.contents) == 10
    assert len({item["aweme_id"] for item in setup.contents}) == 10
    crawler.dy_client.search_info_by_keyword.assert_not_awaited()
    crawler.dy_client.get_user_info.assert_not_awaited()
    assert crawler.dy_client.get_aweme_all_comments.await_count == 9


@pytest.mark.asyncio
async def test_author_storage_failure_is_not_swallowed_as_optional_profile_failure(setup, monkeypatch):
    monkeypatch.setattr(ContinuationStore, "start_author_request", lambda *args: (_ for _ in ()).throw(sqlite3.OperationalError("disk error")))
    crawler = setup.crawler()
    with pytest.raises(sqlite3.OperationalError):
        await crawler.search()
    crawler.dy_client.get_user_info.assert_not_awaited()


@pytest.mark.asyncio
async def test_two_empty_profiles_do_not_reset_budget_in_later_batch(setup, monkeypatch):
    monkeypatch.setattr("media_platform.douyin.core.asyncio.sleep", AsyncMock())
    profile = AsyncMock(side_effect=EmptyCreatorProfileError("empty"))
    await setup.crawler(profile=profile).search()
    assert profile.await_count == 2
    setup.options["batch_id"] = "2"
    crawler = setup.crawler()
    await crawler.search()
    crawler.dy_client.get_user_info.assert_not_awaited()
    with sqlite3.connect(setup.options["state_path"]) as db:
        assert db.execute("SELECT status,attempts,reason FROM geo_authors").fetchone() == ("failed", 2, "empty_response")


@pytest.mark.asyncio
async def test_cli_accepts_explicit_state_and_resets_it_for_ordinary_calls(setup):
    from cmd_arg import parse_cmd
    await parse_cmd(["--platform", "dy", "--type", "search", "--dy_geographic_continuation", json.dumps(setup.options)])
    assert config.DY_GEOGRAPHIC_CONTINUATION == setup.options
    await parse_cmd(["--platform", "dy", "--type", "search"])
    assert config.DY_GEOGRAPHIC_CONTINUATION is None
