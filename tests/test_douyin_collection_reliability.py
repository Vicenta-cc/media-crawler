import asyncio
import json
from unittest.mock import AsyncMock

import pytest

import config
from media_platform.douyin.client import DouYinClient
from media_platform.douyin.core import DouYinCrawler
from media_platform.douyin.exception import (
    DataFetchError,
    MediaDownloadError,
    PlatformRateLimitedError,
)
from store import douyin as store
from tools.collection_status import CollectionIncompleteError
from tests.test_douyin_media_download import file_downloader


@pytest.fixture(autouse=True)
def settings(monkeypatch, tmp_path):
    values = {
        "SAVE_DATA_PATH": str(tmp_path),
        "ENABLE_GET_MEIDAS": True,
        "ENABLE_GET_SUB_COMMENTS": True,
        "CRAWLER_MAX_NOTES_COUNT": 3,
        "CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES": 3,
        "CRAWLER_MAX_SLEEP_SEC": 0,
        "KEYWORDS": "test",
        "START_PAGE": 0,
        "DY_SKIP_AWEME_IDS_FILE": "",
        "DY_REUSABLE_CONTENT_DB": "",
    }
    for name, value in values.items():
        monkeypatch.setattr(config, name, value)


def collection_status(tmp_path, stage):
    paths = (tmp_path / "douyin" / "collection_status").glob(f"{stage}-*.json")
    return [json.loads(path.read_text()) for path in paths]


def crawler():
    value = DouYinCrawler()
    value.dy_client = DouYinClient.__new__(DouYinClient)
    value.wait_for_content_slot = AsyncMock()
    value.batch_get_note_comments = AsyncMock()
    return value


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [True, False])
async def test_failed_image_never_emits_content_and_keeps_source_indices(
    monkeypatch, tmp_path, stream
):
    monkeypatch.setattr(config, "STREAM_ITEMS", stream)
    value = crawler()
    post = {
        "aweme_id": "123",
        "images": [
            {"url_list": ["https://example.invalid/a"]},
            {"url_list": ["https://example.invalid/b"]},
        ],
    }
    value.dy_client.search_info_by_keyword = AsyncMock(
        return_value={"data": [{"aweme_info": post}]}
    )
    value.dy_client.get_aweme_media = file_downloader([MediaDownloadError("403", 403), b"ok"])
    sink = AsyncMock()
    images = AsyncMock()
    monkeypatch.setattr(store, "update_douyin_aweme", sink)
    monkeypatch.setattr(store, "update_dy_aweme_image", images)

    with pytest.raises(CollectionIncompleteError, match="COLLECTION_INCOMPLETE"):
        await value.search()

    sink.assert_not_awaited()
    value.batch_get_note_comments.assert_not_awaited()
    images.assert_not_awaited()
    assert (tmp_path / "douyin/images/123/001.jpeg").read_bytes() == b"ok"
    assert not (tmp_path / "douyin/images/123/000.jpeg").exists()
    failure = collection_status(tmp_path, "media")[0]
    assert failure["status"] == "failed"
    assert failure["failed_indices"] == [0]
    assert failure["expected"] == 2
    assert failure["succeeded"] == 1
    assert "https://" not in json.dumps(failure)

    value.dy_client.get_aweme_media = file_downloader([b"ok", b"ok"])
    await value.get_aweme_media(post)
    assert collection_status(tmp_path, "media")[0]["status"] == "complete"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome", [DataFetchError("HTTP 503"), {}, {"aweme_id": "wrong"}]
)
async def test_detail_failure_is_recorded_and_never_falls_back(
    monkeypatch, tmp_path, outcome
):
    value = crawler()
    options = (
        {"side_effect": outcome}
        if isinstance(outcome, Exception)
        else {"return_value": outcome}
    )
    value.dy_client.get_video_by_id = AsyncMock(**options)
    value.get_aweme_media = AsyncMock()
    sink = AsyncMock()
    monkeypatch.setattr(store, "update_douyin_aweme", sink)

    with pytest.raises(CollectionIncompleteError):
        await value.process_creator_aweme_stream_item(
            {"aweme_id": "123"}, asyncio.Semaphore(1)
        )

    assert collection_status(tmp_path, "detail")[0]["status"] == "failed"
    value.get_aweme_media.assert_not_awaited()
    sink.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        PlatformRateLimitedError("PLATFORM_RATE_LIMITED"),
        asyncio.CancelledError(),
        DataFetchError("ACCOUNT_VERIFY"),
    ],
)
async def test_detail_keeps_control_errors(tmp_path, error):
    value = crawler()
    value.dy_client.get_video_by_id = AsyncMock(side_effect=error)

    with pytest.raises(type(error)):
        await value.get_aweme_detail("123", asyncio.Semaphore(1))

    assert collection_status(tmp_path, "detail")[0]["status"] in {
        "failed",
        "interrupted",
    }


@pytest.mark.asyncio
async def test_creator_preserves_first_success_before_later_failure(
    monkeypatch, tmp_path
):
    value = crawler()
    value.dy_client.get_video_by_id = AsyncMock(
        side_effect=[{"aweme_id": "1"}, DataFetchError("503")]
    )
    value.get_aweme_media = AsyncMock()
    sink = AsyncMock()
    monkeypatch.setattr(store, "update_douyin_aweme", sink)

    with pytest.raises(CollectionIncompleteError):
        await value.fetch_creator_video_detail(
            [{"aweme_id": "1"}, {"aweme_id": "2"}, {"aweme_id": "3"}]
        )

    assert [
        call.kwargs["aweme_item"]["aweme_id"] for call in sink.await_args_list
    ] == ["1"]
    assert value.dy_client.get_video_by_id.await_count == 2


@pytest.mark.asyncio
async def test_video_missing_url_is_incomplete(tmp_path):
    value = crawler()
    with pytest.raises(CollectionIncompleteError):
        await value.get_aweme_media({"aweme_id": "123"})
    assert collection_status(tmp_path, "media")[0]["status"] == "failed"


@pytest.mark.asyncio
async def test_creator_pagination_counts_unique_ids_and_keeps_final_page():
    client = DouYinClient.__new__(DouYinClient)
    client.get_user_aweme_posts = AsyncMock(
        side_effect=[
            {"has_more": 1, "max_cursor": 1, "aweme_list": [{"aweme_id": "a"}]},
            {
                "has_more": 0,
                "max_cursor": 2,
                "aweme_list": [{"aweme_id": "a"}, {"aweme_id": "b"}],
            },
        ]
    )
    callback = AsyncMock()

    result = await client.get_all_user_aweme_posts("creator", callback)

    assert [post["aweme_id"] for post in result] == ["a", "b"]
    assert [
        post["aweme_id"]
        for call in callback.await_args_list
        for post in call.args[0]
    ] == ["a", "b"]


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [True, False])
async def test_creator_resume_fetches_only_three_missing_posts(monkeypatch, tmp_path, stream):
    skip_file = tmp_path / "skip-ids.txt"
    skip_file.write_text("\n".join(str(n) for n in range(1, 8)), encoding="utf-8")
    monkeypatch.setattr(config, "DY_SKIP_AWEME_IDS_FILE", str(skip_file))
    monkeypatch.setattr(config, "DY_CREATOR_MAX_NO_PROGRESS_PAGES", 1)
    monkeypatch.setattr(config, "DY_CREATOR_ID_LIST", ["https://www.douyin.com/user/MS4wLjABtest"])
    monkeypatch.setattr(config, "STREAM_ITEMS", stream)
    value = crawler()
    value._get_creator_profile = AsyncMock(return_value={})
    pages = [(1, [7, 1, 2]), (2, [7, 3, 4]), (3, [8, 6, 5, 8]), (4, [7, 9, 10, 11])]
    value.dy_client.get_user_aweme_posts = AsyncMock(side_effect=[
        {"has_more": True, "max_cursor": cursor, "aweme_list": [{"aweme_id": str(i)} for i in ids]}
        for cursor, ids in pages
    ])
    value.get_aweme_detail = AsyncMock(side_effect=lambda aweme_id, semaphore: {"aweme_id": aweme_id})
    value.get_aweme_media = AsyncMock()
    sink = AsyncMock()
    monkeypatch.setattr(store, "update_douyin_aweme", sink)

    await value.get_creators_and_videos()

    expected = ["8", "9", "10"]
    assert [call.args[1] for call in value.dy_client.get_user_aweme_posts.await_args_list] == ["", 1, 2, 3]
    assert [call.args[0] for call in value.get_aweme_detail.await_args_list] == expected
    assert [call.kwargs["aweme_item"]["aweme_id"] for call in value.get_aweme_media.await_args_list] == expected
    assert [item for call in value.batch_get_note_comments.await_args_list for item in call.args[0]] == expected
    assert [call.kwargs["aweme_item"]["aweme_id"] for call in sink.await_args_list] == expected


@pytest.mark.asyncio
async def test_creator_unreadable_resume_ids_stops_before_listing(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DY_SKIP_AWEME_IDS_FILE", str(tmp_path / "missing"))
    client = DouYinClient.__new__(DouYinClient)
    client.get_user_aweme_posts = AsyncMock()
    with pytest.raises(DataFetchError, match="unreadable_creator_resume_ids"):
        await client.get_all_user_aweme_posts("creator")
    client.get_user_aweme_posts.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pages",
    [
        [{"has_more": 1, "max_cursor": "", "aweme_list": []}],
        [
            {"has_more": 1, "max_cursor": index, "aweme_list": []}
            for index in range(1, 4)
        ],
        [
            {
                "has_more": 1,
                "max_cursor": index,
                "aweme_list": [{"aweme_id": "a"}],
            }
            for index in (1, 2, 1)
        ],
    ],
)
async def test_creator_stall_fails_in_bounded_requests(pages):
    client = DouYinClient.__new__(DouYinClient)
    client.get_user_aweme_posts = AsyncMock(side_effect=pages)
    with pytest.raises(DataFetchError, match="pagination_stalled"):
        await client.get_all_user_aweme_posts("creator")
    assert client.get_user_aweme_posts.await_count == len(pages)


@pytest.mark.asyncio
async def test_creator_page_budget_and_exact_quota(monkeypatch):
    client = DouYinClient.__new__(DouYinClient)
    client.get_user_aweme_posts = AsyncMock(
        return_value={
            "has_more": 1,
            "max_cursor": 1,
            "aweme_list": [{"aweme_id": "a"}],
        }
    )
    monkeypatch.setattr(config, "DY_CREATOR_MAX_PAGES", 1)
    with pytest.raises(DataFetchError, match="page_budget"):
        await client.get_all_user_aweme_posts("creator")

    monkeypatch.setattr(config, "CRAWLER_MAX_NOTES_COUNT", 1)
    assert len(await client.get_all_user_aweme_posts("creator")) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, 1, 2])
async def test_comment_budget_stops_requests_and_callbacks(limit):
    client = DouYinClient.__new__(DouYinClient)
    root = client.get_aweme_comments = AsyncMock(
        return_value={
            "has_more": 1,
            "cursor": 1,
            "comments": [{"cid": "r", "reply_comment_total": 10}],
        }
    )
    sub = client.get_sub_comments = AsyncMock(
        return_value={
            "has_more": 1,
            "cursor": 1,
            "comments": [{"cid": "s1"}, {"cid": "s2"}],
        }
    )
    callback = AsyncMock()

    result = await client.get_aweme_all_comments(
        "post", is_fetch_sub_comments=True, max_count=limit, callback=callback
    )

    assert len(result) == limit
    assert sum(len(call.args[1]) for call in callback.await_args_list) == limit
    assert root.await_count == int(limit > 0)
    assert sub.await_count == int(limit > 1)


@pytest.mark.asyncio
async def test_media_verification_and_cancellation_are_not_reclassified(
    tmp_path, monkeypatch
):
    value = crawler()
    value.dy_client.get_aweme_media = AsyncMock(
        side_effect=MediaDownloadError("403", 403)
    )
    value.dy_client.get_video_by_id = AsyncMock(
        side_effect=DataFetchError("ACCOUNT_VERIFY")
    )
    monkeypatch.setattr(config, "DY_MEDIA_REFRESH_ON_FAILURE", True)
    post = {
        "aweme_id": "123",
        "video": {
            "play_addr": {"url_list": ["https://example.invalid/video"]}
        },
    }

    with pytest.raises(DataFetchError, match="ACCOUNT_VERIFY"):
        await value.get_aweme_media(post)

    value.dy_client.get_aweme_media = AsyncMock(side_effect=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await value.get_aweme_media(post)
    assert collection_status(tmp_path, "media")[0]["status"] == "interrupted"


def test_failure_reason_never_keeps_arbitrary_response_text():
    from tools.collection_status import failure_reason

    assert failure_reason(DataFetchError("private_token_123")) == "DataFetchError"
    assert failure_reason(DataFetchError("HTTP 503")) == "HTTP 503"
    assert (
        failure_reason(
            DataFetchError("COLLECTION_INCOMPLETE: creator_pagination_stalled")
        )
        == "creator_pagination_stalled"
    )


@pytest.mark.asyncio
async def test_creator_invalid_page_is_failure():
    client = DouYinClient.__new__(DouYinClient)
    client.get_user_aweme_posts = AsyncMock(return_value={"has_more": False})
    with pytest.raises(DataFetchError, match="invalid_creator_page"):
        await client.get_all_user_aweme_posts("creator")


@pytest.mark.asyncio
async def test_creator_checkpoints_only_whole_pages_after_callback(monkeypatch, capsys):
    monkeypatch.setattr(config, "STREAM_ITEMS", True)
    monkeypatch.setattr(config, "DY_CREATOR_RESUME_CURSOR", "saved")
    monkeypatch.setattr(config, "CRAWLER_MAX_NOTES_COUNT", 2)
    client = DouYinClient.__new__(DouYinClient)
    client.get_user_aweme_posts = AsyncMock(side_effect=[
        {"has_more": 1, "max_cursor": "next", "aweme_list": [{"aweme_id": "8"}]},
        {"has_more": 0, "aweme_list": [{"aweme_id": "9"}, {"aweme_id": "10"}]},
    ])
    delivered = []
    async def collect(items):
        delivered.extend(item["aweme_id"] for item in items)
    await client.get_all_user_aweme_posts("creator", collect)
    assert delivered == ["8", "9"]
    assert [call.args[1] for call in client.get_user_aweme_posts.await_args_list] == ["saved", "next"]
    events = [json.loads(line.split(" ", 1)[1]) for line in capsys.readouterr().out.splitlines()]
    assert events == [{"cursor": "saved", "next": "next", "ids": ["8"], "exhausted": False}]

    # A page with no more posts may have no items and should still be recorded.
    client.get_user_aweme_posts = AsyncMock(return_value={"has_more": 0, "aweme_list": []})
    await client.get_all_user_aweme_posts("creator", collect)
    assert json.loads(capsys.readouterr().out.split(" ", 1)[1]) == {
        "cursor": "saved", "next": "", "ids": [], "exhausted": True,
    }

    client.get_user_aweme_posts = AsyncMock(return_value={
        "has_more": 1, "max_cursor": "next", "aweme_list": [{"aweme_id": "8"}],
    })
    with pytest.raises(RuntimeError, match="media incomplete"):
        await client.get_all_user_aweme_posts("creator", AsyncMock(side_effect=RuntimeError("media incomplete")))
    assert not capsys.readouterr().out
