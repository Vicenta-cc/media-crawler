"""Opt-in, task-bound batches using the existing Douyin client and exporters."""
import asyncio
import json
import os
import tempfile
from pathlib import Path

import config
from store import douyin as douyin_store
from tools.collection_status import CollectionIncompleteError
from tools.geographic_continuation import ContinuationStore, read_summary, uncertain
from var import source_keyword_var

from .exception import EmptyCreatorProfileError
from .field import PublishTimeType, SearchSortType
from .pacing import jittered_sleep, record_content_ok, record_silent_risk


async def fence(crawler):
    route = getattr(crawler, "_bound_proxy_session", None)
    if route is None or not getattr(route.snapshot, "managed", False) or not route.snapshot.account_id:
        raise ValueError("geographic continuation requires a bound managed account")
    await route.check_stop_async()
    return route.snapshot.account_id


async def enrich_author(crawler, store, item, account):
    """Reuse original enrichment/retry code, recording each actual request first."""
    author = (item.get("author") or {}).get("sec_uid")
    if not author or not config.DY_FETCH_AUTHOR_PROFILE:
        await crawler._enrich_author_profile(item)
        return
    cached = store.author(account, author)
    if cached and cached["status"] in {"pending", "empty_response"}:
        uncertain()
    crawler._author_profile_cache = {}
    if cached:
        crawler._author_profile_cache[author] = json.loads(cached["body"])
        await crawler._enrich_author_profile(item)
        return

    original = crawler.dy_client.get_user_info
    control_errors = []
    failure = []

    async def checkpoint(action):
        try:
            await fence(crawler)
            return action()
        except BaseException as error:
            control_errors.append(error)
            raise

    async def recorded_get_user_info(user_id):
        await checkpoint(lambda: store.start_author_request(account, user_id))
        try:
            result = await original(user_id)
        except EmptyCreatorProfileError:
            failure.append("empty_response")
            await checkpoint(lambda: store.finish_author(account, user_id, "empty_response"))
            raise
        except BaseException as error:
            # A cancelled/denied request remains in-flight. The original helper
            # decides which failures can be tolerated; its caller records that
            # decision only if it actually returns normally.
            failure.append(type(error).__name__)
            raise
        profile = (result or {}).get("user") or {}
        await checkpoint(lambda: store.finish_author(account, user_id,
            "complete" if profile.get("ip_location") else "missing_ip", profile))
        return result

    crawler.dy_client.get_user_info = recorded_get_user_info
    try:
        await crawler._enrich_author_profile(item)
        if control_errors:
            raise control_errors[0]
        await fence(crawler)
        cached = store.author(account, author)
        if cached and cached["status"] in {"pending", "empty_response"}:
            store.finish_author(account, author, "failed", reason=failure[-1] if failure else "unknown")
    finally:
        crawler.dy_client.get_user_info = original
        crawler._author_profile_cache = {}


async def collect_comments(crawler, store, content_id):
    if not config.ENABLE_GET_COMMENTS or config.CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES <= 0:
        return
    crawler._raise_if_risk_halted()

    async def save_comments(aweme_id, comments):
        await fence(crawler)
        for comment in comments:
            store.save_comment(aweme_id, comment)

    try:
        await crawler.dy_client.get_aweme_all_comments(
            aweme_id=content_id,
            crawl_interval=config.CRAWLER_MAX_SLEEP_SEC,
            is_fetch_sub_comments=config.ENABLE_GET_SUB_COMMENTS,
            callback=save_comments,
            max_count=config.CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES,
        )
        await jittered_sleep(config.CRAWLER_MAX_SLEEP_SEC)
    except Exception as error:
        crawler._record_risk_halt(error)
        raise


async def publish(crawler, store):
    for content_id, item in store.items():
        await fence(crawler)
        await douyin_store.update_douyin_aweme(aweme_item=item)
        for comment in store.comments(content_id):
            await douyin_store.update_dy_aweme_comment(content_id, comment)
    summary = (store.summary() if hasattr(store, "summary") else
               read_summary(store.path, store.options["scope_id"], store.query_id, store.batch_id))
    summary.update({key: store.options[key] for key in ("scope_id", "query_id", "batch_id")})
    root = Path(config.SAVE_DATA_PATH) / "douyin" / "collection_status"
    root.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".geo-", dir=root)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(summary, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        await fence(crawler)
        os.replace(temporary, root / "geographic_summary.json")
    finally:
        Path(temporary).unlink(missing_ok=True)


def extract_item(value):
    if not isinstance(value, dict):
        return None
    item = value.get("aweme_info")
    if not item:
        mix = (value.get("aweme_mix_info") or {}).get("mix_items") or []
        item = mix[0] if mix else None
    if not isinstance(item, dict) or not isinstance(item.get("aweme_id"), str) or not item["aweme_id"]:
        return None
    return item


async def search(crawler):
    account = await fence(crawler)
    keyword = config.KEYWORDS.strip()
    if not keyword or "," in keyword or config.ENABLE_GET_MEIDAS:
        raise ValueError("geographic continuation requires one keyword and no media")
    page_size = max(1, int(config.DY_SEARCH_PAGE_SIZE))
    limit = int(config.CRAWLER_MAX_NOTES_COUNT)
    if limit < 1:
        raise ValueError("geographic continuation requires a positive batch size")
    start_page = max(0, int(config.START_PAGE) - 1)
    parameters = {
        "keyword": keyword, "account_id": account, "page_size": page_size,
        "start_page": start_page, "publish_time": config.PUBLISH_TIME_TYPE,
        "sort": config.DY_SEARCH_SORT, "query_correct_type": config.DY_QUERY_CORRECT_TYPE,
        "collect_comments": config.ENABLE_GET_COMMENTS, "sub_comments": config.ENABLE_GET_SUB_COMMENTS,
        "comment_limit": config.CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES,
        "author_profile": config.DY_FETCH_AUTHOR_PROFILE,
        "skip_profile_verify_regex": config.DY_SKIP_PROFILE_VERIFY_REGEX,
    }
    source_keyword_var.set(keyword)
    options = config.DY_GEOGRAPHIC_CONTINUATION
    if options.get("version") == "dy-geographic-continuation-v3":
        from tools.geographic_continuation_v3 import ContinuationStore as SessionStore
        parameters["search_page_limit"] = max(1, int(config.DY_SEARCH_MAX_PAGES))
        store = SessionStore(options)
    else:
        store = ContinuationStore(options)
    try:
        if store.begin(parameters, limit):
            await publish(crawler, store)
            if hasattr(store, "finish_success"):
                store.finish_success()
            return
        count = store.batch_count()
        while count < limit:
            await fence(crawler)
            state = store.query()
            if state["exhausted"]:
                break
            page = store.page()
            if page is None:
                store.start_page(max(1, int(config.DY_SEARCH_MAX_PAGES)))
                kwargs = dict(keyword=keyword, offset=state["page"] * page_size,
                              publish_time=PublishTimeType(config.PUBLISH_TIME_TYPE), search_id=state["search_id"])
                sort = {"general": SearchSortType.GENERAL, "most_liked": SearchSortType.MOST_LIKE,
                        "latest": SearchSortType.LATEST}[config.DY_SEARCH_SORT]
                if sort is not SearchSortType.GENERAL:
                    kwargs["sort_type"] = sort
                page = await crawler.dy_client.search_info_by_keyword(**kwargs)
                if (not isinstance(page, dict) or not isinstance(page.get("data"), list)
                        or len(page["data"]) > page_size):
                    raise CollectionIncompleteError("COLLECTION_INCOMPLETE: invalid_search_page")
                await fence(crawler)
                store.save_page(page)
                if page["data"]:
                    record_content_ok()
                elif state["page"] > start_page and page.get("status_code") in (None, 0, "0"):
                    from tools.read_result import enabled
                    if not enabled():
                        record_silent_risk("search")
            items = page["data"]
            if not items:
                from tools.read_result import enabled, EmptyOutputError
                if enabled():
                    # The page and its request charge are already durable. Do not
                    # mark the logical batch exhausted or discard completed items.
                    raise EmptyOutputError()
            for entry in items[state["position"]:]:
                if count >= limit:
                    break
                await fence(crawler)
                item = extract_item(entry)
                if item and not store.seen(item["aweme_id"]):
                    content_id = item["aweme_id"]
                    store.start_item(content_id, item, count)
                    await crawler.wait_for_content_slot(content_id)
                    await enrich_author(crawler, store, item, account)
                    await collect_comments(crawler, store, content_id)
                    await crawler._attach_route_provenance(item)
                    await fence(crawler)
                    store.complete_item(content_id, item)
                    count += 1
                store.advance()
            state = store.query()
            if state["position"] >= len(items):
                stalled = 0 if state["page_emitted"] else state["no_progress"] + 1
                exhausted = not items or page.get("has_more") is not None and not bool(page["has_more"])
                store.advance(next_page=True, search_id=str((page.get("extra") or {}).get("logid") or ""),
                              exhausted=exhausted, no_progress=stalled)
                if not exhausted and stalled >= max(1, int(config.DY_SEARCH_MAX_NO_PROGRESS_PAGES)):
                    raise CollectionIncompleteError("COLLECTION_INCOMPLETE: search_pagination_stalled")
                if not exhausted and count < limit:
                    await jittered_sleep(config.CRAWLER_MAX_SLEEP_SEC)
        await fence(crawler)
        store.complete_batch()
        await publish(crawler, store)
        if hasattr(store, "finish_success"):
            store.finish_success()
    except BaseException as error:
        if hasattr(store, "reconcile_failure"):
            try:
                reconciled = store.reconcile_failure(error)
            except BaseException as reconciliation_error:
                raise RuntimeError("GEOGRAPHIC_CONTINUATION_RESULT_UNKNOWN") from reconciliation_error
            if not reconciled:
                if isinstance(error, asyncio.CancelledError):
                    raise
                raise RuntimeError("GEOGRAPHIC_CONTINUATION_RESULT_UNKNOWN") from error
        raise
    finally:
        store.close()
