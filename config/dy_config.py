# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/config/dy_config.py
# GitHub: https://github.com/NanmiCoder
# Licensed under NON-COMMERCIAL LEARNING LICENSE 1.1
#

# 声明：本代码仅供学习和研究目的使用。使用者应遵守以下原则：
# 1. 不得用于任何商业用途。
# 2. 使用时应遵守目标平台的使用条款和robots.txt规则。
# 3. 不得进行大规模爬取或对平台造成运营干扰。
# 4. 应合理控制请求频率，避免给目标平台带来不必要的负担。
# 5. 不得用于任何非法或不当的用途。
#
# 详细许可条款请参阅项目根目录下的LICENSE文件。
# 使用本代码即表示您同意遵守上述原则和LICENSE中的所有条款。

# Douyin platform configuration
PUBLISH_TIME_TYPE = 0
DY_SEARCH_SORT = "general"  # general | most_liked | latest

# 1 = let Douyin auto-correct the query, 0 = search the literal keyword
DY_QUERY_CORRECT_TYPE = 1

# Search API returns up to this many results per offset page.
# Keep pagination stride equal to the requested count to avoid page overlap.
DY_SEARCH_PAGE_SIZE = 15
DY_SEARCH_MAX_PAGES = 1000
DY_SEARCH_MAX_NO_PROGRESS_PAGES = 3
DY_SKIP_AWEME_IDS_FILE = ""
DY_CREATOR_RESUME_CURSOR = None  # Set by the managed, single-creator streaming launcher.
DY_REUSABLE_CONTENT_DB = ""
DY_FETCH_AUTHOR_PROFILE = False  # search mode: enrich each stored item's author from the user profile API (follower_count, signature, verification)
DY_GEOGRAPHIC_CONTINUATION = None  # Explicit task-bound state; ordinary search does not use it.
# 打开抖音首页遇到瞬时网络错误（如 net::ERR_NETWORK_CHANGED）时的重试次数与退避秒数（第 n 次重试等 n×退避秒）
DY_PAGE_LOAD_RETRIES = 2
DY_PAGE_LOAD_RETRY_BACKOFF_SECONDS = 3.0
DY_REQUEST_SCHEDULER_DB = ""
DY_REQUEST_MIN_INTERVAL = 2.0
DY_REQUESTS_PER_MINUTE = 30
DY_REQUEST_CONCURRENCY = 1
DY_REQUEST_COOLDOWN_SECONDS = 300.0
# Per-account pacing on top of the shared per-IP gate, keyed dy:account:<MEDIACRAWLER_ACCOUNT_ID>.
DY_ACCOUNT_REQUESTS_PER_MINUTE = 20
DY_ACCOUNT_MIN_INTERVAL = 3.0
# Randomise pacing waits by ±this fraction (never below 0.5× base); 0 disables.
DY_PACING_JITTER = 0.4
# Search mode: skip the author profile request when enterprise_verify_reason matches (re.search).
DY_SKIP_PROFILE_VERIFY_REGEX = ""

# Space media GETs and URL refreshes, including fallbacks. No burst on retry.
DY_MEDIA_REQUEST_INTERVAL = 5.0
# At most two candidate URLs, then one detail refresh and two fresh URLs.
DY_MEDIA_MAX_URL_ATTEMPTS = 2
DY_MEDIA_REFRESH_ON_FAILURE = True

# Specify DY video URL list (supports multiple formats)
# Supported formats:
# 1. Full video URL: "https://www.douyin.com/video/7525538910311632128"
# 2. URL with modal_id: "https://www.douyin.com/user/xxx?modal_id=7525538910311632128"
# 3. The search page has modal_id: "https://www.douyin.com/root/search/python?modal_id=7525538910311632128"
# 4. Short link: "https://v.douyin.com/drIPtQ_WPWY/"
# 5. Pure video ID: "7280854932641664319"
DY_SPECIFIED_ID_LIST = [
    "https://www.douyin.com/video/7525538910311632128",
    "https://v.douyin.com/drIPtQ_WPWY/",
    "https://www.douyin.com/user/MS4wLjABAAAATJPY7LAlaa5X-c8uNdWkvz0jUGgpw4eeXIwu_8BhvqE?from_tab_name=main&modal_id=7525538910311632128",
    "7202432992642387233",
    # ........................
]

# Specify DY creator URL list (supports full URL or sec_user_id)
# Supported formats:
# 1. Complete creator homepage URL: "https://www.douyin.com/user/MS4wLjABAAAATJPY7LAlaa5X-c8uNdWkvz0jUGgpw4eeXIwu_8BhvqE?from_tab_name=main"
# 2. sec_user_id: "MS4wLjABAAAATJPY7LAlaa5X-c8uNdWkvz0jUGgpw4eeXIwu_8BhvqE"
DY_CREATOR_ID_LIST = [
    "https://www.douyin.com/user/MS4wLjABAAAATJPY7LAlaa5X-c8uNdWkvz0jUGgpw4eeXIwu_8BhvqE?from_tab_name=main",
    "MS4wLjABAAAATJPY7LAlaa5X-c8uNdWkvz0jUGgpw4eeXIwu_8BhvqE"
    # ........................
]

# Bound creator work even if the platform keeps advertising more pages.
DY_CREATOR_MAX_PAGES = 1000
DY_CREATOR_MAX_NO_PROGRESS_PAGES = 3
