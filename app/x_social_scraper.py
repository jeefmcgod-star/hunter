import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit

import httpx
from bs4 import BeautifulSoup


DEFAULT_REQUEST_TIMEOUT_SECONDS = 0.8
DEFAULT_DEADLINE_SECONDS = 1.8
MAX_POSTS = 1
MAX_PROFILE_CANDIDATES = 6
MAX_HTML_BYTES = 2_000_000
MAX_FRESHNESS_AGE = timedelta(hours=24)
USER_AGENT = "Hunter public social evidence collector/1.0"
_STATUS_ID = re.compile(r"^\d+$")
_PROFILE_HANDLE = re.compile(r"^[A-Za-z0-9_]{1,15}$")
_GENERIC_POST_TEXT = (
    "the post you are looking for could not be found",
    "something went wrong",
    "log in to x",
    "log in to twitter",
)
_SHARED_CLIENT = None
_SHARED_CLIENT_LOCK = threading.Lock()


def _configured_seconds(name, default):
    try:
        value = float(os.getenv(name, default))
    except (TypeError, ValueError):
        return default
    if value <= 0 or value > 10:
        return default
    return value


def _validated_url(url):
    if not isinstance(url, str) or len(url) > 500:
        return None
    try:
        parsed = urlsplit(url.strip())
        host = (parsed.hostname or "").lower().removeprefix("www.")
        if (
            parsed.scheme != "https"
            or host not in {"x.com", "twitter.com"}
            or parsed.username is not None
            or parsed.password is not None
            or parsed.port not in (None, 443)
        ):
            return None
        path = parsed.path.rstrip("/")
        return urlunsplit(("https", parsed.netloc.lower(), path, "", ""))
    except ValueError:
        return None


def _status_id(url):
    path = urlsplit(url).path.split("/")
    for index, part in enumerate(path[:-1]):
        if part.casefold() == "status" and _STATUS_ID.fullmatch(path[index + 1]):
            return path[index + 1]
    return None


def _has_status_segment(url):
    return any(
        part.casefold() == "status"
        for part in urlsplit(url).path.split("/")
    )


def _profile_handle(url):
    if _status_id(url):
        return None
    path = [part for part in urlsplit(url).path.split("/") if part]
    if len(path) != 1 or path[0].casefold() in {"home", "explore", "search", "i"}:
        return None
    return path[0]


def _unavailable(
    source_url, reason, *, method=None, posts=None, started=None,
    x_profile=None,
):
    return {
        "status": "unavailable",
        "source_url": source_url,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "posts": posts or [],
        "x_profile": x_profile or {
            "status": "unavailable",
            "handle": None,
            "description": None,
            "source_url": None,
            "observed_at": None,
            "extraction_method": None,
            "failure_reason": "profile_not_read",
        },
        "extraction_method": method,
        "failure_reason": reason,
        "elapsed_ms": round((time.perf_counter() - started) * 1000, 1)
        if started is not None else 0.0,
    }


def _post_freshness(timestamp):
    if not isinstance(timestamp, str):
        return "unknown"
    try:
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError:
        return "unknown"
    if parsed.tzinfo is None:
        return "unknown"
    age = datetime.now(timezone.utc) - parsed.astimezone(timezone.utc)
    if age < timedelta(0):
        return "future"
    return "fresh" if age <= MAX_FRESHNESS_AGE else "stale"


def _shared_client():
    global _SHARED_CLIENT
    if _SHARED_CLIENT is None:
        with _SHARED_CLIENT_LOCK:
            if _SHARED_CLIENT is None:
                _SHARED_CLIENT = httpx.Client(
                    follow_redirects=False,
                    headers={"User-Agent": USER_AGENT, "Accept": "text/html"},
                )
    return _SHARED_CLIENT


def _post_from_html(response, source_url, expected_id=None):
    soup = BeautifulSoup(response.text, "html.parser")
    text = None
    visible_text = soup.select_one('[data-testid="tweetText"]')
    if visible_text is not None:
        text = visible_text.get_text(" ", strip=True)
    if not text:
        for selector in (
            'meta[property="og:description"]',
            'meta[name="twitter:description"]',
            'meta[name="description"]',
        ):
            element = soup.select_one(selector)
            candidate = element.get("content", "").strip() if element else ""
            if candidate:
                text = candidate
                break
    if not text or any(marker in text.casefold() for marker in _GENERIC_POST_TEXT):
        return None

    canonical = soup.select_one('link[rel="canonical"]')
    permalink = _validated_url(canonical.get("href")) if canonical else None
    permalink = permalink or source_url
    canonical_id = _status_id(permalink)
    if expected_id is not None and canonical_id not in {None, expected_id}:
        return None
    post_id = canonical_id or expected_id
    if not post_id:
        return None

    author = None
    creator = soup.select_one('meta[name="twitter:creator"]')
    if creator:
        author = creator.get("content")
    if not author:
        path = [part for part in urlsplit(permalink).path.split("/") if part]
        if path and path[0].casefold() != "i":
            author = path[0]
    timestamp = None
    time_element = soup.select_one("time[datetime]")
    if time_element:
        timestamp = time_element.get("datetime")
    if not timestamp:
        published = soup.select_one('meta[property="article:published_time"]')
        if published:
            timestamp = published.get("content")

    return {
        "post_id": post_id,
        "text": text[:2000],
        "source_url": source_url,
        "permalink": permalink,
        "published_at": timestamp,
        "freshness": _post_freshness(timestamp),
        "author": author[:100] if isinstance(author, str) else None,
        "extraction_method": "x_public_html",
    }


def _profile_post_urls(response, limit):
    soup = BeautifulSoup(response.text, "html.parser")
    candidates = []
    seen = set()
    for anchor in soup.select("a[href]"):
        href = anchor.get("href")
        if not isinstance(href, str):
            continue
        if href.startswith("/"):
            href = "https://x.com" + href
        url = _validated_url(href)
        post_id = _status_id(url) if url else None
        if url and post_id and post_id not in seen:
            seen.add(post_id)
            candidates.append((post_id, url))
    return candidates[:limit]


def _profile_description_from_html(response):
    soup = BeautifulSoup(response.text, "html.parser")
    for selector in (
        'meta[property="og:description"]',
        'meta[name="twitter:description"]',
        'meta[name="description"]',
    ):
        element = soup.select_one(selector)
        description = element.get("content", "").strip() if element else ""
        if description and not any(
            marker in description.casefold() for marker in _GENERIC_POST_TEXT
        ):
            return description[:1000]
    return None


def _profile_result(response, profile_url, handle):
    description = _profile_description_from_html(response)
    return {
        "status": "available" if description else "unavailable",
        "handle": handle,
        "description": description,
        "source_url": profile_url,
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "extraction_method": "x_public_html" if description else None,
        "failure_reason": None if description else "profile_description_unavailable",
    }


def _profile_for_post_author(post, source_url):
    author = post.get("author")
    handle = author.lstrip("@") if isinstance(author, str) else None
    if not isinstance(handle, str) or not _PROFILE_HANDLE.fullmatch(handle):
        path = [part for part in urlsplit(source_url).path.split("/") if part]
        handle = path[0] if path and path[0].casefold() != "i" else None
    if not isinstance(handle, str) or not _PROFILE_HANDLE.fullmatch(handle):
        return None, None
    return handle, f"https://x.com/{handle}"


def scrape_x_evidence(
    source_url,
    *,
    client=None,
    request_timeout_seconds=None,
    deadline_seconds=None,
    max_posts=MAX_POSTS,
):
    """Extract public X posts and account self-description from an X URL."""
    started = time.perf_counter()
    url = _validated_url(source_url)
    if url is None:
        return _unavailable(None, "invalid_or_unsupported_source_url", started=started)
    if isinstance(max_posts, bool) or not isinstance(max_posts, int) or max_posts < 1:
        return _unavailable(url, "invalid_post_limit", started=started)
    limit = min(max_posts, MAX_POSTS)
    direct_id = _status_id(url)
    if _has_status_segment(url) and direct_id is None:
        return _unavailable(url, "malformed_post_url", started=started)
    request_timeout = request_timeout_seconds or _configured_seconds(
        "HUNTER_X_SCRAPE_REQUEST_TIMEOUT_SECONDS",
        DEFAULT_REQUEST_TIMEOUT_SECONDS,
    )
    deadline = deadline_seconds or _configured_seconds(
        "HUNTER_X_SCRAPE_DEADLINE_SECONDS",
        DEFAULT_DEADLINE_SECONDS,
    )
    owned_client = client is None
    active_client = client or _shared_client()
    try:
        remaining = deadline - (time.perf_counter() - started)
        if remaining <= 0:
            return _unavailable(url, "deadline_exceeded", started=started)
        try:
            response = active_client.get(
                url, timeout=min(request_timeout, remaining)
            )
        except httpx.TimeoutException:
            return _unavailable(url, "timeout", started=started)
        except httpx.HTTPError as error:
            reason = "connection_error" if isinstance(error, httpx.ConnectError) else "request_error"
            return _unavailable(url, reason, started=started)
        if response.status_code == 429:
            return _unavailable(url, "rate_limited", started=started)
        if response.status_code != 200:
            return _unavailable(
                url, f"http_{response.status_code}", started=started
            )
        content_type = response.headers.get("content-type", "").casefold()
        if "html" not in content_type:
            return _unavailable(url, "unexpected_content_type", started=started)
        if len(response.content) > MAX_HTML_BYTES:
            return _unavailable(url, "response_too_large", started=started)

        if direct_id:
            post = _post_from_html(response, url, direct_id)
            if post is None:
                return _unavailable(
                    url, "post_text_unavailable_or_malformed",
                    method="x_public_html", started=started,
                )
            handle, profile_url = _profile_for_post_author(post, url)
            x_profile = {
                "status": "unavailable",
                "handle": handle,
                "description": None,
                "source_url": profile_url,
                "observed_at": None,
                "extraction_method": None,
                "failure_reason": (
                    "profile_handle_unavailable"
                    if profile_url is None else "profile_request_unavailable"
                ),
            }
            remaining = deadline - (time.perf_counter() - started)
            if profile_url is not None and remaining > 0:
                try:
                    profile_response = active_client.get(
                        profile_url, timeout=min(request_timeout, remaining)
                    )
                except httpx.HTTPError:
                    pass
                else:
                    if (
                        profile_response.status_code == 200
                        and "html" in profile_response.headers.get(
                            "content-type", ""
                        ).casefold()
                        and len(profile_response.content) <= MAX_HTML_BYTES
                    ):
                        x_profile = _profile_result(
                            profile_response, profile_url, handle
                        )
            return {
                "status": "available",
                "source_url": url,
                "observed_at": datetime.now(timezone.utc).isoformat(),
                "posts": [post],
                "x_profile": x_profile,
                "extraction_method": "x_public_html",
                "failure_reason": None,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
            }

        if _profile_handle(url) is None:
            return _unavailable(url, "unsupported_profile_url", started=started)
        handle = _profile_handle(url)
        x_profile = _profile_result(response, url, handle)
        candidates = _profile_post_urls(
            response, min(limit, MAX_PROFILE_CANDIDATES)
        )
        posts = []
        post_failures = []
        for post_id, post_url in candidates:
            remaining = deadline - (time.perf_counter() - started)
            if remaining <= 0:
                break
            try:
                post_response = active_client.get(
                    post_url, timeout=min(request_timeout, remaining)
                )
            except httpx.TimeoutException:
                post_failures.append("timeout")
                continue
            except httpx.HTTPError:
                post_failures.append("request_error")
                continue
            if post_response.status_code == 429:
                post_failures.append("rate_limited")
                continue
            if post_response.status_code != 200:
                post_failures.append(f"http_{post_response.status_code}")
                continue
            post_type = post_response.headers.get("content-type", "").casefold()
            if "html" not in post_type:
                post_failures.append("unexpected_content_type")
                continue
            if len(post_response.content) > MAX_HTML_BYTES:
                post_failures.append("response_too_large")
                continue
            post = _post_from_html(post_response, post_url, post_id)
            if post is not None:
                posts.append(post)
            else:
                post_failures.append("post_text_unavailable_or_malformed")

        posts.sort(
            key=lambda post: post.get("published_at") or "",
            reverse=True,
        )
        if not posts:
            if x_profile["status"] == "available":
                return {
                    "status": "available",
                    "source_url": url,
                    "observed_at": datetime.now(timezone.utc).isoformat(),
                    "posts": [],
                    "x_profile": x_profile,
                    "extraction_method": "x_public_html",
                    "failure_reason": None,
                    "post_failure_reason": (
                        post_failures[0] if post_failures
                        else "no_post_links_found"
                    ),
                    "elapsed_ms": round(
                        (time.perf_counter() - started) * 1000, 1
                    ),
                }
            return _unavailable(
                url,
                (
                    post_failures[0] if post_failures
                    else "no_public_posts_extracted"
                ) if candidates else "no_post_links_found",
                method="x_public_html",
                x_profile=x_profile,
                started=started,
            )
        return {
            "status": "available",
            "source_url": url,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "posts": posts[:limit],
            "x_profile": x_profile,
            "extraction_method": "x_public_html",
            "failure_reason": None,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
        }
    finally:
        if owned_client and active_client is not _SHARED_CLIENT:
            active_client.close()
