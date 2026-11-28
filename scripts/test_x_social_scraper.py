import unittest
from unittest.mock import Mock
from unittest.mock import patch

import httpx

from app.x_social_scraper import (
    DEFAULT_DEADLINE_SECONDS,
    DEFAULT_REQUEST_TIMEOUT_SECONDS,
    scrape_x_evidence,
)


def _response(url, body, *, status=200, content_type="text/html; charset=utf-8"):
    return httpx.Response(
        status,
        headers={"content-type": content_type},
        text=body,
        request=httpx.Request("GET", url),
    )


def _post_html(post_id, text, published_at, author="example"):
    return (
        '<html><head>'
        f'<meta property="og:description" content="{text}">'
        f'<meta name="twitter:creator" content="@{author}">'
        f'<link rel="canonical" href="https://x.com/{author}/status/{post_id}">'
        '</head><body>'
        f'<time datetime="{published_at}"></time>'
        '</body></html>'
    )


def _viewed_post_html(post_id, views, *, label=None):
    label = label or f"{views:,} views"
    return (
        '<html><head>'
        '<meta property="og:description" content="A post">'
        f'<link rel="canonical" href="https://x.com/example/status/{post_id}">'
        '</head><body>'
        f'<a href="/example/status/{post_id}/analytics" aria-label="{label}">'
        f'{label}</a>'
        '<time datetime="2026-11-15T12:00:00Z"></time>'
        '</body></html>'
    )


class XSocialScraperTests(unittest.TestCase):
    def test_direct_post_extracts_text_author_and_timestamp(self):
        url = "https://twitter.com/example/status/1234567890123456789"
        client = Mock()
        client.get.side_effect = [
            _response(
                url,
                _post_html(
                    "1234567890123456789",
                    "A public post",
                    "2026-10-18T12:00:00Z",
                ),
            ),
            _response(
                "https://x.com/example",
                '<meta property="og:description" content="Builder and artist">',
            ),
        ]

        result = scrape_x_evidence(url, client=client)

        self.assertEqual(result["status"], "available")
        self.assertEqual(result["posts"][0]["text"], "A public post")
        self.assertEqual(result["posts"][0]["author"], "@example")
        self.assertEqual(result["posts"][0]["published_at"], "2026-10-18T12:00:00Z")
        self.assertEqual(result["posts"][0]["extraction_method"], "x_public_html")
        self.assertEqual(result["x_profile"]["description"], "Builder and artist")
        self.assertEqual(result["x_profile"]["handle"], "example")
        self.assertEqual(client.get.call_count, 2)

    def test_profile_extracts_only_first_actual_post_to_limit_requests(self):
        profile = "https://x.com/example"
        ids = ["50", "400", "300", "200", "100"]
        timestamps = {
            "50": "2026-10-17T00:00:00Z",
            "400": "2026-10-18T00:04:00Z",
            "300": "2026-10-18T00:03:00Z",
            "200": "2026-10-18T00:02:00Z",
            "100": "2026-10-18T00:01:00Z",
        }
        body = "<html><body>" + "".join(
            f'<a href="/example/status/{post_id}">post</a>'
            for post_id in ids
        ) + "</body></html>"
        client = Mock()
        client.get.side_effect = [
            _response(profile, body),
            *[
                _response(
                    f"https://x.com/example/status/{post_id}",
                    _post_html(
                        post_id,
                        f"Post {post_id}",
                        timestamps[post_id],
                    ),
                )
                for post_id in ids
            ],
        ]

        result = scrape_x_evidence(profile, client=client)

        self.assertEqual(result["status"], "available")
        self.assertEqual(
            [post["post_id"] for post in result["posts"]],
            ["50"],
        )
        self.assertEqual(client.get.call_count, 2)

    def test_profile_extracts_description_separately_from_posts(self):
        profile = "https://x.com/example"
        client = Mock()
        client.get.side_effect = [
            _response(
                profile,
                '<meta name="description" content="Building useful tools">',
            ),
        ]

        result = scrape_x_evidence(profile, client=client)

        self.assertEqual(result["status"], "available")
        self.assertEqual(result["posts"], [])
        self.assertEqual(
            result["x_profile"]["description"], "Building useful tools"
        )
        self.assertEqual(result["x_profile"]["status"], "available")
        self.assertEqual(result["post_failure_reason"], "no_post_links_found")

    def test_profile_only_extracts_follower_count_without_fetching_posts(self):
        profile = "https://x.com/example"
        client = Mock()
        client.get.return_value = _response(
            profile,
            '<a href="/example/verified_followers">'
            '<span>1.2K</span> <span>Followers</span></a>',
        )

        result = scrape_x_evidence(profile, client=client, include_posts=False)

        self.assertEqual(result["status"], "available")
        self.assertEqual(result["x_profile"]["followers_count"], 1200)
        self.assertEqual(result["x_profile"]["followers_count_status"], "available")
        self.assertEqual(result["posts"], [])
        client.get.assert_called_once()

    def test_profile_follower_parser_does_not_confuse_following_count(self):
        profile = "https://x.com/example"
        client = Mock()
        client.get.return_value = _response(
            profile,
            '<a href="/example/following">900 Following</a>'
            '<a href="/example/verified_followers">17 Followers</a>',
        )

        result = scrape_x_evidence(profile, client=client, include_posts=False)

        self.assertEqual(result["x_profile"]["followers_count"], 17)

    def test_post_extracts_explicit_view_count(self):
        url = "https://x.com/example/status/123"
        client = Mock()
        client.get.return_value = _response(
            url, _viewed_post_html("123", 1_234)
        )

        result = scrape_x_evidence(url, client=client)

        self.assertEqual(result["posts"][0]["views_count"], 1234)
        self.assertEqual(result["posts"][0]["views_count_status"], "available")

    def test_missing_malformed_and_inaccessible_content_is_unavailable(self):
        cases = (
            ("https://x.com/example/status/abc", None, "malformed_post_url"),
            ("https://x.com/example/status/123", _response("https://x.com/example/status/123", "<html></html>"), "post_text_unavailable_or_malformed"),
            ("https://x.com/example/status/123", _response("https://x.com/example/status/123", "limited", status=429), "rate_limited"),
            ("https://x.com/example/status/123", _response("https://x.com/example/status/123", "missing", status=404), "http_404"),
            ("https://x.com/example/status/123", _response("https://x.com/example/status/123", "redirect", status=302), "http_302"),
            ("https://x.com/example/status/123", _response("https://x.com/example/status/123", _post_html("124", "Wrong post", "2026-10-18T12:00:00Z")), "post_text_unavailable_or_malformed"),
        )
        for url, response, reason in cases:
            with self.subTest(reason=reason):
                client = Mock()
                if response is not None:
                    client.get.return_value = response
                result = scrape_x_evidence(url, client=client)
                self.assertEqual(result["status"], "unavailable")
                self.assertEqual(result["failure_reason"], reason)

    def test_timeout_and_missing_profile_posts_remain_unavailable(self):
        client = Mock()
        client.get.side_effect = httpx.ReadTimeout("timeout")
        timeout_result = scrape_x_evidence(
            "https://x.com/example/status/123", client=client
        )
        self.assertEqual(timeout_result["failure_reason"], "timeout")

        empty_client = Mock()
        empty_client.get.return_value = _response(
            "https://x.com/example", "<html><body>No posts</body></html>"
        )
        empty_result = scrape_x_evidence(
            "https://x.com/example", client=empty_client
        )
        self.assertEqual(empty_result["status"], "unavailable")
        self.assertEqual(empty_result["failure_reason"], "no_post_links_found")

    def test_default_request_budget_allows_slower_public_x_responses(self):
        url = "https://x.com/example/status/123"
        client = Mock()
        client.get.return_value = _response(
            url, _post_html("123", "A public post", "2026-10-18T12:00:00Z")
        )
        with patch(
            "app.x_social_scraper._configured_seconds",
            side_effect=lambda _name, default: default,
        ):
            result = scrape_x_evidence(url, client=client)

        self.assertEqual(result["status"], "available")
        self.assertEqual(DEFAULT_REQUEST_TIMEOUT_SECONDS, 2.5)
        self.assertEqual(DEFAULT_DEADLINE_SECONDS, 5.0)
        self.assertEqual(
            client.get.call_args_list[0].kwargs["timeout"],
            DEFAULT_REQUEST_TIMEOUT_SECONDS,
        )

    def test_stale_or_unknown_post_timestamps_are_not_marked_fresh(self):
        url = "https://x.com/example/status/123"
        for timestamp, expected in (
            ("2020-01-01T00:00:00Z", "stale"),
            (None, "unknown"),
        ):
            with self.subTest(expected=expected):
                body = _post_html("123", "Post text", timestamp or "")
                if timestamp is None:
                    body = body.replace('<time datetime=""></time>', "")
                client = Mock()
                client.get.return_value = _response(url, body)

                result = scrape_x_evidence(url, client=client)

                self.assertEqual(result["status"], "available")
                self.assertEqual(result["posts"][0]["freshness"], expected)

    def test_profile_post_rate_limit_is_preserved_when_no_posts_are_readable(self):
        profile = "https://x.com/example"
        client = Mock()
        client.get.side_effect = [
            _response(profile, '<a href="/example/status/123">post</a>'),
            _response("https://x.com/example/status/123", "limited", status=429),
        ]

        result = scrape_x_evidence(profile, client=client)

        self.assertEqual(result["status"], "unavailable")
        self.assertEqual(result["failure_reason"], "rate_limited")


if __name__ == "__main__":
    unittest.main()
