import unittest

from scripts.run_discord_bot import _callout_embed


class CalloutRewardDisplayTests(unittest.TestCase):
    def test_callout_has_no_reward_field_and_ends_with_market_cap(self):
        embed = _callout_embed({
            "mint": "ExampleMintAddress",
            "entry_mcap": 12345,
            "decision_features_json": "{}",
            "assessment_json": "{}",
        })
        self.assertNotIn("reward", [field.name.casefold() for field in embed.fields])
        market_cap = next(
            field for field in embed.fields if field.name == "Market cap"
        )
        self.assertEqual(market_cap.value, "$12,345.00")
        self.assertIn("[MAIN]", embed.title)

    def test_test_only_metric_set_is_prominently_labeled(self):
        embed = _callout_embed({
            "mint": "ExampleMintAddress",
            "decision_features_json": "{}",
            "assessment_json": '{"metric_set":"TEST ONLY"}',
        })

        self.assertIn("[TEST ONLY]", embed.title)
        metric_set = next(
            field for field in embed.fields if field.name == "Metric set"
        )
        self.assertEqual(metric_set.value, "TEST ONLY")

    def test_post_callout_thesis_shows_three_brief_evidence_points(self):
        embed = _callout_embed({
            "mint": "ExampleMintAddress",
            "decision_features_json": "{}",
            "assessment_json": (
                '{"groq_post_callout_thesis":{"status":"generated",'
                '"social_evidence":{"posts":[{"post_id":"x-post:123"}]},'
                '"analysis":{"confidence":{"level":"medium"},'
                '"positive_points":['
                '{"text":"The project describes a creator tool."},'
                '{"text":"Posts explain its intended use."},'
                '{"text":"Recent token activity is recorded in the snapshot."},'
                '{"text":"A fourth sentence should not be displayed."}],'
                '"downside":{"text":"Downside: the social sample is limited."}}}}'
            ),
        })
        thesis_field = next(
            field for field in embed.fields if field.name == "Thesis"
        )
        self.assertIn("**Social read**", thesis_field.value)
        self.assertIn("> The project describes a creator tool.", thesis_field.value)
        self.assertIn("The project describes a creator tool.", thesis_field.value)
        self.assertIn("Posts explain its intended use.", thesis_field.value)
        self.assertIn("Recent token activity is recorded in the snapshot.", thesis_field.value)
        self.assertNotIn("fourth sentence", thesis_field.value)
        self.assertNotIn("Downside:", thesis_field.value)

    def test_unavailable_social_evidence_is_explained_in_thesis(self):
        embed = _callout_embed({
            "mint": "ExampleMintAddress",
            "decision_features_json": "{}",
            "assessment_json": (
                '{"groq_post_callout_thesis":{"status":"generated",'
                '"social_evidence":{"posts":[],"x_source":'
                '{"failure_reason":"timeout"}},'
                '"analysis":{"social_evidence_status":'
                '"no usable token-specific social evidence was found",'
                '"positive_points":['
                '{"text":"The provider description says this is a creator tool."},'
                '{"text":"No usable token-specific social evidence was found."}]}}}'
            ),
        })
        thesis_field = next(field for field in embed.fields if field.name == "Thesis")
        self.assertIn("**Token context**", thesis_field.value)
        self.assertIn("X post retrieval timed out", thesis_field.value)
        self.assertNotIn("No usable token-specific social evidence was found.", thesis_field.value)

    def test_token_art_is_shown_as_large_embed_image(self):
        image_url = "https://cdn.example/token.png"
        embed = _callout_embed({
            "mint": "ExampleMintAddress",
            "decision_features_json": (
                '{"token_profile":{"image_url":"'
                + image_url
                + '"}}'
            ),
            "assessment_json": "{}",
        })
        self.assertEqual(embed.image.url, image_url)
        self.assertIsNone(embed.thumbnail.url)


if __name__ == "__main__":
    unittest.main()
