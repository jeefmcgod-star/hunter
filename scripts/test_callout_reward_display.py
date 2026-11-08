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
        self.assertEqual(embed.fields[2].name, "Market cap")
        self.assertEqual(embed.fields[2].value, "$12,345.00")


if __name__ == "__main__":
    unittest.main()
