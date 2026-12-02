"""Optional weather must not freeze verified sales or weaken financial QA."""
from copy import deepcopy
import unittest

import daily_report_runner as runner
from export_orders import BizniWebExporter


def health():
    return {
        "sources": {
            key: {"key": key, "label": label, "status": "ok", "healthy": True}
            for key, label in (
                ("biznisweb_orders", "Orders"), ("creditnotes", "Creditnotes"),
                ("facebook_ads", "Facebook Ads"), ("google_ads", "Google Ads"),
                ("weather", "Weather"),
            )
        },
        "qa": {},
    }


class OptionalEnrichmentTests(unittest.TestCase):
    def test_weather_failure_stays_visible_but_allows_verified_financial_publication(self):
        for status in ("warning", "error"):
            with self.subTest(status=status):
                value = health()
                weather = value["sources"]["weather"]
                weather.update(status=status, healthy=False)
                expected_weather = deepcopy(weather)
                result = BizniWebExporter._finalize_source_health(value)
                runner.validate_publish_quality(result, "synthetic-weather-period")
                self.assertEqual(expected_weather, result["sources"]["weather"])
                self.assertFalse(result["is_partial"])
                self.assertEqual([], result["partial_sources"])
                self.assertEqual(["Weather"], result["optional_sources_unavailable"])
                self.assertEqual("warning", result["overall_status"])
                self.assertIn("omitted", result["summary"])
                self.assertNotIn("All enabled external sources loaded", result["summary"])

    def test_any_financial_or_unknown_source_failure_still_blocks(self):
        for key in ("biznisweb_orders", "creditnotes", "facebook_ads", "google_ads", "future_source"):
            for status in ("warning", "error"):
                with self.subTest(key=key, status=status):
                    value = health()
                    value["sources"][key] = {"key": key, "label": key, "status": status, "healthy": False}
                    value["sources"]["weather"].update(status="error", healthy=False)
                    result = BizniWebExporter._finalize_source_health(value)
                    self.assertTrue(result["is_partial"])
                    self.assertEqual([key], result["partial_sources"])
                    with self.assertRaises(RuntimeError):
                        runner.validate_publish_quality(result, "synthetic-financial-period")

    def test_weather_cannot_override_any_financial_qa_rejection(self):
        for qa in (
            {"status": "critical", "failure_count": 1},
            {"status": "error", "failure_count": 0},
            {"status": "ok", "failure_count": 1},
        ):
            with self.subTest(qa=qa):
                value = health()
                value["sources"]["weather"].update(status="error", healthy=False)
                value["qa"]["financial_reconciliation"] = {"label": "Financial reconciliation", **qa}
                result = BizniWebExporter._finalize_source_health(value)
                with self.assertRaises(RuntimeError):
                    runner.validate_publish_quality(result, "synthetic-qa-period")

    def test_weather_slot_cannot_exempt_a_different_source_identity(self):
        value = health()
        value["sources"]["weather"] = {
            "key": "biznisweb_orders", "label": "Orders", "status": "error", "healthy": False,
        }
        result = BizniWebExporter._finalize_source_health(value)
        self.assertEqual(["Orders"], result["partial_sources"])
        self.assertEqual([], result["optional_sources_unavailable"])
        with self.assertRaises(RuntimeError):
            runner.validate_publish_quality(result, "synthetic-misbound-source")

    def test_recovered_or_disabled_weather_clears_previous_unavailability(self):
        value = health()
        value["sources"]["weather"].update(status="error", healthy=False)
        BizniWebExporter._finalize_source_health(value)
        for status in ("ok", "disabled"):
            with self.subTest(status=status):
                value["sources"]["weather"].update(status=status, healthy=True)
                result = BizniWebExporter._finalize_source_health(value)
                self.assertEqual([], result["optional_sources_unavailable"])
                self.assertEqual("full", result["overall_status"])
                runner.validate_publish_quality(result, "synthetic-recovered-period")


if __name__ == "__main__":
    unittest.main()
