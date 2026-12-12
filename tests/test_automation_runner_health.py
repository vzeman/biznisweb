import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import invoice_runner
from reporting_core.metrics import automation_metric_defaults, put_metric


def summary(**overrides):
    fields = dict(project="roy", date_from="2026-01-01", date_to="2026-04-01",
                  matched_orders=0, skipped_zero_total_orders=0, skipped_non_cod_orders=0, created_invoices=0,
                  failed_invoices=0, emailed_invoices=0, failed_invoice_emails=0,
                  missing_invoice_ids=0, invoice_status_reconciliation_candidates=0,
                  reconciled_invoice_statuses=0, failed_invoice_status_reconciliations=0,
                  invoice_status_reconciliation_enabled=False,
                  skipped_invoice_status_reconciliations_after_recheck=0,
                  invoice_status_reconciliation_target_name="", invoice_status_reconciliation_target_id=None,
                  dry_run=False, invoice_scan_complete=True)
    return SimpleNamespace(**{**fields, **overrides})


class AutomationRunnerHealthTests(unittest.TestCase):
    def run_summary(self, result, dry_run=False):
        args = invoice_runner.parse_args(["--project", result.project] + (["--dry-run"] if dry_run else []))
        with patch.object(invoice_runner, "load_project_env"), \
             patch.object(invoice_runner, "load_project_settings", return_value={"invoice_generation": {"enabled": True}}), \
             patch.object(invoice_runner, "resolve_reporting_defaults", return_value={"cloudwatch_namespace": "Test"}), \
             patch.object(invoice_runner, "run_invoice_generation", return_value=result), \
             patch.object(invoice_runner, "put_metric") as metric:
            try:
                returned = invoice_runner.run_invoice_runner(args)
                error = None
            except RuntimeError as exc:
                returned, error = None, exc
            return returned, error, metric.call_args_list

    def test_incomplete_or_failed_run_never_emits_success_even_in_dry_run(self):
        for failure in (dict(failed_invoices=1), dict(failed_invoice_emails=1),
                        dict(missing_invoice_ids=1), dict(failed_invoice_status_reconciliations=1),
                        dict(invoice_scan_complete=False), dict(ambiguous_invoice_operations=1)):
            for dry in (False, True):
                with self.subTest(failure=failure, dry=dry):
                    _, error, calls = self.run_summary(summary(**failure), dry)
                    names = [c.args[0] for c in calls]
                    self.assertIsNotNone(error)
                    self.assertNotIn("InvoiceStandaloneRunSucceeded", names)
                    self.assertEqual(names.count("InvoiceStandaloneRunFailed"), 1)
                    self.assertTrue(all(c.args[3]["metric_run_mode"] == ("dry-run" if dry else "live") for c in calls))

    def test_invoice_diagnostics_are_logged_and_health_metrics_are_preserved(self):
        result = summary(matched_orders=12, created_invoices=4, emailed_invoices=3,
                         skipped_zero_total_orders=1, skipped_non_cod_orders=7,
                         invoice_status_reconciliation_candidates=5, reconciled_invoice_statuses=2,
                         invoice_scan_pages=6)
        with patch("builtins.print") as output:
            _, error, calls = self.run_summary(result)
        self.assertIsNone(error)
        self.assertCountEqual([c.args[0] for c in calls], [
            "InvoiceStandaloneBacklogPending", "InvoiceStandaloneAmbiguousOperations",
            "InvoiceStandaloneFullScanAgeHours", "InvoiceStandaloneReviewRequired",
            "InvoiceStandaloneRunSucceeded",
        ])
        output.assert_any_call(
            "Standalone invoice summary: matched=12 created=4 failed=0 emailed=3 "
            "email_failed=0 missing_invoice_ids=0 status_reconciliation_candidates=5 "
            "statuses_reconciled=2 status_reconciliation_failed=0 skipped_zero_total=1 "
            "skipped_non_cod=7 scan_complete=1 scan_pages=6"
        )

    def test_busy_lease_is_neither_success_nor_failed_run(self):
        result, error, calls = self.run_summary(summary(skipped_locked=True, invoice_scan_complete=False))
        self.assertIsNone(error)
        self.assertTrue(result["skipped_locked"])
        self.assertEqual([c.args[0] for c in calls], ["InvoiceStandaloneLeaseBusy"])

    def test_success_is_last_and_reports_backlog(self):
        _, error, calls = self.run_summary(summary(pending_invoice_operations=2, invoice_status_review_required=3))
        self.assertIsNone(error)
        self.assertEqual(calls[-1].args[0], "InvoiceStandaloneRunSucceeded")
        values = {c.args[0]: c.args[1] for c in calls}
        self.assertEqual(values["InvoiceStandaloneBacklogPending"], 2)
        self.assertEqual(values["InvoiceStandaloneReviewRequired"], 3)

    def test_reviewed_closure_is_distinct_from_active_backlog_and_failure(self):
        returned, error, calls = self.run_summary(summary(reviewed_closed_invoice_obligations=1,
                                                         reviewed_invoice_obligation_reviews=0))
        self.assertIsNone(error)
        values = {c.args[0]: c.args[1] for c in calls}
        self.assertEqual(0, values["InvoiceStandaloneBacklogPending"])
        self.assertEqual(1, returned["reviewed_closed_invoice_obligations"])
        self.assertEqual(0, returned["reviewed_invoice_obligation_reviews"])

    def test_review_counts_logged_without_order_details_on_success_and_failure(self):
        for project in ("roy", "vevo"):
            for dry in (False, True):
                for failed in (0, 1):
                    with self.subTest(project=project, dry=dry, failed=failed):
                        result = summary(project=project, dry_run=dry, failed_invoices=failed,
                                         reviewed_closed_invoice_obligations=3,
                                         reviewed_invoice_obligation_reviews=2,
                                         invoice_status_review_required=5, order_numbers=["private"])
                        with patch("builtins.print") as output:
                            returned, error, calls = self.run_summary(result, dry)
                        events = [json.loads(c.args[0]) for c in output.call_args_list
                                  if c.args and c.args[0].startswith("{")]
                        self.assertEqual(events, [{
                            "event": "invoice_review_counts",
                            "project": project,
                            "run_mode": "dry-run" if dry else "live",
                            "reviewed_closed_invoice_obligations": 3,
                            "reviewed_invoice_obligation_reviews": 2,
                        }])
                        values = {c.args[0]: c.args[1] for c in calls}
                        self.assertNotIn("InvoiceStandaloneReviewedClosed", values)
                        self.assertNotIn("InvoiceStandaloneReviewedClosureReview", values)
                        self.assertEqual(5, values["InvoiceStandaloneReviewRequired"])
                        if failed:
                            self.assertIsInstance(error, RuntimeError)
                            self.assertEqual(1, values["InvoiceStandaloneRunFailed"])
                        else:
                            self.assertIsNone(error)
                            self.assertEqual(1, values["InvoiceStandaloneRunSucceeded"])
                            self.assertEqual(3, returned["reviewed_closed_invoice_obligations"])
                            self.assertEqual(2, returned["reviewed_invoice_obligation_reviews"])

    @patch("boto3.client")
    def test_diagnostic_metrics_cannot_satisfy_live_alarm(self, client):
        defaults = {"cloudwatch_namespace": "Test"}
        for dry in (False, True):
            put_metric("InvoiceStandaloneRunSucceeded", 1, "roy", automation_metric_defaults(defaults, dry))
        dimensions = [call.kwargs["MetricData"][0]["Dimensions"] for call in client.return_value.put_metric_data.call_args_list]
        self.assertNotEqual(dimensions[0], dimensions[1])
        self.assertEqual(defaults, {"cloudwatch_namespace": "Test"})


if __name__ == "__main__":
    unittest.main()
