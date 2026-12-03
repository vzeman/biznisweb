"""ROY source membership must pass the real publication audit, including churn."""
import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from graphql import print_ast

import export_orders as reporting
from scripts.reporting_migration_host_gate import InventoryProbeAudit
from tests.test_reporting_order_inventory import Clock, DAY, MutableAPI, order


class RoyCompleteOrderInventoryTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.clock = Clock()
        for target, replacement in (("export_orders.time.monotonic", self.clock.monotonic),
                                    ("export_orders.time.sleep", self.clock.sleep)):
            patcher = patch(target, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.exp = reporting.BizniWebExporter("https://example.invalid/graphql", "synthetic",
                                             project_name="roy", order_facts_only=True)
        self.exp.cache_dir = Path(self.folder.name)
        self.exp.prepare_reporting_status_identity = Mock()
        self.exp.cache_days_threshold = 0
        self.api = MutableAPI([order(i) for i in range(1, 91)])
        self.exp.client = self.api
        self.incomplete = []
        self.diagnostics = []
        self.audit = InventoryProbeAudit(self.incomplete, self.diagnostics.append)
        self.proven_overlaps = 0
        execute = self.api.execute

        def observed(query, variable_values=None):
            document = getattr(query, "document", query)
            roots = tuple(sorted(selection.name.value for operation in document.definitions
                                 if hasattr(operation, "operation") for selection in operation.selection_set.selections))
            context = self.audit.context(self.api, roots, variable_values)
            value = execute(query, variable_values=variable_values)
            if context is not None:
                ids = {str(row["id"]) for row in value.get("getOrderList", {}).get("data", [])}
                if ids.intersection(context["seen_ids"]):
                    self.proven_overlaps += 1
            self.audit.observe(self.api, roots, variable_values, value,
                               hashlib.sha256(print_ast(document).encode()).hexdigest(), context)
            return value

        self.api.execute = observed
        scanner = reporting.scan_reporting_order_inventory
        patcher = patch.object(reporting, "scan_reporting_order_inventory",
                               side_effect=lambda *a, **k: self.audit.scan(scanner, *a, **k))
        patcher.start()
        self.addCleanup(patcher.stop)

    def fetch(self):
        return self.exp.fetch_orders(DAY, DAY)

    def test_policy_is_enabled_for_roy_and_unconfigured_projects_remain_disabled(self):
        self.assertTrue(self.exp.complete_order_inventory_enabled)
        self.assertTrue(reporting.load_reporting_order_inventory_policy("roy"))
        with patch("export_orders.project_dir", return_value=Path(self.folder.name)):
            self.assertFalse(reporting.load_reporting_order_inventory_policy("synthetic"))

    def test_same_timestamp_membership_beyond_failed_offset_passes_real_host_audit(self):
        self.api.rows = {i: order(i) for i in range(1, 3716)}
        with patch.object(self.exp, "fetch_all_orders_bulk", side_effect=AssertionError("legacy must not run")):
            result = self.fetch()
        self.assertEqual(list(range(1, 3716)), [int(row["id"]) for row in result])
        self.assertEqual({"order_id"}, {p["params"]["order_by"] for p in self.api.pages})
        self.assertGreater(self.proven_overlaps, 1)
        self.assertTrue(self.audit.complete())
        self.assertEqual([], self.incomplete)
        self.assertEqual([], self.diagnostics)
        cache = json.loads(self.exp.get_cache_filename(DAY).read_text(encoding="utf-8"))
        self.assertEqual("roy", cache["complete_inventory"]["project"])
        self.assertEqual(3715, cache["complete_inventory"]["inventory_count"])
        self.assertEqual(3715, cache["complete_inventory"]["anchor_max_id"])
        self.assertEqual(result, self.exp.load_from_cache(DAY))

    def test_new_backdated_head_during_read_is_deferred_to_next_scan(self):
        def insert(api, variables):
            if len(api.pages) == 2:
                api.rows[91] = order(91)
        self.api.before = insert
        self.assertEqual(list(range(1, 91)), [int(row["id"]) for row in self.fetch()])
        self.assertTrue(self.audit.complete())
        self.assertEqual([], self.incomplete)

    def test_corrupted_page_still_rejects_without_partial_cache(self):
        def corrupt(api, variables, result):
            if len(api.pages) == 3:
                rows = result["getOrderList"]["data"]
                rows[1] = copy.deepcopy(rows[0])
        self.api.after = corrupt
        with self.assertRaises(RuntimeError):
            self.fetch()
        self.assertFalse(self.audit.complete())
        self.assertTrue(self.incomplete)
        self.assertEqual([], list(self.exp.cache_dir.iterdir()))

    def test_all_date_entry_points_use_complete_membership(self):
        for name in ("fetch_orders_for_month", "fetch_orders_for_period", "_fetch_orders_original"):
            with self.subTest(name=name), patch.object(self.exp, "should_use_cache", return_value=False):
                self.api.pages.clear()
                result = getattr(self.exp, name)(DAY, DAY)
                self.assertEqual(90, len(result))
                self.assertEqual({"order_id"}, {p["params"]["order_by"] for p in self.api.pages})
                self.assertTrue(self.audit.complete())
                self.assertEqual([], self.incomplete)

    def test_ordinary_cross_page_duplicate_is_still_forbidden(self):
        params = {"params": {"limit": 30, "sort": "DESC", "order_by": "pur_date"}}
        first = {"getOrderList": {"data": [order(2), order(1)],
                                  "pageInfo": {"hasNextPage": True, "nextCursor": 2}}}
        self.audit.observe(self.api, ("getOrderList",), params, first, "synthetic", None)
        params["params"]["cursor"] = 2
        with self.assertRaisesRegex(RuntimeError, "inventory-page-invalid"):
            self.audit.observe(self.api, ("getOrderList",), params, first, "synthetic", None)
        self.assertTrue(self.incomplete)

    def test_complete_read_still_blocks_unknown_shipped_payment_before_cache(self):
        self.api.rows[1]["price_elements"] = [{"type": "payment", "reference_id": "UNREVIEWED",
                                                "title": "Synthetic unrecognized method"}]
        self.exp.realized_revenue_settings["unsupported_shipped_merchandise_policy"] = "error"
        with self.assertRaises(reporting.UnsupportedShippedPaymentError):
            self.fetch()
        self.assertTrue(self.audit.complete())
        self.assertEqual([], list(self.exp.cache_dir.iterdir()))


if __name__ == "__main__":
    unittest.main()
