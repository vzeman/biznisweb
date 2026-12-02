"""Complete product scans survive transient reads and fail closed otherwise."""
import copy
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from gql.transport.exceptions import TransportProtocolError, TransportQueryError, TransportServerError

from api_read_backoff import ReadAwareRequestsHTTPTransport
from export_orders import BizniWebExporter


def page(identity="1", *, more=False, cursor=None):
    return {"getProductList": {"data": [{"id": identity, "title": "Synthetic product"}],
                               "pageInfo": {"hasNextPage": more, "nextCursor": cursor}}}


class ProductInventoryRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.now = 1000.0
        self.waits = []
        for target, replacement in (("export_orders.time.monotonic", lambda: self.now),
                                    ("export_orders.time.sleep", self.sleep)):
            patcher = patch(target, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.exp = BizniWebExporter("https://example.invalid/graphql", "synthetic",
                                   project_name="roy", order_facts_only=True)
        self.transport = ReadAwareRequestsHTTPTransport(url="https://example.invalid/graphql",
                                                       retries=4, timeout=60)
        self.api = SimpleNamespace(transport=self.transport, execute=Mock())
        self.exp.client = self.api

    def sleep(self, delay):
        self.waits.append(delay)
        self.now += delay

    def fetch(self):
        return self.exp.fetch_product_inventory_snapshot()

    def assert_restored_without_cache(self):
        self.assertEqual({}, self.exp._product_inventory_snapshot_cache)
        self.assertIsNone(self.exp._inventory_read_deadline)
        self.assertEqual(4, self.transport.retries)
        self.assertEqual(60, self.transport.default_timeout)

    def test_middle_page_non_json_and_connection_timeout_retry_same_cursor_once(self):
        from requests.exceptions import ReadTimeout

        self.api.execute.side_effect = [page(more=True, cursor=10),
                                        TransportProtocolError("synthetic non-JSON"),
                                        ReadTimeout("synthetic timeout"), page("2")]
        result = self.fetch()
        self.assertEqual(["1", "2"], result["product_id"].tolist())
        params = [call.kwargs["variable_values"]["params"] for call in self.api.execute.call_args_list]
        self.assertEqual([{"limit": 10}] + [{"limit": 10, "cursor": 10}] * 3, params)
        self.assertIn(10, self.waits)
        self.assertIn(20, self.waits)
        result.loc[0, "product_id"] = "changed"
        self.assertEqual(["1", "2"], self.fetch()["product_id"].tolist())
        self.assertEqual(4, self.api.execute.call_count)
        self.assertEqual(4, self.transport.retries)
        self.assertEqual(60, self.transport.default_timeout)

    def test_permanent_http_and_graphql_errors_are_not_replayed(self):
        failures = [TransportServerError("synthetic", code=code) for code in (400, 401, 403, 509)]
        failures.append(TransportQueryError("synthetic", errors=[
            {"extensions": {"code": "GRAPHQL_VALIDATION_FAILED"}}]))
        for failure in failures:
            with self.subTest(failure=type(failure).__name__, code=getattr(failure, "code", None)):
                self.api.execute.reset_mock(side_effect=True)
                self.api.execute.side_effect = failure
                with self.assertRaises(type(failure)):
                    self.fetch()
                self.assertEqual(1, self.api.execute.call_count)
                self.assert_restored_without_cache()

    def test_non_json_quota_status_is_not_mistaken_for_transient_protocol_error(self):
        def quota(*args, **kwargs):
            self.transport.response_status_code = 509
            raise TransportProtocolError("synthetic non-JSON")
        self.api.execute.side_effect = quota
        with self.assertRaises(TransportProtocolError):
            self.fetch()
        self.assertEqual(1, self.api.execute.call_count)
        self.assert_restored_without_cache()

    def test_data_only_http_error_never_becomes_a_successful_inventory(self):
        def unavailable(*args, **kwargs):
            self.transport.response_status_code = 503
            return page()
        self.api.execute.side_effect = unavailable
        with self.assertRaises(TransportServerError):
            self.fetch()
        self.assertEqual(3, self.api.execute.call_count)
        self.assert_restored_without_cache()

    def test_partial_graphql_data_is_rejected_without_retry(self):
        self.api.execute.side_effect = TransportQueryError(
            "synthetic", data=page(), errors=[{"extensions": {"category": "internal"}}])
        with self.assertRaises(TransportQueryError):
            self.fetch()
        self.assertEqual(1, self.api.execute.call_count)
        self.assert_restored_without_cache()

    def test_one_deadline_covers_backoff_and_all_pages(self):
        def slow_page(*args, **kwargs):
            self.now += 3
            return page("2")
        calls = iter([page(more=True, cursor=10), None])
        self.api.execute.side_effect = lambda *a, **k: next(calls) or slow_page()
        with patch("export_orders.PRODUCT_INVENTORY_READ_BUDGET_SEC", 2):
            with self.assertRaisesRegex(RuntimeError, "time limit"):
                self.fetch()
        self.assertEqual(2, self.api.execute.call_count)
        self.assert_restored_without_cache()

    def test_retry_after_cannot_extend_the_scan_budget(self):
        def rate_limit(*args, **kwargs):
            self.transport.response_headers = {"Retry-After": "999999"}
            raise TransportServerError("synthetic", code=429)
        self.api.execute.side_effect = rate_limit
        with self.assertRaisesRegex(RuntimeError, "time limit"):
            self.fetch()
        self.assertEqual(1, self.api.execute.call_count)
        self.assert_restored_without_cache()

    def test_malformed_pages_never_publish_or_cache_partial_catalog(self):
        invalid = [None, {}, {"getProductList": None}]
        for data, info in ((None, {}), ([], {"hasNextPage": "false"}),
                           ([], {"hasNextPage": True, "nextCursor": 20}),
                           ([{}], {"hasNextPage": False}),
                           ([{"id": "2"}], {"hasNextPage": True}),
                           ([{"id": "2"}], {"hasNextPage": True, "nextCursor": 10}),
                           ([{"id": "2"}], {"hasNextPage": True, "nextCursor": True}),
                           ([{"id": "1"}], {"hasNextPage": False})):
            invalid.append({"getProductList": {"data": data, "pageInfo": info}})
        for response in invalid:
            with self.subTest(response=response):
                self.api.execute.side_effect = [page(more=True, cursor=10), copy.deepcopy(response)]
                with self.assertRaises(RuntimeError):
                    self.fetch()
                self.assert_restored_without_cache()

    def test_outer_deadline_is_preserved_and_cannot_be_extended(self):
        self.exp._inventory_read_deadline = self.now + 1
        self.api.execute.side_effect = TransportProtocolError("synthetic")
        with self.assertRaisesRegex(RuntimeError, "time limit"):
            self.fetch()
        self.assertEqual(1001, self.exp._inventory_read_deadline)
        self.assertEqual(4, self.transport.retries)
        self.assertEqual({}, self.exp._product_inventory_snapshot_cache)


if __name__ == "__main__":
    unittest.main()
