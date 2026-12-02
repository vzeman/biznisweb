"""A lagging build search cannot replace exact, direct build evidence."""
import copy
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts import deploy_vevo_report as deploy


class ExactBuildDiscoveryTests(unittest.TestCase):
    def setUp(self):
        self.obj = object.__new__(deploy.Deployment)
        self.obj.commit = "a" * 40
        self.ecr = Mock()
        self.ecr.describe_images.return_value = {"imageDetails": [{"imageDigest": "sha256:" + "b" * 64}]}
        self.obj.session = SimpleNamespace(client=Mock(return_value=self.ecr))
        self.run = {"id": 123, "head_sha": self.obj.commit, "head_branch": "main",
                    "status": "completed", "conclusion": "success", "event": "push",
                    "path": ".github/workflows/build-and-push-ecr.yml",
                    "repository": {"full_name": "vzeman/biznisweb"},
                    "head_repository": {"full_name": "vzeman/biznisweb"}}

    def test_missing_filtered_index_uses_recent_discovery_and_direct_exact_proof(self):
        with patch.object(deploy, "gh", side_effect=[{"workflow_runs": []},
                          {"workflow_runs": [copy.deepcopy(self.run)]}, self.run]) as read:
            image, run_id = self.obj.exact_image()
        self.assertTrue(image.endswith("sha256:" + "b" * 64))
        self.assertEqual("123", run_id)
        self.assertEqual("repos/vzeman/biznisweb/actions/workflows/build-and-push-ecr.yml/runs?per_page=100",
                         read.call_args_list[1].args[0])
        self.assertEqual("repos/vzeman/biznisweb/actions/runs/123", read.call_args_list[2].args[0])
        self.ecr.describe_images.assert_called_once_with(repositoryName="vevo-reporting",
                                                        imageIds=[{"imageTag": "git-" + self.obj.commit}])

    def test_present_filtered_build_still_requires_direct_proof_without_fallback(self):
        with patch.object(deploy, "gh", side_effect=[{"workflow_runs": [self.run]}, self.run]) as read:
            self.obj.exact_image()
        self.assertEqual(2, read.call_count)

    def test_recent_failed_wrong_source_or_incomplete_runs_never_reach_ecr(self):
        for field, value in (("head_sha", "c" * 40), ("head_branch", "other"),
                             ("status", "in_progress"), ("conclusion", "failure")):
            changed = copy.deepcopy(self.run)
            changed[field] = value
            with self.subTest(field=field), patch.object(deploy, "gh", side_effect=[
                    {"workflow_runs": []}, {"workflow_runs": [changed]}]) as read:
                with self.assertRaisesRegex(RuntimeError, "report-exact-build-not-successful"):
                    self.obj.exact_image()
                self.assertEqual(2, read.call_count)
                self.ecr.describe_images.assert_not_called()

    def test_direct_proof_mismatch_always_rejects_before_image_lookup(self):
        cases = (("id", 999), ("head_sha", "c" * 40), ("head_branch", "other"),
                 ("status", "in_progress"), ("conclusion", "failure"), ("event", "pull_request"),
                 ("path", ".github/workflows/other.yml"), ("repository", {"full_name": "other/repo"}),
                 ("head_repository", {"full_name": "other/repo"}))
        for fallback in (False, True):
            for field, value in cases:
                changed = copy.deepcopy(self.run)
                changed[field] = value
                responses = ([{"workflow_runs": []}] if fallback else [])
                responses += [{"workflow_runs": [self.run]}, changed]
                with self.subTest(field=field, fallback=fallback), patch.object(deploy, "gh", side_effect=responses):
                    with self.assertRaisesRegex(RuntimeError, "report-exact-build-proof-invalid"):
                        self.obj.exact_image()
                    self.ecr.describe_images.assert_not_called()

    def test_read_failure_and_missing_image_remain_failures(self):
        with patch.object(deploy, "gh", side_effect=RuntimeError("read failed")):
            with self.assertRaisesRegex(RuntimeError, "read failed"):
                self.obj.exact_image()
        self.ecr.describe_images.return_value = {"imageDetails": []}
        with patch.object(deploy, "gh", side_effect=[{"workflow_runs": [self.run]}, self.run]):
            with self.assertRaisesRegex(RuntimeError, "report-exact-image-missing"):
                self.obj.exact_image()


if __name__ == "__main__":
    unittest.main()
