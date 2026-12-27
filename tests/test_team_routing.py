from pathlib import Path
import importlib.util
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('router', Path(__file__).resolve().parents[1] / 'tools/run_team_editions.py')
router = importlib.util.module_from_spec(spec)
spec.loader.exec_module(router)


class RoutingTests(unittest.TestCase):
    def test_isolation(self):
        env = dict(GITHUB_REPOSITORY='Cyberlurch/NewsAgent2', GITHUB_REF='refs/heads/main',
                   GITHUB_EVENT_NAME='workflow_dispatch', REQUEST='test', GITHUB_RUN_ATTEMPT='1')
        self.assertEqual(router.mode_for(env), 'test')
        for change in (dict(REQUEST="real"), dict(GITHUB_RUN_ATTEMPT="2"), dict(GITHUB_REF="refs/heads/develop"),
                       dict(TEAM_SUBSCRIPTIONS_JSON="x"), dict(GH_TOKEN="x"), dict(GITHUB_EVENT_NAME="pull_request")):
            with self.assertRaises(ValueError):
                router.mode_for({**env, **change})
        active = dict(env, GITHUB_EVENT_NAME='schedule', REQUEST='')
        self.assertEqual(router.mode_for(active), 'real')
        with self.assertRaises(ValueError):
            router.mode_for({**active, 'TEST_RECIPIENTS_CONFIG_JSON':'x'})

    def test_test_claim_is_one_use_and_never_touches_git(self):
        with patch.object(router, 'git', side_effect=AssertionError):
            ledger = router.Claims('test')
            self.assertTrue(ledger('a'*64))
            self.assertFalse(ledger('b'*64))
            self.assertFalse(ledger('a'*64))

    def test_atomic_claim_and_replay(self):
        ledger = router.Claims('real')
        with patch.object(router, 'git', side_effect=['', 'a'*40, 'b'*40, 'c'*40, '']) as git:
            self.assertTrue(ledger('a'*64))
            self.assertFalse(ledger('a'*64))
            self.assertEqual(git.call_args.args, ('push', router.REMOTE, 'c'*40+':'+router.REF))
            with self.assertRaises(ValueError):
                ledger('x@example.test')
        with patch.object(router, 'git', side_effect=['a'*40+' '+router.REF, '', 'a'*40,
                '100644 blob '+'1'*40+'\tclaims.txt', 'a'*64]):
            self.assertFalse(router.Claims('real')('a'*64))
        with patch.object(router, 'git', side_effect=['', 'a'*40, 'b'*40, 'c'*40, OSError()]):
            with self.assertRaises(OSError):
                router.Claims('real')('a'*64)


if __name__ == '__main__':
    unittest.main()
