import unittest

from elliottlib import errata
from elliottlib.bzutil import ADVISORY_ATTACHED_LABEL, JIRABugTracker
from flexmock import flexmock


class TestJIRABugTracker(unittest.TestCase):
    def test_update_bug_status_same(self):
        bug = flexmock(id=123, status="status1")
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)

        jira = JIRABugTracker({})
        jira.update_bug_status(bug, target_status='status1')

    def test_update_bug_status(self):
        bug = flexmock(id=123, status="status1")
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        client = flexmock()
        client.should_receive("transition_issue").with_args(bug.id, 'status2')

        jira = JIRABugTracker({})
        jira._client = client
        jira.update_bug_status(bug, target_status='status2', log_comment=False)

    def test_update_bug_status_with_comment(self):
        bug = flexmock(id=123, status="status1")
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        client = flexmock()
        client.should_receive("transition_issue").with_args(bug.id, 'status2')
        comment = 'Elliott changed bug status from status1 to status2.\ncomment'
        flexmock(JIRABugTracker).should_receive("add_comment").with_args(
            bug.id,
            comment,
            private=True,
            noop=False,
        )

        jira = JIRABugTracker({})
        jira._client = client
        jira.update_bug_status(bug, target_status='status2', comment='comment')

    def test_add_comment_private(self):
        bug = flexmock(id=123)
        client = flexmock()
        flexmock(client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(client)
        client = flexmock()
        client.should_receive("add_comment").with_args(
            bug.id,
            'comment',
            visibility={'type': 'group', 'value': 'Red Hat Employee'},
        )

        jira = JIRABugTracker({})
        jira._client = client
        jira.add_comment(bug.id, 'comment', private=True)


class TestJIRABugTrackerCommentOnAdvisoryAttach(unittest.TestCase):
    def test_skips_already_attached_bug(self):
        login_client = flexmock()
        flexmock(login_client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(login_client)

        jira = JIRABugTracker({})
        flexmock(jira).should_receive("get_bug").with_args("OCPBUGS-1").and_return(flexmock(is_attached=True))
        flexmock(jira).should_receive("add_comment").never()

        commented = jira.comment_on_advisory_attach(["OCPBUGS-1"], 12345)
        self.assertEqual(commented, [])

    def test_comments_on_new_bug(self):
        login_client = flexmock()
        flexmock(login_client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(login_client)

        jira = JIRABugTracker({})
        flexmock(jira).should_receive("get_bug").with_args("OCPBUGS-1").and_return(flexmock(is_attached=False))
        comment = "This bug was attached to advisory https://errata.devel.redhat.com/advisory/12345"
        flexmock(jira).should_receive("add_comment").with_args("OCPBUGS-1", comment, private=True).once()

        commented = jira.comment_on_advisory_attach(["OCPBUGS-1"], 12345)
        self.assertEqual(commented, ["OCPBUGS-1"])

    def test_noop_does_not_comment(self):
        login_client = flexmock()
        flexmock(login_client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(login_client)

        jira = JIRABugTracker({})
        flexmock(jira).should_receive("get_bug").with_args("OCPBUGS-1").and_return(flexmock(is_attached=False))
        flexmock(jira).should_receive("add_comment").never()

        commented = jira.comment_on_advisory_attach(["OCPBUGS-1"], 12345, noop=True)
        self.assertEqual(commented, [])

    def test_continues_after_comment_failure(self):
        login_client = flexmock()
        flexmock(login_client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(login_client)

        jira = JIRABugTracker({})
        flexmock(jira).should_receive("get_bug").and_return(flexmock(is_attached=False))
        comment = "This bug was attached to advisory https://errata.devel.redhat.com/advisory/12345"
        flexmock(jira).should_receive("add_comment").with_args("OCPBUGS-1", comment, private=True).and_raise(
            Exception("boom")
        )
        flexmock(jira).should_receive("add_comment").with_args("OCPBUGS-2", comment, private=True).once()

        commented = jira.comment_on_advisory_attach(["OCPBUGS-1", "OCPBUGS-2"], 12345)
        self.assertEqual(commented, ["OCPBUGS-2"])


class TestJIRABugTrackerMarkAttached(unittest.TestCase):
    def test_mark_attached_adds_label(self):
        login_client = flexmock()
        flexmock(login_client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(login_client)

        jira = JIRABugTracker({})
        issue = flexmock()
        issue.should_receive("add_field_value").with_args('labels', ADVISORY_ATTACHED_LABEL).once()
        client = flexmock()
        client.should_receive("issue").with_args("OCPBUGS-1").and_return(issue)
        jira._client = client

        jira.mark_attached("OCPBUGS-1")

    def test_mark_attached_noop_does_not_touch_client(self):
        login_client = flexmock()
        flexmock(login_client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(login_client)

        jira = JIRABugTracker({})
        client = flexmock()
        client.should_receive("issue").never()
        jira._client = client

        jira.mark_attached("OCPBUGS-1", noop=True)


class TestJIRABugTrackerAttachBugs(unittest.TestCase):
    def test_attach_bugs_marks_only_newly_commented(self):
        login_client = flexmock()
        flexmock(login_client).should_receive("fields").and_return([])
        flexmock(JIRABugTracker).should_receive("login").and_return(login_client)

        jira = JIRABugTracker({})
        advisory_obj = flexmock(errata_id=12345)
        flexmock(errata).should_receive("add_jira_bugs_with_retry").with_args(
            advisory_obj,
            ["OCPBUGS-1", "OCPBUGS-2"],
            noop=False,
        ).and_return("result")
        flexmock(jira).should_receive("comment_on_advisory_attach").with_args(
            ["OCPBUGS-1", "OCPBUGS-2"],
            12345,
            noop=False,
        ).and_return(["OCPBUGS-1"])
        flexmock(jira).should_receive("mark_attached").with_args("OCPBUGS-1", noop=False).once()

        result = jira.attach_bugs(["OCPBUGS-1", "OCPBUGS-2"], advisory_obj=advisory_obj)
        self.assertEqual(result, "result")


if __name__ == '__main__':
    unittest.main()
