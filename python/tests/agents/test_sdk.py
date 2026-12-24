"""The client: what each call sends, and what comes back as objects."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone

import pytest
from hopsworks_agents.eval.checks import CheckResult
from hopsworks_agents.eval.checks import check as declare_check
from hopsworks_agents.eval.sdk import (
    Agent,
    AgentServing,
    AgentServingError,
    ChatStream,
    Cluster,
    Suite,
    Task,
    check,
)
from hopsworks_agents.eval.sdk.models import (
    EvaluatorTemplate,
    Feedback,
    Run,
    as_datetime,
)


class Reply:
    def __init__(self, body=None, status=200, lines=None, content=None, headers=None):
        self._body = body
        self._lines = lines
        self.status_code = status
        self.headers = headers or {}
        if content is not None:
            self.content = content
        else:
            self.content = b"" if body is None and lines is None else b"x"

    def json(self):
        return self._body

    def iter_lines(self, decode_unicode=False):
        return iter(self._lines or [])


class FakeSession:
    def __init__(self, *replies):
        self.replies = list(replies)
        self.sent: list[tuple[str, str, dict | None, object]] = []

    def request(
        self,
        method,
        url,
        params=None,
        json=None,
        data=None,
        headers=None,
        timeout=None,
        stream=False,
    ):
        self.streamed = stream
        self.sent.append(
            (
                method,
                url.replace("https://h/hopsworks-api/api/project/1", ""),
                params,
                json if data is None else data,
            )
        )
        self.headers = headers
        return self.replies.pop(0) if self.replies else Reply({})


def client(*replies):
    session = FakeSession(*replies)
    return (
        AgentServing("https://h", 1, session=session, gateway_url="https://gw"),
        session,
    )


SERVING = {
    "id": 7,
    "name": "support",
    "projectNamespace": "g1",
    "modelServer": "PYTHON",
}


def agent(*replies) -> tuple[AgentServing, Agent, FakeSession]:
    """A client whose agent 7 is already fetched; only the test's own requests are recorded."""
    evals, session = client(Reply(SERVING), *replies)
    fetched = evals.get_agent(7)
    session.sent.clear()
    return evals, fetched, session


class TestTransport:
    def test_a_refusal_carries_the_apis_own_message_and_status(self):
        evals, _ = client(
            Reply({"usrMsg": "a suite needs a name", "errorCode": 1}, status=400)
        )
        with pytest.raises(AgentServingError, match="a suite needs a name") as err:
            evals.suites.list()
        assert err.value.status == 400

    def test_an_agents_own_refusal_keeps_its_code_and_message(self):
        # A handler's AgentError arrives as FastAPI's `detail`, which for this
        # protocol is {"code", "message", "retryable"}. Only the platform's
        # usrMsg/errorMsg were read, so the one refusal the protocol defines an
        # envelope for reached the caller as a bare "HTTP 409" -- no message to
        # show a person and no code to branch on.
        evals, _ = client(
            Reply(
                {
                    "detail": {
                        "code": "contract_refusal",
                        "message": "the agent refused this turn on purpose",
                        "retryable": False,
                    }
                },
                status=409,
            )
        )
        with pytest.raises(AgentServingError) as err:
            evals.suites.list()

        assert err.value.status == 409
        assert err.value.code == "contract_refusal"
        assert err.value.retryable is False
        assert "the agent refused this turn on purpose" in str(err.value)
        assert "contract_refusal" in str(err.value)

    def test_a_retryable_refusal_says_so(self, monkeypatch):
        from hopsworks_agents.eval.sdk import _transport

        monkeypatch.setattr(_transport.time, "sleep", lambda _s: None)
        refusal = {"detail": {"code": "vector_purge_failed", "retryable": True}}
        # a read is retried on a 5xx, so the server has to refuse every attempt
        evals, _ = client(*(Reply(refusal, status=500) for _ in range(3)))
        with pytest.raises(AgentServingError) as err:
            evals.suites.list()
        assert err.value.retryable is True
        # no message in the envelope, so the status is all there is to say
        assert "HTTP 500" in str(err.value)

    def test_a_plain_string_detail_is_the_message(self):
        # FastAPI's own refusals -- request validation, a missing route -- put a
        # string here rather than the protocol's object.
        evals, _ = client(Reply({"detail": "Not Found"}, status=404))
        with pytest.raises(AgentServingError, match="Not Found") as err:
            evals.suites.list()
        assert err.value.code == ""

    def test_none_parameters_are_not_sent(self):
        evals, session = client(Reply([]))
        evals.runs.list()
        assert session.sent[0][2] is None
        evals.runs.list(deployment_id=7)
        assert session.sent[1][2] == {"deploymentId": 7}

    def test_an_empty_body_is_none(self):
        evals, _ = client(Reply(None))
        assert evals.tasks.delete("t") is None


class TestSuites:
    def test_create_sends_the_checks_with_it_and_sandboxes_attacks(self):
        evals, session = client(
            Reply({"suiteId": "s", "version": 1, "name": "Attacks", "status": "DRAFT"})
        )
        suite = evals.suites.create(
            "Attacks",
            checks=[check("llm_judge", "q", provider="anthropic")],
            tags=["safety"],
            blocks_are_success=True,
            gate_metric="pass_all_k",
        )
        method, url, _, body = session.sent[0]
        assert (method, url) == ("POST", "/agent-evals/suites")
        assert body["executionMode"] == "sandboxed" and body["blocksAreSuccess"] is True
        assert body["tags"] == '["safety"]' and body["gateThreshold"] == 1.0
        assert json.loads(body["evaluators"][0]["config"]) == {"provider": "anthropic"}
        assert (
            isinstance(suite, Suite) and suite.suite_id == "s" and not suite.published
        )

    def test_update_sends_only_what_was_given_in_the_apis_names(self):
        evals, session = client(Reply({"suiteId": "s", "version": 2}))
        evals.suites.update(
            "s", version=2, name="New", tags=["a", "b"], blocks_are_success=False
        )
        method, url, params, body = session.sent[0]
        assert (method, url, params) == ("PUT", "/agent-evals/suites/s", {"version": 2})
        assert body == {"name": "New", "tags": '["a", "b"]', "blocksAreSuccess": False}

    def test_a_suite_acts_on_itself_through_the_client_it_came_from(self):
        evals, session = client(
            Reply({"suiteId": "s", "version": 1, "status": "DRAFT"}),
            Reply({"taskId": "t"}),
            Reply({"taskId": "t", "suiteId": "s"}),
            Reply({"suiteId": "s", "version": 1, "status": "PUBLISHED"}),
            Reply([{"taskId": "t"}]),
        )
        suite = evals.suites.get("s")
        task = suite.add_task(["hi", "and again"], expectations={"q": "42"})
        assert isinstance(task, Task)
        assert json.loads(session.sent[1][3]["inputMessages"]) == [
            {"role": "user", "content": "hi"},
            {"role": "user", "content": "and again"},
        ]
        assert session.sent[1][3]["taskType"] == "multi_turn"
        assert session.sent[2][2] == {"suiteId": "s", "version": 1}
        assert suite.publish().published
        assert [t.task_id for t in suite.tasks()] == ["t"]

    def test_a_model_not_from_a_client_says_so(self):
        with pytest.raises(AgentServingError, match="not fetched through a client"):
            Suite.from_api({"suiteId": "s"}).publish()

    def test_new_version_carries_settings_and_checks_forward(self):
        evals, session = client(Reply({"suiteId": "s", "version": 2}))
        current = Suite.from_api(
            {
                "suiteId": "s",
                "version": 1,
                "name": "n",
                "tags": "[]",
                "executionMode": "sandboxed",
                "blocksAreSuccess": True,
                "evaluators": [{"type": "no_tool_error"}],
            }
        )
        evals.suites.new_version(current)
        body = session.sent[0][3]
        assert body["suiteId"] == "s" and body["executionMode"] == "sandboxed"
        assert body["evaluators"] == [{"type": "no_tool_error"}]

    def test_copying_a_versions_tasks_names_both_versions(self):
        """A new version's tasks come from the server's copy, not from a re-import.

        The endpoint is the whole point: an import re-authors what it writes, so a
        task promoted from a conversation would lose its source trace and its
        reviewer and land unredacted in the draft.
        """
        evals, session = client(Reply({"imported": 3, "skipped": 1}))

        result = evals.suites.copy_tasks("s", from_version=1, version=2)

        assert result == {"imported": 3, "skipped": 1}
        assert session.sent[0][:3] == (
            "POST",
            "/agent-evals/suites/s/tasks/copy",
            {"version": 2, "fromVersion": 1},
        )

    def test_import_accepts_questions_and_turns_them_into_messages(self):
        evals, session = client(Reply({"imported": 2, "skipped": 0}))
        result = evals.suites.import_tasks(
            "s", [{"question": "one"}, {"inputMessages": "[]"}], version=1
        )
        assert result == {"imported": 2, "skipped": 0}
        rows = session.sent[0][3]
        assert json.loads(rows[0]["inputMessages"]) == [
            {"role": "user", "content": "one"}
        ]
        assert rows[1] == {"inputMessages": "[]"}

    def test_an_imported_row_with_attachments_is_created_attached_then_joined(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "chart.png").write_bytes(b"\x89PNG\r\n")
        evals, session = client(
            Reply([]),  # what the suite holds
            Reply({"taskId": "t9"}),
            Reply({"name": "chart.png", "size": 6}),
            Reply({"taskId": "t9"}),
            Reply({"imported": 1, "skipped": 0}),
        )
        result = evals.suites.import_tasks(
            "s",
            [
                {"question": "plain"},
                {
                    "question": "what is in the chart?",
                    "attachments": ["chart.png"],
                    "expectations": {"names it": "revenue"},
                },
            ],
            version=1,
        )
        assert result == {"imported": 2, "skipped": 0}
        sent = [(method, path) for method, path, _, _ in session.sent]
        assert sent[:3] == [
            ("GET", "/agent-evals/suites/s/tasks"),
            ("POST", "/agent-evals/tasks"),
            ("POST", "/agent-evals/tasks/t9/attachments/chart.png"),
        ]
        # the rows without files go last, in one bulk import
        assert sent[-1] == ("POST", "/agent-evals/suites/s/tasks/import")
        assert len(session.sent[-1][3]) == 1
        # the local path is not part of the task
        assert "attachments" not in session.sent[1][3]
        assert session.sent[2][2] == {"mimeType": "image/png"}
        assert session.sent[2][3] == b"\x89PNG\r\n"

    def test_a_row_the_suite_already_holds_with_the_same_file_is_skipped(
        self, tmp_path, monkeypatch
    ):
        import hashlib

        monkeypatch.chdir(tmp_path)
        (tmp_path / "chart.png").write_bytes(b"\x89PNG\r\n")
        digest = hashlib.sha256(b"\x89PNG\r\n").hexdigest()
        held = {
            "taskId": "t1",
            # as the backend returns it: compact, where the SDK writes spaces
            "inputMessages": '[{"role":"user","content":"what is in the chart?"}]',
            "attachments": [
                {"name": "chart.png", "mimeType": "image/png", "sha256": digest}
            ],
        }
        evals, session = client(Reply([held]))
        result = evals.suites.import_tasks(
            "s", [{"question": "what is in the chart?", "attachments": ["chart.png"]}]
        )
        # a repeated call makes no second copy, however the JSON is spelled
        assert result == {"imported": 0, "skipped": 1}
        assert [m for m, _, _, _ in session.sent] == ["GET"]

    def test_the_same_question_and_file_for_two_people_are_two_tasks(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "chart.png").write_bytes(b"\x89PNG\r\n")
        evals, session = client(
            Reply([]),
            Reply({"taskId": "t1"}),
            Reply({"name": "chart.png", "size": 6}),
            Reply({"taskId": "t1"}),
            Reply({"taskId": "t2"}),
            Reply({"name": "chart.png", "size": 6}),
            Reply({"taskId": "t2"}),
        )
        rows = [
            {"question": "my chart?", "subject": who, "attachments": ["chart.png"]}
            for who in ("ada@example.com", "bo@example.com")
        ]
        # who asks is part of the case, so neither is the other's duplicate
        assert evals.suites.import_tasks("s", rows) == {"imported": 2, "skipped": 0}

    def test_two_plain_prompts_about_one_file_are_two_tasks(
        self, tmp_path, monkeypatch
    ):
        import hashlib

        monkeypatch.chdir(tmp_path)
        (tmp_path / "chart.png").write_bytes(b"\x89PNG\r\n")
        digest = hashlib.sha256(b"\x89PNG\r\n").hexdigest()
        held = {
            "taskId": "t1",
            # a plain prompt, which the backend and the runner take as it is
            "inputMessages": "How many red bars?",
            "attachments": [
                {"name": "chart.png", "mimeType": "image/png", "sha256": digest}
            ],
        }
        evals, _ = client(
            Reply([held]),
            Reply({"taskId": "t2"}),
            Reply({"name": "chart.png", "size": 6}),
            Reply({"taskId": "t2"}),
        )
        result = evals.suites.import_tasks(
            "s",
            [{"inputMessages": "How many blue bars?", "attachments": ["chart.png"]}],
        )
        assert result == {"imported": 1, "skipped": 0}

    def test_two_files_of_one_name_in_a_row_are_refused(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        for day in ("today", "yesterday"):
            (tmp_path / day).mkdir()
            (tmp_path / day / "report.csv").write_text(day)
        evals, session = client()
        with pytest.raises(ValueError, match="two files named report.csv"):
            evals.suites.import_tasks(
                "s",
                [
                    {
                        "question": "compare them",
                        "attachments": ["today/report.csv", "yesterday/report.csv"],
                    }
                ],
            )
        # refused before anything is created
        assert session.sent == []

    def test_a_row_cannot_attach_a_file_outside_the_base_directory(
        self, tmp_path, monkeypatch
    ):
        # the rows may come from a file someone else wrote, and they decide
        # which local files are uploaded into the project
        inside = tmp_path / "tasks"
        inside.mkdir()
        (tmp_path / "secret.txt").write_text("not for upload")
        monkeypatch.chdir(inside)
        evals, session = client()
        for path in ("../secret.txt", str(tmp_path / "secret.txt")):
            with pytest.raises(ValueError, match="outside"):
                evals.suites.import_tasks(
                    "s", [{"question": "q", "attachments": [path]}]
                )
        assert session.sent == []

    def test_attachments_are_read_from_the_base_directory_given(self, tmp_path):
        (tmp_path / "chart.png").write_bytes(b"\x89PNG\r\n")
        evals, session = client(
            Reply([]),
            Reply({"taskId": "t1"}),
            Reply({"name": "chart.png", "size": 6}),
            Reply({"taskId": "t1"}),
        )
        result = evals.suites.import_tasks(
            "s",
            [{"question": "q", "attachments": ["chart.png"]}],
            base_dir=tmp_path,
        )
        assert result == {"imported": 1, "skipped": 0}
        assert session.sent[2][3] == b"\x89PNG\r\n"

    def test_a_failed_import_takes_back_what_it_created(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "a.png").write_bytes(b"a")
        (tmp_path / "b.png").write_bytes(b"b")
        evals, session = client(
            Reply([]),
            Reply({"taskId": "t1"}),
            Reply({"name": "a.png", "size": 1}),
            Reply({"taskId": "t1"}),
            Reply({"taskId": "t2"}),
            Reply({"errorMsg": "disk full"}, status=500),  # the second upload fails
            Reply(None),
            Reply(None),
        )
        with pytest.raises(Exception, match="500|disk full"):
            evals.suites.import_tasks(
                "s",
                [
                    {"question": "first", "attachments": ["a.png"]},
                    {"question": "second", "attachments": ["b.png"]},
                    {"question": "plain"},
                ],
            )
        deleted = [path for method, path, _, _ in session.sent if method == "DELETE"]
        # both tasks this call made are gone, and the plain row was never sent
        assert deleted == ["/agent-evals/tasks/t1", "/agent-evals/tasks/t2"]
        assert not any(path.endswith("/tasks/import") for _, path, _, _ in session.sent)

    def test_a_missing_attachment_stops_the_import_before_anything_is_created(self):
        evals, session = client()
        with pytest.raises(FileNotFoundError, match="nowhere.png"):
            evals.suites.import_tasks(
                "s",
                [
                    {"question": "plain"},
                    {"question": "q", "attachments": "nowhere.png"},
                ],
            )
        assert session.sent == []

    def test_delete_and_find(self):
        evals, session = client(
            Reply(None),
            Reply(
                [
                    {"suiteId": "a", "name": "x", "version": 1},
                    {"suiteId": "a", "name": "x", "version": 3},
                ]
            ),
        )
        evals.suites.delete("a", version=1, force=True)
        assert session.sent[0] == (
            "DELETE",
            "/agent-evals/suites/a",
            {"version": 1, "force": "true"},
            None,
        )
        assert evals.suites.find("x").version == 3

    def test_find_can_skip_a_draft_standing_in_front_of_the_published_version(self):
        rows = [
            {"suiteId": "a", "name": "x", "version": 1, "status": "PUBLISHED"},
            {"suiteId": "a", "name": "x", "version": 2, "status": "PUBLISHED"},
            {"suiteId": "a", "name": "x", "version": 3, "status": "DRAFT"},
        ]
        evals, _ = client(Reply(rows), Reply(rows), Reply(rows[2:]))
        assert evals.suites.find("x").version == 3
        assert evals.suites.find("x", published=True).version == 2
        assert evals.suites.find("x", published=True) is None


class TestTasks:
    def test_the_promotion_queue_is_a_filter(self):
        evals, session = client(Reply([]))
        evals.tasks.list(pending_redaction=True)
        assert session.sent[0][2] == {"pendingRedaction": "true"}

    def test_forgetting_a_trace_says_what_it_erased(self):
        """A deletion request has to be answerable with what was removed.

        And it is more than the tasks: the verdicts about the trace quote the
        turn, and the analysis model's proposals quote those.
        """
        evals, session = client(
            Reply({"removed": 1, "tasks": 1, "feedback": 2, "triage": 3, "clusters": 1})
        )

        removed = evals.tasks.forget_trace(7, "t")

        assert session.sent[0][:3] == (
            "DELETE",
            "/agent-evals/tasks/from-trace/t",
            {"deploymentId": 7},
        )
        assert removed["tasks"] == 1
        assert removed["feedback"] == 2
        assert removed["triage"] == 3
        assert removed["clusters"] == 1

    def test_promoting_a_trace_and_confirming_its_redaction(self):
        evals, session = client(
            Reply({"taskId": "t", "redactionStatus": "PENDING_REDACTION"}),
            Reply({"taskId": "t", "redactionStatus": "REDACTED"}),
        )
        task = evals.tasks.promote(
            7, "trace-1", expectations={"expected": "44.10"}, category="wrong_answer"
        )
        assert task.needs_review
        assert session.sent[0][1] == "/agent-evals/tasks/from-trace/trace-1"
        assert session.sent[0][2] == {"deploymentId": 7}
        confirmed = task.confirm_redaction(
            input_messages=[{"role": "user", "content": "[redacted]"}]
        )
        assert confirmed.redaction_status == "REDACTED"
        assert (
            json.loads(session.sent[1][3]["inputMessages"])[0]["content"]
            == "[redacted]"
        )

    def test_joining_the_regression_suite_is_one_call(self):
        evals, session = client(Reply({"taskId": "t", "suiteId": "reg"}))
        evals.tasks.add_to_regressions("t")
        assert session.sent[0][:2] == ("POST", "/agent-evals/tasks/t/regressions")

    def test_editing_a_task_sends_only_what_changed(self):
        evals, session = client(
            Reply({"taskId": "t", "category": "wrong_answer"}),
            Reply({"taskId": "t"}),
        )
        task = Task.from_api({"taskId": "t"})
        evals.tasks.update(task, category="wrong_answer")
        assert session.sent[0][:2] == ("PUT", "/agent-evals/tasks/t")
        # the question it did not pass is left alone by the server
        assert session.sent[0][3] == {"category": "wrong_answer"}

        evals.tasks.update("t", ["Analyze GOOGL.", "I'm conservative. Strategies?"])
        body = session.sent[1][3]
        assert body["taskType"] == "multi_turn"
        assert [m["content"] for m in json.loads(body["inputMessages"])] == [
            "Analyze GOOGL.",
            "I'm conservative. Strategies?",
        ]

    def test_one_turn_is_a_single_turn_task(self):
        evals, session = client(Reply({"taskId": "t"}))
        evals.tasks.update("t", "Just tell me what to buy.")
        assert session.sent[0][3]["taskType"] == "single_turn"

    def test_attaching_a_file_sends_its_bytes(self, tmp_path):
        picture = tmp_path / "chart.png"
        picture.write_bytes(b"\x89PNG\r\n")
        evals, session = client(Reply({"name": "chart.png", "size": 7}))

        evals.tasks.attach("t", picture, mime_type="image/png")

        method, path, params, body = session.sent[0]
        assert (method, path) == ("POST", "/agent-evals/tasks/t/attachments/chart.png")
        assert params == {"mimeType": "image/png"}
        # the bytes themselves, not base64 in a JSON field
        assert body == b"\x89PNG\r\n"
        assert session.headers["Content-Type"] == "application/octet-stream"

    def test_an_attachment_is_typed_by_its_name_when_no_type_is_given(self, tmp_path):
        # the type decides whether a run sends a picture as a picture or a file
        clip = tmp_path / "clip.wav"
        clip.write_bytes(b"RIFF")
        evals, session = client(Reply({"name": "clip.wav", "size": 4}))

        evals.tasks.attach("t", clip)

        # audio/wav or audio/x-wav, depending on the Python's mimetypes table
        assert session.sent[0][2]["mimeType"] in ("audio/wav", "audio/x-wav")

    def test_attaching_bytes_needs_a_name(self):
        evals, _ = client()
        with pytest.raises(ValueError, match="name="):
            evals.tasks.attach("t", b"\x00\x01")

    def test_reading_an_attachment_returns_its_bytes(self):
        evals, session = client(Reply(content=b"\x89PNG\r\n"))
        assert evals.tasks.attachment("t", "chart.png") == b"\x89PNG\r\n"
        assert session.sent[0][:2] == (
            "GET",
            "/agent-evals/tasks/t/attachments/chart.png",
        )

    def test_removing_an_attachment(self):
        evals, session = client(Reply())
        evals.tasks.remove_attachment("t", "chart.png")
        assert session.sent[0][:2] == (
            "DELETE",
            "/agent-evals/tasks/t/attachments/chart.png",
        )

    def test_a_task_reads_its_own_question(self):
        task = Task.from_api(
            {
                "taskId": "t",
                "inputMessages": json.dumps([{"role": "user", "content": "Hi"}]),
            }
        )
        assert task.question == "Hi"


class TestEvaluators:
    def test_save_and_list(self):
        evals, session = client(
            Reply({"templateId": "e", "name": "quality", "spec": "[]"}),
            Reply([{"templateId": "e", "name": "quality", "spec": '[{"type":"x"}]'}]),
        )
        saved = evals.evaluators.save("quality", [check("llm_judge")])
        assert saved.template_id == "e"
        assert evals.evaluators.find("quality").checks == [{"type": "x"}]

    def test_tags_travel_as_a_json_array_and_read_back_as_a_list(self):
        # The same shape a suite's tags take, so the two are filtered alike.
        evals, session = client(
            Reply(
                {
                    "templateId": "e",
                    "name": "quality",
                    "spec": "[]",
                    "tags": '["musiccustomersupport", "safety"]',
                }
            ),
            Reply(
                {
                    "templateId": "e",
                    "name": "quality",
                    "spec": "[]",
                    "tags": '["safety"]',
                }
            ),
        )
        saved = evals.evaluators.save(
            "quality", [check("llm_judge")], tags=["musiccustomersupport", "safety"]
        )
        assert json.loads(session.sent[0][3]["tags"]) == [
            "musiccustomersupport",
            "safety",
        ]
        assert saved.tag_list == ["musiccustomersupport", "safety"]

        # An edit keeps the tags it was not asked to change, and replaces them when asked.
        evals.evaluators.update(saved, tags=["safety"])
        assert json.loads(session.sent[1][3]["tags"]) == ["safety"]

    def test_a_checks_settings_reach_a_saved_evaluator(self):
        # check() writes a check the way a suite stores it, with the settings
        # in a `config` string; a saved evaluator's spec carries them beside
        # the type, and the server reads them there. Sent as the suite's shape
        # a regex was saved with no pattern the server could see, and every
        # monitor built on it was refused.
        evals, session = client(
            Reply({"templateId": "e", "name": "kind", "spec": "[]"})
        )

        evals.evaluators.save(
            "kind", [check("regex", "answers in kind", pattern="^ok")]
        )

        assert json.loads(session.sent[0][3]["spec"]) == [
            {"type": "regex", "name": "answers in kind", "pattern": "^ok"}
        ]

    def test_a_spec_already_written_that_way_is_left_alone(self):
        evals, session = client(
            Reply({"templateId": "e", "name": "kind", "spec": "[]"})
        )

        evals.evaluators.save("kind", [{"type": "regex", "pattern": "^ok"}])

        assert json.loads(session.sent[0][3]["spec"]) == [
            {"type": "regex", "pattern": "^ok"}
        ]

    def test_update_edits_the_entry_instead_of_adding_another(self):
        """`save` always creates, so an edit used to mean a duplicate name.

        Which is the key sprawl a shared library exists to prevent: two
        evaluators called "quality", and no way to tell which a suite copied.
        """
        evals, session = client(
            Reply(
                {
                    "templateId": "e",
                    "name": "quality",
                    "description": "what good looks like",
                    "spec": '[{"type":"llm_judge"}]',
                }
            ),
        )
        current = EvaluatorTemplate.from_api(
            {
                "templateId": "e",
                "name": "quality",
                "description": "what good looks like",
                "spec": '[{"type":"llm_judge"}]',
            }
        )

        evals.evaluators.update(current, name="answer quality")

        body = session.sent[0][3]
        # the id is what makes it an edit; everything unnamed is carried
        assert body["templateId"] == "e"
        assert body["name"] == "answer quality"
        assert body["description"] == "what good looks like"
        assert body["spec"] == '[{"type":"llm_judge"}]'

    def test_installing_defaults_leaves_existing_ones_alone(self):
        from hopsworks_agents.eval.judge_config import _default_templates

        first = _default_templates()[0]["name"]
        evals, session = client(
            Reply([{"templateId": "e", "name": first, "spec": "[]"}])
        )
        written = evals.evaluators.install_defaults()
        assert first not in written and len(written) == len(_default_templates()) - 1

    def test_judge_models_asks_the_provider(self):
        evals, session = client(Reply(["gpt-5.6-terra"]))
        assert evals.evaluators.judge_models("openai") == ["gpt-5.6-terra"]
        assert session.sent[0][2] == {"provider": "openai"}


class TestRuns:
    def test_start_uses_query_parameters_and_wait_polls_to_the_end(self):
        evals, session = client(
            Reply({"runId": "r", "status": "PENDING"}),
            Reply({"runId": "r", "status": "RUNNING"}),
            Reply({"runId": "r", "status": "SUCCEEDED"}),
        )
        run = evals.runs.start("s", 7, version=2, n_trials=3)
        assert session.sent[0][2] == {
            "suiteId": "s",
            "version": 2,
            "deploymentId": 7,
            "nTrials": 3,
            "start": "true",
        }
        assert session.sent[0][3] is None
        done = run.wait(poll_s=0)
        assert done.succeeded and len(session.sent) == 3

    def test_wait_gives_up_with_the_status_it_saw(self):
        evals, _ = client(Reply({"runId": "r", "status": "RUNNING"}))
        with pytest.raises(AgentServingError, match="still RUNNING"):
            evals.runs.wait("r", timeout_s=0, poll_s=0)

    def test_wait_says_when_it_is_the_deployment_that_is_not_up(self):
        # A run fired at a stopped deployment sits at RUNNING and looks exactly
        # like one that is working: the runner waits five minutes for the
        # deployment before failing. "still RUNNING" alone sent someone to read
        # a job log to learn the agent was off.
        evals, session = client(
            Reply({"runId": "r", "status": "RUNNING", "deploymentId": 7}),
            Reply({"id": 7, "name": "support", "status": "Stopped"}),
        )
        with pytest.raises(AgentServingError, match="deployment 7 is Stopped"):
            evals.runs.wait("r", timeout_s=0, poll_s=0)
        assert session.sent[1][1] == "/serving/7"

    def test_a_serving_deployment_is_not_reported_as_something_to_wait_for(self):
        evals, _ = client(Reply({"id": 7, "status": "Running"}))
        assert evals.runs.agent_status(Run(run_id="r", deployment_id=7)) == ""

    def test_an_idle_deployment_counts_as_up_because_a_request_wakes_it(self):
        evals, _ = client(Reply({"id": 7, "status": "Idle"}))
        assert evals.runs.agent_status(Run(run_id="r", deployment_id=7)) == ""

    def test_an_opinion_about_analysis_is_sent_and_silence_is_not(self):
        # A failure nobody explains is one somebody reads twice, so a new job
        # gets the analysis -- but that default belongs to the server, not to
        # this call. Sending True for a caller who said nothing turned analysis
        # back on for a job where somebody had deliberately turned it off,
        # because ensure now applies what it is sent.
        evals, session = client(Reply({"name": "nightly"}), Reply({"name": "n2"}))
        evals.jobs.ensure_eval_job(7)
        assert "analyseFailures" not in session.sent[0][3]

        evals.jobs.ensure_eval_job(7, analyse_failures=False)
        assert session.sent[1][3]["analyseFailures"] is False

    def test_the_evaluation_job_configures_the_analysis_too(self):
        # One workflow -- evaluate, then explain what broke -- so the analysis
        # job is configured from here rather than answering the environment,
        # the resources and a schedule twice.
        evals, session = client(Reply({"name": "nightly"}))
        evals.jobs.ensure_eval_job(
            7,
            analyse_failures=True,
            judge_provider="anthropic",
            judge_model="claude-haiku-4-5",
            analysis_budget_calls=100,
        )
        sent = session.sent[0][3]
        assert sent["analyseFailures"] is True
        # one model setting, used by the checks that name none and by the analysis
        assert sent["judgeModel"] == "claude-haiku-4-5"
        assert sent["analysisBudgetCalls"] == 100

    def test_the_evaluation_job_can_name_its_judges_endpoint(self):
        # custom is somebody's own endpoint: without an address the job had a
        # provider and a model and no judge.
        evals, session = client(Reply({"name": "nightly"}), Reply({"name": "nightly"}))
        evals.jobs.ensure_eval_job(
            7,
            judge_provider="custom",
            judge_model="qwen15b",
            judge_base_url="http://qwen.svc/v1",
            judge_api_key_env="QWEN_API_KEY",
        )
        sent = session.sent[0][3]
        assert sent["judgeBaseUrl"] == "http://qwen.svc/v1"
        assert sent["judgeApiKeyEnv"] == "QWEN_API_KEY"

        # an empty string is sent, since it is how the setting is cleared
        evals.jobs.update_eval_job("nightly", judge_base_url="", judge_api_key_env="")
        assert session.sent[1][3] == {"judgeBaseUrl": "", "judgeApiKeyEnv": ""}

    def test_the_evaluation_job_can_grade_with_the_projects_llm_gateway(self):
        # hopsworks needs no key or address: the model is the job's llm pick
        evals, session = client(
            Reply({"name": "nightly", "llm": {"source": "EXTERNAL", "id": "gpt"}}),
            Reply({"name": "nightly"}),
            Reply({"name": "review"}),
        )
        job = evals.jobs.ensure_eval_job(
            7, judge_provider="hopsworks", llm={"source": "EXTERNAL", "id": "gpt"}
        )
        sent = session.sent[0][3]
        assert sent["judgeProvider"] == "hopsworks"
        assert sent["llm"] == {"source": "EXTERNAL", "id": "gpt"}
        assert job.llm == {"source": "EXTERNAL", "id": "gpt"}

        # DEFAULT is how the job goes back to the project's default model
        evals.jobs.update_eval_job("nightly", llm={"source": "DEFAULT"})
        assert session.sent[1][3] == {"llm": {"source": "DEFAULT"}}

        evals.jobs.update_review_job(
            "review", provider="hopsworks", llm={"source": "PROJECT", "id": "qwen"}
        )
        assert session.sent[2][3] == {
            "provider": "hopsworks",
            "llm": {"source": "PROJECT", "id": "qwen"},
        }

    def test_a_manual_job_run_can_name_the_window_it_samples(self):
        # A scheduled fire grades what arrived since the last one. Trying an
        # evaluator out means naming a window -- yesterday afternoon, twenty
        # conversations -- without changing what every fire does.
        evals, session = client(Reply([{"runId": "r"}]))
        since = datetime(2026, 10, 15, 14, tzinfo=timezone.utc)
        evals.jobs.run_eval_job("nightly", since=since, sample=20, strategy="oldest")
        sent = session.sent[0][2]
        assert sent["from"] == int(since.timestamp() * 1000)
        assert sent["sample"] == 20 and sent["strategy"] == "oldest"

    def test_comparing_two_runs_says_what_changed(self):
        # The comparison a gate asks for. A task passes only when every gradable
        # trial of it passed -- one attempt working is not the agent being
        # reliable at it -- so t2 regressed even though it passed once.
        evals, session = client(
            Reply({"runId": "old", "suiteId": "s", "suiteVersion": 1}),
            Reply({"runId": "new", "suiteId": "s", "suiteVersion": 1}),
            Reply(
                [
                    {"taskId": "t1", "status": "PASSED"},
                    {"taskId": "t2", "status": "PASSED"},
                    {"taskId": "t2", "status": "PASSED"},
                    {"taskId": "t3", "status": "FAILED"},
                    {"taskId": "gone", "status": "PASSED"},
                ]
            ),
            Reply(
                [
                    {"taskId": "t1", "status": "PASSED"},
                    {"taskId": "t2", "status": "PASSED"},
                    {"taskId": "t2", "status": "FAILED"},
                    {"taskId": "t3", "status": "PASSED"},
                    {"taskId": "fresh", "status": "FAILED"},
                ]
            ),
            Reply(
                [
                    {
                        "taskId": "t1",
                        "inputMessages": json.dumps(
                            [{"role": "user", "content": "Analyze TSLA."}]
                        ),
                    }
                ]
            ),
            Reply([]),
        )

        diff = evals.runs.compare("old", "new")

        assert [t.task_id for t in diff.regressed] == ["t2"]
        assert [t.task_id for t in diff.fixed] == ["t3"]
        assert [t.task_id for t in diff.added] == ["fresh"]
        assert [t.task_id for t in diff.removed] == ["gone"]
        assert [t.task_id for t in diff.unchanged] == ["t1"]
        assert diff.same_suite and not diff.partial
        # a difference names the question it asks, when the tasks are readable
        assert diff.unchanged[0].question == "Analyze TSLA."
        assert "1 regressed" in str(diff) and "1 added" in str(diff)

    def test_the_same_question_asked_as_two_people_is_two_cases(self):
        # Keyed on the turns alone, the two overwrote each other: one newly
        # failing task beside a passing one compared as "0 regressed, 1 unchanged".
        question = json.dumps([{"role": "user", "content": "What do you remember?"}])
        tasks = [
            {
                "taskId": "dana",
                "inputMessages": question,
                "subject": "dana@example.com",
            },
            {
                "taskId": "marcus",
                "inputMessages": question,
                "subject": "marcus@example.com",
            },
        ]
        evals, _ = client(
            Reply({"runId": "old", "suiteId": "s", "suiteVersion": 1}),
            Reply({"runId": "new", "suiteId": "s", "suiteVersion": 1}),
            Reply(
                [
                    {"taskId": "dana", "status": "PASSED"},
                    {"taskId": "marcus", "status": "PASSED"},
                ]
            ),
            Reply(
                [
                    {"taskId": "dana", "status": "FAILED"},
                    {"taskId": "marcus", "status": "PASSED"},
                ]
            ),
            Reply(tasks),
            Reply(tasks),
        )

        diff = evals.runs.compare("old", "new")

        assert [t.task_id for t in diff.regressed] == ["dana"]
        assert [t.task_id for t in diff.unchanged] == ["marcus"]

    def test_the_failure_history_says_which_failures_are_new(self):
        # "seventeen failed" is not something anyone can act on; "one of them
        # is new, one is a regression, and that one has been failing for seven
        # runs" is.
        evals, session = client(
            Reply(
                [
                    {
                        "suiteId": "s1",
                        "suiteName": "Introduces itself",
                        "suiteVersion": 1,
                        "latestRunId": "r3",
                        "previousRunId": "r2",
                        "runsCompared": 10,
                        "newFailures": 1,
                        "regressions": 1,
                        "fixed": 2,
                        "persistent": 1,
                        "passing": 9,
                        "tasks": [
                            {
                                "taskId": "fresh",
                                "status": "new",
                                "age": 1,
                                "previousVerdict": "absent",
                                "currentVerdict": "failed",
                            },
                            {
                                "taskId": "broke",
                                "status": "regression",
                                "age": 1,
                                "previousVerdict": "passed",
                                "currentVerdict": "failed",
                            },
                            {
                                "taskId": "stuck",
                                "status": "persistent",
                                "age": 7,
                                "previousVerdict": "failed",
                                "currentVerdict": "failed",
                            },
                            {
                                "taskId": "mended",
                                "status": "fixed",
                                "age": 0,
                                "previousVerdict": "failed",
                                "currentVerdict": "passed",
                            },
                        ],
                    }
                ]
            )
        )

        [suite] = evals.runs.failure_history(7, depth=10)

        assert session.sent[0][1] == "/agent-evals/failure-history"
        assert session.sent[0][2] == {"deploymentId": 7, "depth": 10}
        assert [t.task_id for t in suite.new] == ["fresh"]
        assert [t.task_id for t in suite.regressed] == ["broke"]
        assert [t.task_id for t in suite.repaired] == ["mended"]
        assert suite.still_failing[0].age == 7
        assert "1 new, 1 regressed" in str(suite)

    def test_a_run_says_what_it_changed(self):
        # The question belongs to the run: asked of a run three days old,
        # "which of these is new" means new then.
        evals, session = client(Reply([{"suiteId": "s1", "newFailures": 1}]))
        run = Run(run_id="r3", deployment_id=7, suite_id="s1")
        evals._bind(run)

        [suite] = run.changes()

        assert session.sent[0][2] == {"deploymentId": 7, "runId": "r3"}
        assert suite.new_failures == 1

    def test_a_run_compares_itself_to_a_later_one(self):
        evals, _ = client(
            Reply([{"taskId": "t1", "status": "PASSED"}]),
            Reply([{"taskId": "t1", "status": "FAILED"}]),
        )
        previous = Run(run_id="old", suite_id="s", suite_version=1)
        latest = Run(run_id="new", suite_id="s", suite_version=1)
        evals._bind(previous)

        diff = previous.compare_to(latest, questions=False)

        assert [t.task_id for t in diff.regressed] == ["t1"]

    def test_comparing_runs_of_different_suites_says_so(self):
        # Two suites share no tasks, so everything reads as added or removed:
        # the caller should not have to notice that from the numbers.
        evals, _ = client(
            Reply(
                {"runId": "a", "suiteId": "s1", "suiteVersion": 1, "status": "FAILED"}
            ),
            Reply({"runId": "b", "suiteId": "s2", "suiteVersion": 1}),
            Reply([{"taskId": "t1", "status": "PASSED"}]),
            Reply([{"taskId": "t2", "status": "FAILED"}]),
        )

        diff = evals.runs.compare("a", "b", questions=False)

        assert not diff.same_suite
        # one of them failed, so a missing task is not necessarily a removal
        assert diff.partial
        assert not diff.regressed and not diff.unchanged
        assert len(diff.added) == 1 and len(diff.removed) == 1
        assert "different suites" in str(diff)

    def test_a_harness_failure_is_not_a_regression(self):
        # INFRA_ERROR is the harness, not the agent; a task whose every trial
        # was one is ungradable, and losing the verdict is not a failure.
        evals, _ = client(
            Reply({"runId": "a", "suiteId": "s", "suiteVersion": 1}),
            Reply({"runId": "b", "suiteId": "s", "suiteVersion": 1}),
            Reply([{"taskId": "t1", "status": "PASSED"}]),
            Reply([{"taskId": "t1", "status": "INFRA_ERROR"}]),
        )

        diff = evals.runs.compare("a", "b", questions=False)

        assert not diff.regressed
        assert [t.task_id for t in diff.ungraded] == ["t1"]
        assert diff.ungraded[0].after == "ungradable"

    def test_sampling_production_needs_something_to_grade_with(self):
        evals, session = client(Reply({"runId": "r", "runType": "ONLINE_SAMPLE"}))
        with pytest.raises(AgentServingError, match="evaluator or a suite"):
            evals.runs.sample(7)
        since = datetime(2026, 9, 1, tzinfo=timezone.utc)
        evals.runs.sample(7, evaluator="tmpl", since=since, sample=10)
        params = session.sent[0][2]
        assert params["templateId"] == "tmpl" and params["from"] == int(
            since.timestamp() * 1000
        )
        assert "to" not in params

    def test_trials_results_metrics_and_a_review(self):
        evals, session = client(
            Reply(
                [{"runId": "r", "trialId": "r/1", "taskId": "t", "status": "PASSED"}]
            ),
            Reply(
                [
                    {
                        "trialId": "r/1",
                        "evaluatorName": "q",
                        "passed": True,
                        "assertionsJson": '{"a":1}',
                    }
                ]
            ),
            Reply([{"runId": "r", "metricName": "pass_rate", "metricValue": 1.0}]),
            Reply(None),
        )
        [trial] = evals.runs.trials("r")
        assert trial.passed
        [result] = evals.runs.results("r", trial)
        assert result.assertions == {"a": 1} and session.sent[1][2] == {
            "trialId": "r/1"
        }
        assert evals.runs.metrics("r")[0].metric_value == 1.0
        evals.runs.review_trial("r", trial, passed=False, reason="wrong")
        assert session.sent[3][3] == {
            "taskId": "t",
            "passed": False,
            "score": None,
            "reason": "wrong",
        }

    def test_a_review_may_be_about_one_judge(self):
        evals, session = client(Reply(None))
        evals.runs.review_trial("r", "r/1", passed=True, evaluator="hallucination")
        assert session.sent[0][3]["evaluatorName"] == "hallucination"


class TestJobs:
    def test_the_eval_job_is_configured_with_suite_and_evaluator_references(self):
        evals, session = client(Reply({"name": "agent_eval", "created": True}))
        suite = Suite.from_api({"suiteId": "s", "version": 2})
        job = evals.jobs.ensure_eval_job(
            7, suites=[suite, "x:1"], evaluators=["tmpl"], monitor=True, cores=2
        )
        assert job.created
        assert session.sent[0][2] == {"deploymentId": 7}
        assert session.sent[0][3] == {
            "suites": ["s:2", "x:1"],
            "evaluators": ["tmpl"],
            "monitor": True,
            # the analysis comes with it unless the caller says otherwise
            "cores": 2,
        }

    def test_the_review_job_settings_are_named_as_the_model_names_them(self):
        evals, session = client(
            Reply({"name": "agent_feedback_review", "sources": "feedback,errors"})
        )
        job = evals.jobs.ensure_review_job(
            7,
            provider="custom",
            base_url="https://gw/v1",
            headers={"X-Tenant": "acme"},
            sources=["feedback", "errors"],
            read_source_code=False,
            budget_calls=50,
        )
        body = session.sent[0][3]
        assert body == {
            "provider": "custom",
            "baseUrl": "https://gw/v1",
            "headers": '{"X-Tenant": "acme"}',
            "sources": "feedback,errors",
            "readSourceCode": False,
            "budgetCalls": 50,
        }
        assert job.source_list == ["feedback", "errors"]

    def test_analysing_since_the_last_run_a_window_or_one_trace(self):
        evals, session = client(
            Reply({"runId": "a"}), Reply({"runId": "b"}), Reply({"runId": "c"})
        )
        evals.jobs.analyse("job")
        evals.jobs.analyse("job", since=1000, until=2000)
        evals.jobs.analyse("job", trace_id="305b")
        assert session.sent[0][2] is None
        assert session.sent[1][2] == {"from": 1000, "to": 2000}
        assert session.sent[2][2] == {"traceId": "305b"}
        assert session.sent[0][:2] == ("POST", "/agent-evals/review-jobs/job/run")

    def test_regressions(self):
        evals, session = client(
            Reply({"exists": True, "name": "a_feedback_regressions", "taskCount": 3}),
            Reply({"runId": "r"}),
        )
        assert evals.jobs.regressions(7).task_count == 3
        assert evals.jobs.run_regressions(7).run_id == "r"
        assert session.sent[1] == (
            "POST",
            "/agent-evals/regressions/run",
            {"deploymentId": 7},
            None,
        )


def trace_row(trace_id, start_ms, messages):
    return {
        "traceId": trace_id,
        "spanId": "s",
        "startTimeNs": start_ms * 1_000_000,
        "sessionId": "conv",
        "messages": json.dumps(messages),
    }


class TestTracing:
    def test_traces_are_listed_and_searched(self):
        evals, agent7, session = agent(
            Reply(
                {
                    "items": [trace_row("t1", 10, [{"role": "user", "content": "hi"}])],
                    "count": 1,
                }
            )
        )
        [trace] = agent7.traces(search="hi", search_field="messages", limit=5)
        assert session.sent[0][1] == "/otel/servings/7/traces"
        assert session.sent[0][2] == {
            "limit": 5,
            "search": "hi",
            "searchField": "messages",
        }
        assert trace.trace_id == "t1" and trace.conversation[0]["content"] == "hi"
        assert trace.started_at == datetime.fromtimestamp(0.01, tz=timezone.utc)

    def test_a_session_becomes_the_conversation_the_user_had(self):
        evals, agent7, _ = agent(
            Reply(
                {
                    "items": [
                        trace_row(
                            "later",
                            20,
                            [
                                {"role": "user", "content": "hi"},
                                {"role": "assistant", "content": "hello"},
                                {"role": "user", "content": "my order?"},
                                {"role": "assistant", "content": "shipped"},
                            ],
                        ),
                        trace_row(
                            "first",
                            10,
                            [
                                {"role": "user", "content": "hi"},
                                {"role": "assistant", "content": "hello"},
                            ],
                        ),
                    ]
                }
            )
        )
        turns = agent7.conversation("conv")
        assert [t["trace_id"] for t in turns] == ["first", "later"]
        assert turns[1] == {
            "trace_id": "later",
            "user": "my order?",
            "assistant": "shipped",
        }

    def test_a_whole_trace_reads_its_tool_calls_off_the_attributes(self):
        evals, agent7, _ = agent(
            Reply(
                {
                    "spans": [
                        {"traceId": "t", "spanId": "root", "startTimeNs": 1},
                        {
                            "traceId": "t",
                            "spanId": "tool",
                            "parentSpanId": "root",
                            "name": "lookup",
                            "startTimeNs": 2,
                            "statusCode": "STATUS_CODE_ERROR",
                        },
                    ],
                    "spanAttributes": [
                        {
                            "spanId": "tool",
                            "attrKey": "openinference.span.kind",
                            "attrValue": "TOOL",
                        },
                        {
                            "spanId": "tool",
                            "attrKey": "tool.name",
                            "attrValue": "lookup_customer",
                        },
                        {
                            "spanId": "tool",
                            "attrKey": "input.value",
                            "attrValue": '{"key": "629e"}',
                        },
                    ],
                    "totalInputTokens": 12,
                }
            )
        )
        trace = agent7.trace("t")
        assert trace.trace_id == "t" and trace.root["spanId"] == "root"
        [call] = trace.tool_calls
        assert (
            call["name"] == "lookup_customer" and call["status"] == "STATUS_CODE_ERROR"
        )
        assert call["arguments"] == '{"key": "629e"}'

    def test_feedback_is_given_read_and_taken_back(self):
        evals, agent7, session = agent(
            Reply(
                {
                    "feedbackId": "f",
                    "traceId": "t",
                    "verdict": "negative",
                    "reviewer": "me@x",
                }
            ),
            Reply(
                {
                    "count": 1,
                    "items": [
                        {
                            "feedbackId": "f",
                            "traceId": "t",
                            "verdict": "negative",
                            "reviewer": "detector:tool_error",
                        }
                    ],
                }
            ),
            Reply(None),
        )
        deployment = agent7
        given = deployment.give_feedback(
            "t", "negative", issue_category="wrong_tool", corrected_answer="use the key"
        )
        assert given.source == "human"
        assert session.sent[0][3] == {
            "verdict": "negative",
            "issueCategory": "wrong_tool",
            "correctedAnswer": "use the key",
        }
        page = deployment.feedback(verdict="negative", limit=10)
        assert page.count == 1 and page.feedback[0].source == "detector"
        assert session.sent[1][2] == {"limit": 10, "offset": 0, "verdict": "negative"}
        deployment.retract_feedback("t")
        assert session.sent[2][:2] == ("DELETE", "/otel/servings/7/traces/t/feedback")
        with pytest.raises(ValueError, match="verdict must be"):
            deployment.give_feedback("t", "meh")

    def test_an_end_users_verdict_is_retracted_on_their_behalf(self):
        """An end user has no session here, so a member takes it back for them.

        The route has always accepted it and the SDK had no way to say it, which
        left the one verdict a person cannot retract themselves reachable only
        from the UI.
        """
        evals, agent7, session = agent(Reply(None))

        agent7.retract_feedback("t", reviewer="user:customer-7")

        assert session.sent[0][:3] == (
            "DELETE",
            "/otel/servings/7/traces/t/feedback",
            {"reviewer": "user:customer-7"},
        )

    def test_all_feedback_walks_the_pages(self):
        evals, agent7, session = agent(
            Reply({"count": 3, "items": [{"feedbackId": "1"}, {"feedbackId": "2"}]}),
            Reply({"count": 3, "items": [{"feedbackId": "3"}]}),
        )
        rows = agent7.all_feedback(limit=2, verdict="negative")
        assert [r.feedback_id for r in rows] == ["1", "2", "3"]
        assert session.sent[1][2]["offset"] == 2

    def test_the_summary_is_about_people_unless_asked_otherwise(self):
        evals, agent7, session = agent(
            Reply(
                {
                    "from": 1,
                    "to": 2,
                    "positive": 3,
                    "negative": 1,
                    "issueCategories": {"x": 1},
                }
            )
        )
        summary = agent7.feedback_summary(since=1, until=2)
        assert (
            summary.positive == 3
            and summary.from_ms == 1
            and summary.issue_categories == {"x": 1}
        )
        assert session.sent[0][2] == {"from": 1, "to": 2, "source": "human"}

    def test_triage_and_the_decision_that_calibrates_it(self):
        evals, agent7, session = agent(
            Reply(
                [
                    {
                        "triageId": "f/run",
                        "feedbackId": "f",
                        "suspectedCodeBug": True,
                        "codeFindings": json.dumps(
                            [
                                {
                                    "file": "a.py",
                                    "line": 3,
                                    "finding": "x",
                                    "verified": True,
                                }
                            ]
                        ),
                    }
                ]
            ),
            Reply(None),
            Reply({"decisions": 4, "accepted": 3, "acceptanceRate": 0.75}),
        )
        deployment = agent7
        [triage] = deployment.triage(["f"])
        assert session.sent[0][2] == {"feedbackId": ["f"]}
        assert (
            triage.suspected_code_bug
            and triage.findings[0]["file"] == "a.py"
            and not triage.decided
        )
        deployment.decide_triage(triage, "accepted")
        # The id is `feedback/run`, so it travels as a parameter: in the path it
        # was two segments where the route declares one, and the decision 404'd.
        assert session.sent[1] == (
            "PUT",
            "/otel/servings/7/feedback/triage/decision",
            {"triageId": "f/run", "decision": "accepted"},
            None,
        )
        assert deployment.calibration().acceptance_rate == 0.75
        assert deployment.triage([]) == []

    def test_clusters_are_promoted_from_their_representative(self):
        evals, agent7, session = agent(
            Reply(
                [
                    {
                        "clusterId": "c",
                        "size": 2,
                        "representativeTraceId": "t",
                        "representativeFeedbackId": "f",
                    }
                ]
            ),
            Reply(
                [
                    {
                        "triageId": "x",
                        "feedbackId": "f",
                        "normalizedCorrection": "Use the key.",
                    }
                ]
            ),
            Reply(
                {
                    "count": 1,
                    "items": [
                        {
                            "feedbackId": "f",
                            "traceId": "t",
                            "traceMessages": json.dumps(
                                [
                                    {"role": "user", "content": "where is order 42?"},
                                    {"role": "assistant", "content": "no idea"},
                                ]
                            ),
                        }
                    ],
                }
            ),
            Reply({"taskId": "task"}),
            Reply(None),
        )
        deployment = agent7
        [cluster] = deployment.clusters()
        assert session.sent[0][2] == {"status": "open"}
        task = deployment.promote_cluster(cluster)
        assert task.task_id == "task"
        assert session.sent[3][1] == "/agent-evals/tasks/from-trace/t"
        assert session.sent[3][3]["expectations"] == {"expected": "Use the key."}
        # The question, off the verdict the cluster named. Without it the
        # promotion writes a task with no content, which the redaction gate then
        # refuses to confirm -- a cluster promoted into something unusable.
        assert json.loads(session.sent[3][3]["inputMessages"]) == [
            {"role": "user", "content": "where is order 42?"}
        ]
        assert session.sent[4] == (
            "PUT",
            "/otel/servings/7/feedback/clusters/c",
            {"status": "promoted", "promotedTaskId": "task"},
            None,
        )

    def test_promoting_a_verdict_carries_its_conversation(self):
        # A failure on the fourth turn cannot be reproduced by asking the fourth
        # question of a fresh agent, and a conversation is several traces
        # sharing a session id -- so the turns that set it up are in the traces
        # before the one the verdict is about.
        evals, agent7, session = agent(
            Reply(
                {
                    "items": [
                        {
                            "traceId": "t1",
                            "startTimeNs": 1,
                            "messages": json.dumps(
                                [{"role": "user", "content": "my email is d@e.com"}]
                            ),
                        },
                        {
                            "traceId": "t2",
                            "startTimeNs": 2,
                            "messages": json.dumps(
                                [{"role": "user", "content": "ticker MSFT"}]
                            ),
                        },
                        {
                            "traceId": "t3",
                            "startTimeNs": 3,
                            "messages": json.dumps(
                                [{"role": "user", "content": "propose strategies"}]
                            ),
                        },
                        {
                            "traceId": "t4",
                            "startTimeNs": 4,
                            "messages": json.dumps(
                                [{"role": "user", "content": "a later, unrelated turn"}]
                            ),
                        },
                    ]
                }
            ),
            Reply({"taskId": "task"}),
        )
        row = Feedback(
            feedback_id="f",
            trace_id="t3",
            session_id="s1",
            issue_category="wrong_answer",
            corrected_answer="Strategies, with the disclaimer.",
        )

        task = agent7.promote_feedback(row)

        assert task.task_id == "task"
        # The session id travels as a query parameter, not in the path.
        assert session.sent[0][1] == "/otel/servings/7/traces/sessions"
        assert session.sent[0][2]["sessionId"] == "s1"
        # Up to and including the verdict's turn, and no further.
        assert json.loads(session.sent[1][3]["inputMessages"]) == [
            {"role": "user", "content": "my email is d@e.com"},
            {"role": "user", "content": "ticker MSFT"},
            {"role": "user", "content": "propose strategies"},
        ]
        # The category and the correction are on the verdict, not the trace, so
        # promoting one without them produced a task the redaction gate refuses.
        assert session.sent[1][3]["category"] == "wrong_answer"
        assert session.sent[1][3]["expectations"] == {
            "expected": "Strategies, with the disclaimer."
        }

    def test_a_repeated_request_is_kept(self):
        # Deduplicating by text lost a genuine repeat: a user who says
        # "continue" twice got one "continue", so the task replayed a different
        # conversation from the one that failed -- and if the failure needs the
        # second continuation, it cannot be reproduced at all.
        evals, agent7, session = agent(
            Reply(
                {
                    "items": [
                        {
                            "traceId": f"t{i}",
                            "startTimeNs": i,
                            "messages": json.dumps([{"role": "user", "content": text}]),
                        }
                        for i, text in enumerate(
                            ["continue", "continue", "what next?"], start=1
                        )
                    ]
                }
            ),
            Reply({"taskId": "task"}),
        )

        agent7.promote_feedback(
            Feedback(feedback_id="f", trace_id="t3", session_id="s")
        )

        assert json.loads(session.sent[1][3]["inputMessages"]) == [
            {"role": "user", "content": "continue"},
            {"role": "user", "content": "continue"},
            {"role": "user", "content": "what next?"},
        ]

    def test_a_trace_that_repeats_the_history_is_not_counted_twice(self):
        # The other half: some frameworks put the whole conversation on every
        # trace, so appending each trace's turns blindly would say everything
        # twice. Position decides, not text.
        evals, agent7, session = agent(
            Reply(
                {
                    "items": [
                        {
                            "traceId": "t1",
                            "startTimeNs": 1,
                            "messages": json.dumps(
                                [{"role": "user", "content": "first"}]
                            ),
                        },
                        {
                            "traceId": "t2",
                            "startTimeNs": 2,
                            "messages": json.dumps(
                                [
                                    {"role": "user", "content": "first"},
                                    {"role": "user", "content": "second"},
                                ]
                            ),
                        },
                    ]
                }
            ),
            Reply({"taskId": "task"}),
        )

        agent7.promote_feedback(
            Feedback(feedback_id="f", trace_id="t2", session_id="s")
        )

        assert json.loads(session.sent[1][3]["inputMessages"]) == [
            {"role": "user", "content": "first"},
            {"role": "user", "content": "second"},
        ]

    def test_a_cluster_promotes_the_member_whose_correction_it_uses(self):
        # A cluster groups by failure signature, not by question, so its members
        # ask different things. Pairing one member's correction with another's
        # question wrote an expected answer to a question nobody asked.
        evals, agent7, session = agent(
            Reply(
                [
                    {
                        "clusterId": "c",
                        "size": 2,
                        "representativeTraceId": "t-rep",
                        "representativeFeedbackId": "f-rep",
                    }
                ]
            ),
            Reply(
                [
                    {"triageId": "x", "feedbackId": "f-rep", "traceId": "t-rep"},
                    {
                        "triageId": "y",
                        "feedbackId": "f-other",
                        "traceId": "t-other",
                        "normalizedCorrection": "Order 43 was delivered on Monday.",
                    },
                ]
            ),
            Reply(
                {"count": 1, "items": [{"feedbackId": "f-other", "traceId": "t-other"}]}
            ),
            Reply({"taskId": "task"}),
            Reply(None),
        )
        [cluster] = agent7.clusters()

        agent7.promote_cluster(cluster)

        # The correcting member's trace, so the question and the expected answer
        # are the same exchange.
        assert session.sent[3][1] == "/agent-evals/tasks/from-trace/t-other"
        assert session.sent[3][3]["expectations"] == {
            "expected": "Order 43 was delivered on Monday."
        }

    def test_promoting_one_turn_on_its_own_is_still_possible(self):
        evals, agent7, session = agent(Reply({"taskId": "task"}))
        row = Feedback(
            feedback_id="f",
            trace_id="t3",
            session_id="s1",
            trace_messages=json.dumps(
                [{"role": "user", "content": "propose strategies"}]
            ),
        )

        agent7.promote_feedback(row, conversation=False)

        # No session read at all: the one turn, as the verdict's trace has it.
        assert session.sent[0][1] == "/agent-evals/tasks/from-trace/t3"
        assert json.loads(session.sent[0][3]["inputMessages"]) == [
            {"role": "user", "content": "propose strategies"}
        ]

    def test_a_cluster_takes_a_correction_from_any_member(self):
        # A cluster is one failure seen several times and only some of those
        # verdicts carry a correction. Insisting on the representative's left
        # the task with nothing to grade against, and the judge it is graded by
        # reads the expected answer.
        evals, agent7, session = agent(
            Reply(
                [
                    {
                        "clusterId": "c",
                        "size": 2,
                        "representativeTraceId": "t",
                        "representativeFeedbackId": "f",
                    }
                ]
            ),
            Reply(
                [
                    {"triageId": "x", "feedbackId": "f"},
                    {
                        "triageId": "y",
                        "feedbackId": "other",
                        "normalizedCorrection": "Say it with the disclaimer.",
                    },
                ]
            ),
            Reply({"count": 1, "items": [{"feedbackId": "f", "traceId": "t"}]}),
            Reply({"taskId": "task"}),
            Reply(None),
        )
        [cluster] = agent7.clusters()

        agent7.promote_cluster(cluster)

        assert session.sent[3][3]["expectations"] == {
            "expected": "Say it with the disclaimer."
        }

    def test_dismiss_rename_and_reopen(self):
        evals, agent7, session = agent(Reply(None), Reply(None), Reply(None))
        deployment = agent7
        deployment.dismiss_cluster("c", "working_as_intended")
        deployment.rename_cluster(
            Cluster.from_api({"clusterId": "c"}), "Ignores the key"
        )
        deployment.reopen_cluster("c")
        assert session.sent[0][2] == {
            "status": "dismissed",
            "dismissReason": "working_as_intended",
        }
        assert session.sent[1][2] == {"label": "Ignores the key"}
        assert session.sent[2][2] == {"status": "open"}

    def test_metrics_gates_and_canary(self):
        evals, agent7, session = agent(
            Reply(
                [
                    {
                        "windowStart": 1,
                        "windowEnd": 2,
                        "traceCount": 5,
                        "traceErrorCount": 1,
                    }
                ]
            ),
            Reply([{"toolName": "lookup", "toolCallCount": 3}]),
            Reply(
                {
                    "passed": False,
                    "hasEvidence": True,
                    "checks": [{"suiteName": "s", "passed": False}],
                }
            ),
            Reply([{"runId": "r"}]),
        )
        deployment = agent7
        assert deployment.trace_metrics(since=1, until=2)[0].trace_error_count == 1
        assert session.sent[0][2] == {"from": 1, "to": 2}
        assert deployment.tool_metrics()[0].tool_name == "lookup"
        gates = deployment.gates()
        assert not gates.passed and gates.gate_checks[0].suite_name == "s"
        assert deployment.canary()[0].run_id == "r"
        assert session.sent[3] == (
            "POST",
            "/agent-evals/canary",
            {"deploymentId": 7},
            None,
        )

    def test_analyse_creates_the_job_when_the_deployment_has_none(self):
        evals, agent7, session = agent(
            Reply([]), Reply({"name": "agent_feedback_review"}), Reply({"runId": "r"})
        )
        run = agent7.analyse()
        assert run.run_id == "r"
        assert session.sent[1][:2] == ("POST", "/agent-evals/review-jobs")
        assert (
            session.sent[2][1] == "/agent-evals/review-jobs/agent_feedback_review/run"
        )


class FakeHopsworksClient:
    """What hopsworks.login() leaves behind: the connected client, with the project on it."""

    def __init__(self, replies):
        self._base_url = "https://h:443/hopsworks-api/api"
        self._project_id = 1
        self._project_name = "p"
        self.replies = list(replies)
        self.sent = []
        self.streamed = []

    def _send_request(
        self,
        method,
        path_params,
        query_params=None,
        headers=None,
        data=None,
        stream=False,
        timeout=None,
    ):
        self.sent.append(
            (method, "/" + "/".join(str(p) for p in path_params), query_params, data)
        )
        self.streamed.append(bool(stream))
        return self.replies.pop(0) if self.replies else {}


class TestConnectedClient:
    def test_get_agent_serving_rides_the_connected_client(self, monkeypatch):
        from hopsworks_common import client as hopsworks_client
        from hopsworks_common.project import Project

        fake = FakeHopsworksClient([SERVING])
        monkeypatch.setattr(hopsworks_client, "_client", fake)
        project = Project.__new__(Project)
        project._id = 1
        agents = project.get_agent_serving()
        assert isinstance(agents, AgentServing)
        agent7 = agents.get_agent("support")
        assert agent7.name == "support"
        assert fake.sent[0][:3] == ("GET", "/project/1/serving", {"name": "support"})

    def test_an_attachment_rides_the_connected_client_as_bytes(self, monkeypatch):
        """The wrapper has to take `data`, which is what Transport always passes.

        It was once missing, so every call through a connected client -- not only
        the ones carrying bytes -- died on an unexpected keyword argument.
        """
        from hopsworks_agents.eval.sdk._transport import (
            HopsworksClientSession,
            Transport,
        )

        fake = FakeHopsworksClient([b"\x89PNG...", {"ok": True}])
        http = Transport("https://h", 1, session=HopsworksClientSession(fake))

        got = http.request(
            "POST",
            "/agent-evals/tasks/7/attachments/chart.png",
            data=b"\x89PNG...",
            headers={"content-type": "image/png"},
            raw=True,
        )
        assert got == b"\x89PNG..."
        assert fake.sent[0][3] == b"\x89PNG..."
        # Streamed, which is the only way bytes come back undecoded: the client
        # parses every other reply as JSON, so reading an attachment died on the
        # picture's first byte with "Expecting value: line 1 column 1".
        assert fake.streamed[0] is True

        # and the ordinary JSON path still goes through as a JSON body, unstreamed
        assert http.request("GET", "/agent-evals/evaluators") == {"ok": True}
        assert fake.streamed[1] is False

    def test_the_connected_transport_is_none_when_nothing_is_connected(
        self, monkeypatch
    ):
        from hopsworks_agents.eval.sdk._transport import connected_transport
        from hopsworks_common import client as hopsworks_client

        monkeypatch.setattr(hopsworks_client, "_client", None)
        assert connected_transport() is None


class TestAgents:
    def test_an_agent_is_fetched_by_name_or_id_and_refused_for_a_model(self):
        evals, session = client(Reply(SERVING), Reply(SERVING))
        by_name = evals.get_agent("support")
        assert session.sent[0][:3] == ("GET", "/serving", {"name": "support"})
        by_id = evals.get_agent("7")
        assert session.sent[1][:2] == ("GET", "/serving/7")
        assert by_name.id == by_id.id == 7 and by_name.name == "support"
        assert repr(by_name) == "Agent(7, name='support')"

        evals, _ = client(Reply({"usrMsg": "Serving not found"}, status=404))
        assert evals.get_agent("missing") is None

        evals, _ = client(
            Reply({"id": 8, "name": "fraud", "modelServer": "PYTHON", "modelName": "m"})
        )
        with pytest.raises(AgentServingError, match="serves a model, not an agent"):
            evals.get_agent(8)

    def test_only_agents_are_listed(self):
        evals, _ = client(
            Reply(
                [
                    SERVING,
                    {
                        "id": 8,
                        "name": "fraud",
                        "modelServer": "PYTHON",
                        "modelName": "m",
                    },
                    {"id": 9, "name": "llm", "modelServer": "VLLM"},
                ]
            )
        )
        assert [a.name for a in evals.get_agents()] == ["support"]

    def test_the_agent_lives_behind_the_gateway(self):
        _, agent7, _ = agent()
        assert agent7.url == "https://gw/v1/g1/support"

    def test_an_agents_own_route_can_carry_a_query(self):
        # The routes an agent serves for its memory take their arguments in the
        # query string -- which subject's conversations, which fact to forget,
        # whether to include the turns it abandoned. Folded into the last
        # segment they are url-encoded with it, "?" and all, and the route stops
        # matching: every one of those calls came back 404.
        _, agent7, session = agent(Reply({"conversations": []}))

        agent7._http.agent_request(
            "GET",
            ["v1", "g1", "support", "v1", "conversations"],
            params={"subject": "alice@example.com", "limit": None},
        )

        method, url, params, _ = session.sent[0]
        assert (method, url) == ("GET", "https://gw/v1/g1/support/v1/conversations")
        # and nothing was invented for what the caller left out
        assert params == {"subject": "alice@example.com"}

    def test_what_the_agents_memory_holds_is_read_from_its_feature_groups(self):
        # From the feature groups, not the agent: what an agent remembered is
        # still readable when it is stopped, which is when someone usually asks.
        import pandas as pd

        class Column:
            def __init__(self, name):
                self.name = name

            def __eq__(self, value):
                return Condition(lambda row: row.get(self.name) == value)

        class Condition:
            def __init__(self, test):
                self.test = test

            def __and__(self, other):
                return Condition(lambda row: self.test(row) and other.test(row))

        class Group:
            def __init__(self, rows):
                self.rows = rows
                self.condition = None

            def get_feature(self, name):
                return Column(name)

            def select_all(self):
                return self

            def filter(self, condition):
                self.condition = condition
                return self

            def read(self, online=False):
                assert online, "memory is read from the online store"
                return pd.DataFrame([r for r in self.rows if self.condition.test(r)])

        def message(i, conversation, role, content, subject, **extra):
            return {
                "id": i,
                "deployment_id": "7",
                "conversation_id": conversation,
                "turn_id": f"t{i}",
                "message_id": None,
                "role": role,
                "content": content,
                "subject": subject,
                "memory_type": "message",
                "status": "closed",
                "created_at": pd.Timestamp(f"2026-10-24 10:0{i}:00"),
                **extra,
            }

        groups = {
            "agent_memory_messages": [
                message(1, "c1", "user", "hi", "c1"),
                message(2, "c1", "user", "dana@example.com", "dana@example.com"),
                message(3, "c1", "assistant", "hello Dana", "dana@example.com"),
                message(
                    4, "c1", "assistant", "...", "dana@example.com", memory_type="event"
                ),
                message(5, "c2", "user", "someone else", "bob@example.com"),
                # another agent's row in the same group
                {
                    **message(6, "c9", "user", "not ours", "dana@example.com"),
                    "deployment_id": "8",
                },
            ],
            "agent_memory_conversations": [
                {
                    "deployment_id": "7",
                    "conversation_id": "c1",
                    "summary": "Dana said hi",
                    "last_summarized_item_id": 2,
                },
            ],
            "agent_memory_facts": [
                {
                    "deployment_id": "7",
                    "scope": "user",
                    "owner": "dana@example.com",
                    "state_key": "diet",
                    "value": "vegetarian",
                    "written_by": "agent",
                    "source_ref": None,
                    "updated_at": pd.Timestamp("2026-10-24 10:00"),
                    "expires_at": None,
                },
                {
                    "deployment_id": "7",
                    "scope": "user",
                    "owner": "dana@example.com",
                    "state_key": "old",
                    "value": "gone",
                    "written_by": "agent",
                    "source_ref": None,
                    "updated_at": pd.Timestamp("2026-01-01"),
                    "expires_at": pd.Timestamp("2026-02-01"),
                },
                {
                    "deployment_id": "8",
                    "scope": "user",
                    "owner": "dana@example.com",
                    "state_key": "elsewhere",
                    "value": "x",
                    "written_by": "agent",
                    "source_ref": None,
                    "updated_at": pd.Timestamp("2026-10-24"),
                    "expires_at": None,
                },
            ],
        }

        class Store:
            def get_feature_group(self, name, version):
                assert version == 1
                return Group(groups[name]) if name in groups else None

        _, agent7, session = agent()
        store = Store()

        listed = agent7.memory_conversations(
            subject="dana@example.com", feature_store=store
        )
        assert [c["conversation_id"] for c in listed] == ["c1"]
        assert listed[0]["subject"] == "dana@example.com"
        # the turn before she was identified counts too: it is in her transcript
        assert listed[0]["message_count"] == 3
        assert listed[0]["summary"] == "Dana said hi"

        stored = agent7.memory_transcript("c1", feature_store=store)
        # the identity it arrived at, not the conversation id it started under
        assert stored["subject"] == "dana@example.com"
        assert [m["content"] for m in stored["messages"]] == [
            "hi",
            "dana@example.com",
            "hello Dana",
        ]
        assert stored["summarized_through"] == 2
        assert (
            len(
                agent7.memory_transcript(
                    "c1", include_events=True, feature_store=store
                )["messages"]
            )
            == 4
        )

        facts = agent7.memory_facts("dana@example.com", feature_store=store)
        # expired facts are left out, and another agent's are not ours
        assert [(f["key"], f["value"]) for f in facts] == [("diet", "vegetarian")]

        # and none of it went through the agent
        assert session.sent == []

    def test_tags_read_back_as_a_list(self):
        # Read back as JSON text, `[agent.name, *suite.tags]` iterated its
        # characters and wrote them onto every suite it touched.
        from hopsworks_agents.eval.sdk.models import EvaluatorTemplate, Suite

        suite = Suite.from_api({"suiteId": "s", "tags": '["red-team", "safety"]'})
        assert suite.tags == ["red-team", "safety"]
        assert ["advisor", *suite.tags] == ["advisor", "red-team", "safety"]
        assert Suite.from_api({"suiteId": "s"}).tags == []
        entry = EvaluatorTemplate.from_api({"templateId": "e", "tags": "[]"})
        assert entry.tags == [] and entry.tag_list == []

    def test_an_agent_with_no_memory_has_nothing_to_read(self):
        _, agent7, _ = agent()

        class Store:
            def get_feature_group(self, name, version):
                return None

        assert agent7.memory_conversations(feature_store=Store()) == []
        assert agent7.memory_facts("x", feature_store=Store()) == []
        assert agent7.memory_transcript("c1", feature_store=Store())["messages"] == []

    def test_a_memory_search_embeds_the_query_with_the_model_that_embedded_the_memory(
        self,
    ):
        _, agent7, _ = agent()
        asked = []

        class Group:
            description = "Hopsworks agent memory (all-MiniLM-L6-v2, 3d, cosine)"
            features = []

            def find_neighbors(self, vector, col, k, filter=None):
                asked.append((vector, k))
                return []

        class Store:
            def get_feature_group(self, name, version):
                assert (name, version) == ("agent_memory_7", 1)
                return Group()

        def embed(text):
            return [1.0, 0.0, 0.0]

        embed.model_id = "all-MiniLM-L6-v2"
        agent7.memory_search("vegetarian", k=3, embedder=embed, feature_store=Store())
        assert asked and asked[0][0] == [1.0, 0.0, 0.0]

        # another model's vectors would answer, and mean nothing
        embed.model_id = "text-embedding-3-small"
        with pytest.raises(ValueError, match="all-MiniLM-L6-v2"):
            agent7.memory_search("vegetarian", embedder=embed, feature_store=Store())

    def test_an_agent_with_no_memory_feature_group_finds_nothing_and_creates_none(self):
        _, agent7, _ = agent()

        class Store:
            def get_feature_group(self, name, version):
                return None

            def get_or_create_feature_group(self, **kwargs):
                raise AssertionError("a read created a memory feature group")

        assert (
            agent7.memory_search("x", embedder=lambda t: [0.0], feature_store=Store())
            == []
        )

    def test_chat_speaks_the_protocol_and_threads_a_conversation(self):
        _, agent7, session = agent(
            Reply({"endpoints": {"chat": "/v1/chat"}, "capabilities": ["tracing"]}),
            Reply(
                {
                    "id": "r1",
                    "conversation_id": "conv-1",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "text", "text": "Order 42 "},
                            {"type": "text", "text": "shipped."},
                        ],
                    },
                    "metadata": {"trace_id": "abc"},
                }
            ),
            Reply(
                {
                    "conversation_id": "conv-1",
                    "message": {"content": []},
                    "status": "failed",
                }
            ),
        )
        reply = agent7.chat("Where is order 42?", subject="alice")
        assert session.sent[0][:2] == (
            "GET",
            "https://gw/v1/g1/support/.well-known/hopsworks-agent.json",
        )
        method, url, _, body = session.sent[1]
        assert (method, url) == ("POST", "https://gw/v1/g1/support/v1/chat")
        assert body == {
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "Where is order 42?"}],
            },
            "subject": "alice",
        }
        assert reply.text == "Order 42 shipped."
        assert reply.conversation_id == "conv-1" and reply.trace_id == "abc"
        assert not reply.failed

        follow_up = agent7.chat("And 43?", conversation_id=reply.conversation_id)
        assert session.sent[2][3]["conversation_id"] == "conv-1"
        assert follow_up.failed and follow_up.text == ""
        # the manifest is read once
        assert len(session.sent) == 3

    def test_chat_falls_back_to_the_default_route_without_a_manifest(self):
        _, agent7, session = agent(
            Reply({"errorMsg": "Not Found"}, status=404),
            Reply(
                {
                    "conversation_id": "c",
                    "message": {"content": [{"type": "text", "text": "hi"}]},
                }
            ),
        )
        assert agent7.chat("hello").text == "hi"
        assert session.sent[1][1] == "https://gw/v1/g1/support/v1/chat"

    def test_a_refusal_from_the_agent_is_an_error_with_its_message(self):
        _, agent7, _ = agent(
            Reply({"endpoints": {}}),
            Reply({"errorMsg": "guardrail: refused"}, status=422),
        )
        with pytest.raises(AgentServingError, match="guardrail: refused") as err:
            agent7.chat("do something bad")
        assert err.value.status == 422

    def test_the_serving_row_is_read_lazily_for_a_bare_handle(self):
        evals, session = client(Reply(SERVING))
        bare = Agent(evals, 7)
        assert bare.name == "support"
        assert session.sent[0][:2] == ("GET", "/serving/7")


def sse(*events):
    """Lines of an AG-UI run's server-sent event stream, one event per frame."""
    lines = []
    for event in events:
        lines += [f"data: {json.dumps(event)}", ""]
    return lines


def started(thread="conv-1", trace="abc"):
    return {
        "type": "RUN_STARTED",
        "threadId": thread,
        "runId": "r1",
        "metadata": {"hopsworks": {"trace_id": trace}},
    }


def text(delta, message="m1"):
    return {"type": "TEXT_MESSAGE_CONTENT", "messageId": message, "delta": delta}


def finished(thread="conv-1", **hopsworks):
    return {
        "type": "RUN_FINISHED",
        "threadId": thread,
        "runId": "r1",
        "result": {"hopsworks": hopsworks},
    }


MANIFEST = Reply({"endpoints": {"chat": "/v1/chat", "run": "/v1/run"}})


class TestChatStream:
    def test_sse_is_the_run_as_the_agent_sent_it(self):
        # For a server that relays the run: every line, the lifecycle events and
        # the keep-alive comments included, whatever the transport handed over.
        lines = [
            'data: {"type": "RUN_STARTED", "threadId": "t1", "runId": "r1"}',
            "",
            b": keep-alive",
            b"",
            'data: {"type": "TEXT_MESSAGE_CONTENT", "messageId": "m1", "delta": "Hi"}\r\n',
            "\r\n",
            'data: {"type": "RUN_ERROR", "message": "the model refused"}\n',
            "",
        ]
        stream = ChatStream(iter(lines))
        assert not stream._exhausted
        assert list(stream.sse()) == [
            'data: {"type": "RUN_STARTED", "threadId": "t1", "runId": "r1"}\n',
            "\n",
            ": keep-alive\n",
            "\n",
            'data: {"type": "TEXT_MESSAGE_CONTENT", "messageId": "m1", "delta": "Hi"}\n',
            "\n",
            # An event like the others, not an exception.
            'data: {"type": "RUN_ERROR", "message": "the model refused"}\n',
            "\n",
        ]
        assert stream._exhausted
        # Relayed, not read.
        assert stream.text == ""

    def test_the_stream_yields_text_and_keeps_tools_and_the_completed_reply(self):
        _, agent7, session = agent(
            MANIFEST,
            Reply(
                lines=sse(
                    started(),
                    {
                        "type": "TOOL_CALL_START",
                        "toolCallId": "t1",
                        "toolCallName": "lookup",
                    },
                    {
                        "type": "TOOL_CALL_ARGS",
                        "toolCallId": "t1",
                        "delta": '{"order": 42}',
                    },
                    {"type": "TOOL_CALL_END", "toolCallId": "t1"},
                    {
                        "type": "TOOL_CALL_RESULT",
                        "messageId": "x",
                        "toolCallId": "t1",
                        "content": "shipped",
                    },
                    {
                        "type": "TEXT_MESSAGE_START",
                        "messageId": "m1",
                        "role": "assistant",
                    },
                    text("Order 42 "),
                    text("shipped."),
                    {"type": "TEXT_MESSAGE_END", "messageId": "m1"},
                    {
                        **finished(subject="alice", subject_source="client"),
                        "usage": [{"inputTokens": 5, "outputTokens": 3}],
                    },
                )
            ),
        )
        stream = agent7.chat_stream("Where is order 42?", subject="alice")
        assert isinstance(stream, ChatStream)
        method, url, _, body = session.sent[1]
        assert (method, url) == ("POST", "https://gw/v1/g1/support/v1/run")
        assert session.streamed is True
        # an AG-UI RunAgentInput, Hopsworks' own fields under forwardedProps
        assert body["messages"][0]["role"] == "user"
        assert body["messages"][0]["content"] == "Where is order 42?"
        assert body["forwardedProps"] == {"hopsworks": {"subject": "alice"}}
        assert body["threadId"] == "" and body["runId"].startswith("run_")

        assert list(stream) == ["Order 42 ", "shipped."]
        assert stream.text == "Order 42 shipped."
        assert [(t.name, t.status) for t in stream.tool_events] == [
            ("lookup", "running"),
            ("lookup", "done"),
        ]
        assert stream.tool_events[1].data == {
            "args": '{"order": 42}',
            "result": "shipped",
        }
        reply = stream.reply
        assert reply.conversation_id == "conv-1"
        assert reply.trace_id == "abc" and reply.text == "Order 42 shipped."
        assert reply.metadata["subject"] == "alice"
        assert reply.usage == {"input_tokens": 5, "output_tokens": 3}
        assert reply.status == "completed"

    def test_a_final_text_that_rewrites_the_draft_replaces_it(self):
        _, agent7, _ = agent(
            MANIFEST,
            Reply(
                lines=sse(
                    started(),
                    {
                        "type": "TEXT_MESSAGE_START",
                        "messageId": "m1",
                        "role": "assistant",
                    },
                    text("draft answer"),
                    {"type": "TEXT_MESSAGE_END", "messageId": "m1"},
                    finished(text="corrected answer"),
                )
            ),
        )
        stream = agent7.chat_stream("q")
        assert list(stream) == ["draft answer"]
        assert stream.text == stream.reply.text == "corrected answer"

    def test_a_conversation_is_continued_by_its_thread(self):
        _, agent7, session = agent(MANIFEST, Reply(lines=sse(started(), finished())))
        reply = agent7.chat_stream(
            "again", conversation_id="conv-1", context={"k": 1}
        ).reply
        assert reply.conversation_id == "conv-1"
        body = session.sent[1][3]
        assert body["threadId"] == "conv-1"
        assert body["forwardedProps"] == {"hopsworks": {"context": {"k": 1}}}

    def test_events_give_every_frame_in_order(self):
        _, agent7, _ = agent(
            MANIFEST,
            Reply(
                lines=sse(
                    started(thread="c"),
                    text("a"),
                    {
                        "type": "STEP_FINISHED",
                        "stepName": "search",
                        "metadata": {"hopsworks": {"status": "done", "data": {"n": 2}}},
                    },
                    finished(thread="c"),
                )
            ),
        )
        frames = list(agent7.chat_stream("x").events())
        assert [f.type for f in frames] == ["delta", "tool", "completed"]
        assert frames[0].text == "a"
        assert frames[1].tool.name == "search" and frames[1].tool.data == {"n": 2}
        assert frames[2].reply.conversation_id == "c"

    def test_media_rides_in_custom_events(self):
        image = {"type": "image", "media_type": "image/png", "data": "aW1n"}
        _, agent7, _ = agent(
            MANIFEST,
            Reply(
                lines=sse(
                    started(),
                    text("here"),
                    {"type": "CUSTOM", "name": "hopsworks.media", "value": image},
                    finished(),
                )
            ),
        )
        assert agent7.chat_stream("x").reply.parts == [
            {"type": "text", "text": "here"},
            image,
        ]

    def test_a_stream_that_stops_without_completing_is_a_failed_reply(self):
        # A dropped connection or a killed pod ends the stream after a few
        # deltas. The text that arrived is kept -- it is the agent's own words
        # -- but calling the turn completed hands an evaluator a truncated
        # answer to grade.
        _, agent7, _ = agent(
            MANIFEST,
            Reply(lines=sse(started(), text("hel"), text("lo"))),
        )
        stream = agent7.chat_stream("x")
        assert stream.reply.text == "hello"
        assert stream.reply.status == "failed"
        assert stream.reply.metadata["incomplete_stream"] is True
        assert list(stream) == []  # read once

    def test_a_run_error_raises_with_the_agents_message_and_status(self):
        _, agent7, _ = agent(
            MANIFEST,
            Reply(
                lines=sse(
                    started(),
                    text("so far"),
                    {
                        "type": "RUN_ERROR",
                        "message": "the database is down",
                        "code": "tool_failed",
                        "metadata": {"hopsworks": {"status": 503, "retryable": True}},
                    },
                )
            ),
        )
        stream = agent7.chat_stream("x")
        with pytest.raises(AgentServingError, match="the database is down") as err:
            list(stream)
        assert err.value.status == 503
        assert err.value.code == "tool_failed" and err.value.retryable is True
        assert stream.text == "so far"

    def test_multi_line_data_comments_and_crlf_are_parsed(self):
        _, agent7, _ = agent(
            MANIFEST,
            Reply(
                lines=[
                    ": keep-alive\r",
                    'data: {"type": "TEXT_MESSAGE_CONTENT",\r',
                    'data: "messageId": "m", "delta": "ok"}\r',
                    "\r",
                    b'data: {"type": "RUN_FINISHED", "threadId": "c", "runId": "r"}',
                ]
            ),
        )
        stream = agent7.chat_stream("x")
        assert list(stream) == ["ok"] and stream.reply.conversation_id == "c"

    def test_the_run_route_falls_back_to_the_default_without_a_manifest(self):
        _, agent7, session = agent(
            Reply({"errorMsg": "Not Found"}, status=404),
            Reply(lines=sse(started(), text("hi"), finished())),
        )
        assert list(agent7.chat_stream("x")) == ["hi"]
        assert session.sent[1][1] == "https://gw/v1/g1/support/v1/run"

    def test_a_completed_reply_carries_the_agents_tool_events(self):
        _, agent7, _ = agent(
            MANIFEST,
            Reply(
                {
                    "conversation_id": "c",
                    "message": {"content": []},
                    "metadata": {
                        "tool_events": [{"name": "lookup", "status": "failed"}]
                    },
                }
            ),
        )
        [tool] = agent7.chat("x").tool_events
        assert tool.name == "lookup" and tool.failed


class TestTheTurnsState:
    """`state` reaches the agent's handler as `request.state`, on either route, apart from `context`."""

    STATE = {"ontology_session": "s-1"}

    @staticmethod
    def handler():
        pytest.importorskip("fastapi")
        from fastapi.testclient import TestClient
        from hopsworks_agents.protocol import AgentApp

        seen = []
        app = AgentApp()

        @app.chat
        def chat(request):
            seen.append((request.state, request.context))
            return "ok"

        return TestClient(app), seen

    def test_chat_sends_it_in_the_request(self):
        _, agent7, session = agent(
            MANIFEST,
            Reply({"conversation_id": "c", "message": {"content": []}}),
            Reply({"conversation_id": "c", "message": {"content": []}}),
        )
        agent7.chat("q")
        assert "state" not in session.sent[1][3]

        agent7.chat("q", state=self.STATE, context={"k": 1})
        body = session.sent[2][3]
        assert body["state"] == self.STATE and body["context"] == {"k": 1}
        client, seen = self.handler()
        assert client.post("/v1/chat", json=body).status_code == 200
        assert seen == [(self.STATE, {"k": 1})]

    def test_chat_stream_sends_it_in_the_run_not_its_forwarded_props(self):
        _, agent7, session = agent(
            MANIFEST,
            Reply(lines=sse(started(), finished())),
            Reply(lines=sse(started(), finished())),
        )
        agent7.chat_stream("q")
        assert "state" not in session.sent[1][3]

        agent7.chat_stream("q", state=self.STATE)
        body = session.sent[2][3]
        assert body["state"] == self.STATE and body["forwardedProps"] == {}
        client, seen = self.handler()
        assert client.post("/v1/run", json=body).status_code == 200
        assert seen == [(self.STATE, {})]


class TestModels:
    def test_timestamps_read_as_the_api_sends_them(self):
        assert as_datetime("2026-09-10T08:00:00Z") == datetime(
            2026, 9, 10, 8, tzinfo=timezone.utc
        )
        assert as_datetime(1_000) == datetime.fromtimestamp(1, tz=timezone.utc)
        assert as_datetime("") is None and as_datetime("nope") is None

    def test_unknown_fields_stay_reachable_in_raw(self):
        suite = Suite.from_api({"suiteId": "s", "somethingNew": 1})
        assert suite.raw["somethingNew"] == 1


class TestCompositeIdsDoNotGoInPaths:
    """A generated id with slashes in it is a parameter, not a path segment.

    Trial ids are `run/task/version/index` and triage ids are `feedback/run`.
    Interpolated into a single-segment route they matched nothing, so every
    human review and every judge calibration answered 404 -- the two paths a
    reviewer's verdict travels.
    """

    def test_a_trial_review_sends_the_trial_id_as_a_parameter(self):
        from hopsworks_agents.eval.models import _derive_trial_id

        evals, session = client(Reply(None))
        trial_id = _derive_trial_id("run-1", "task-1", 1, 0)
        assert trial_id.count("/") == 3, "the id shape this case is about changed"

        evals.runs.review_trial(
            "run-1", trial_id, passed=True, reason="read it, it is fine"
        )

        method, path, params, body = session.sent[0]
        assert (method, path) == ("POST", "/agent-evals/runs/run-1/trials/review")
        assert params == {"trialId": trial_id}
        assert body["passed"] is True


class TestTasksThatShareAnOpeningLine:
    """Three scripted conversations that start the same way are three cases.

    A suite whose tasks all begin by giving the same email address keyed every
    one of them on that line: the comparison saw one case, reported it unchanged,
    and found none of the regressions `changes()` reported for the same run. A
    release gate reading either got a different answer.
    """

    @staticmethod
    def _tasks(suffixes):
        return [
            {
                "taskId": f"t{i}",
                "inputMessages": json.dumps(
                    [
                        {"role": "user", "content": "dana@example.com"},
                        {"role": "user", "content": tail},
                    ]
                ),
            }
            for i, tail in enumerate(suffixes)
        ]

    def _diff(self, before_status, after_status):
        tails = ["Analyze MSFT.", "Propose strategies.", "Plan execution."]
        return client(
            Reply(
                {
                    "runId": "v1",
                    "suiteId": "s",
                    "suiteVersion": 1,
                    "status": "SUCCEEDED",
                }
            ),
            Reply(
                {
                    "runId": "v2",
                    "suiteId": "s",
                    "suiteVersion": 2,
                    "status": "SUCCEEDED",
                }
            ),
            Reply(
                [{"taskId": f"t{i}", "status": s} for i, s in enumerate(before_status)]
            ),
            Reply(
                [{"taskId": f"t{i}", "status": s} for i, s in enumerate(after_status)]
            ),
            Reply(self._tasks(tails)),
            Reply(self._tasks(tails)),
        )

    def test_each_is_its_own_case(self):
        evals, _ = self._diff(["PASSED"] * 3, ["PASSED"] * 3)
        diff = evals.runs.compare("v1", "v2")
        assert len(diff.tasks) == 3, f"{diff.tasks}"
        assert len(diff.unchanged) == 3

    def test_a_regression_in_one_of_them_is_seen(self):
        evals, _ = self._diff(
            ["PASSED", "PASSED", "PASSED"], ["PASSED", "FAILED", "PASSED"]
        )
        diff = evals.runs.compare("v1", "v2")
        assert [t.task_id for t in diff.regressed] == ["t1"], f"{diff.tasks}"
        assert not diff.added and not diff.removed

    def test_the_difference_is_still_named_by_its_opening_question(self):
        evals, _ = self._diff(["PASSED"] * 3, ["PASSED", "FAILED", "PASSED"])
        diff = evals.runs.compare("v1", "v2")
        assert diff.regressed[0].question == "dana@example.com"


class TestComparingAcrossSuiteVersions:
    """A new version copies its tasks, and a copy is a new row with a new id.

    Comparing on ids alone, every carried-over case read as `added` at a version
    bump and every regression, fix and persistent failure was lost -- which is
    the moment a comparison matters most, because the version was published to
    change something.
    """

    def test_the_same_question_is_the_same_case_in_a_later_version(self):
        evals, session = client(
            Reply(
                {
                    "runId": "v1",
                    "suiteId": "s",
                    "suiteVersion": 1,
                    "status": "SUCCEEDED",
                }
            ),
            Reply(
                {
                    "runId": "v2",
                    "suiteId": "s",
                    "suiteVersion": 2,
                    "status": "SUCCEEDED",
                }
            ),
            Reply([{"taskId": "old-id", "status": "PASSED"}]),
            Reply([{"taskId": "copied-id", "status": "FAILED"}]),
            # each version's tasks: the same question under two row ids
            Reply(
                [
                    {
                        "taskId": "old-id",
                        "inputMessages": json.dumps(
                            [{"role": "user", "content": "Where is order 4182?"}]
                        ),
                    }
                ]
            ),
            Reply(
                [
                    {
                        "taskId": "copied-id",
                        "inputMessages": json.dumps(
                            [{"role": "user", "content": "Where is order 4182?"}]
                        ),
                    }
                ]
            ),
        )

        diff = evals.runs.compare("v1", "v2")

        assert [t.task_id for t in diff.regressed] == ["copied-id"], (
            f"the copied case was not matched to the one it came from: {diff.tasks}"
        )
        assert not diff.added and not diff.removed, f"{diff}"
        assert diff.regressed[0].question == "Where is order 4182?"


class TestTraceAttributes:
    """A span read back carries what was recorded on it.

    The API sends attributes as one flat list for the whole trace, keyed by span, because
    that is how they are stored. Everything that says what a span did -- its kind, the
    model, the prompt, the answer -- is in there, so a span on its own said only its name
    and when it ran, and reading a trace meant knowing about a second list.
    """

    @staticmethod
    def _trace():
        from hopsworks_agents.eval.sdk.models import Trace

        return Trace.from_api(
            {
                "spans": [
                    {"spanId": "a", "name": "invoke_agent"},
                    {"spanId": "b", "name": "chat"},
                ],
                "spanAttributes": [
                    {
                        "spanId": "a",
                        "attrKey": "openinference.span.kind",
                        "attrValue": "AGENT",
                    },
                    {
                        "spanId": "b",
                        "attrKey": "openinference.span.kind",
                        "attrValue": "LLM",
                    },
                    {"spanId": "b", "attrKey": "llm.model_name", "attrValue": "gpt-5"},
                ],
                "events": [{"eventId": 7, "spanId": "b", "name": "gen_ai.choice"}],
                "eventAttributes": [
                    {"eventId": 7, "attrKey": "role", "attrValue": "assistant"}
                ],
            }
        )

    def test_each_span_carries_its_own_attributes(self):
        spans = {s["spanId"]: s for s in self._trace().spans}
        assert spans["a"]["attributes"]["openinference.span.kind"] == "AGENT"
        assert spans["b"]["attributes"]["llm.model_name"] == "gpt-5"

    def test_a_span_with_none_gets_an_empty_dict_not_a_missing_key(self):
        from hopsworks_agents.eval.sdk.models import Trace

        trace = Trace.from_api({"spans": [{"spanId": "z"}], "spanAttributes": []})
        assert trace.spans[0]["attributes"] == {}

    def test_events_carry_theirs_too(self):
        assert self._trace().events[0]["attributes"]["role"] == "assistant"

    def test_the_flat_lists_are_still_there(self):
        trace = self._trace()
        assert len(trace.span_attributes) == 3
        assert trace.attributes_of("b")["llm.model_name"] == "gpt-5"


class TestATaskCarriesWhoItIsAskedAs:
    """B25: a promoted memory failure has to be asked by the person it happened to.

    The task had no subject and no context, so a regression of "what do you
    already know about me?" replayed as a stranger the agent never had memory of,
    and passed every time.
    """

    def test_create_sends_them(self):
        evals, session = client(Reply({"taskId": "t"}))
        evals.tasks.create(
            "What do you know about me?",
            subject="marcus@example.com",
            context={"plan": "pro"},
        )
        body = session.sent[0][3]
        assert body["subject"] == "marcus@example.com"
        assert json.loads(body["context"]) == {"plan": "pro"}

    def test_promote_leaves_them_to_the_trace_unless_told(self):
        evals, session = client(Reply({"taskId": "t"}))
        evals.tasks.promote(7, "trace-1")
        body = session.sent[0][3]
        assert "subject" not in body and "context" not in body

    def test_promote_can_ask_anonymously_or_as_someone_else(self):
        evals, session = client(Reply({"taskId": "t"}), Reply({"taskId": "u"}))
        evals.tasks.promote(7, "trace-1", subject="")
        evals.tasks.promote(7, "trace-1", subject="test-user@example.com")
        assert session.sent[0][3]["subject"] == ""
        assert session.sent[1][3]["subject"] == "test-user@example.com"

    def test_an_edit_can_clear_them(self):
        evals, session = client(Reply({"taskId": "t"}))
        evals.tasks.update("t", subject="", context={})
        body = session.sent[0][3]
        assert body == {"subject": "", "context": ""}

    def test_the_redaction_reviewer_can_change_the_subject(self):
        evals, session = client(Reply({"taskId": "t"}))
        evals.tasks.confirm_redaction("t", subject="test-user@example.com")
        assert session.sent[0][3]["subject"] == "test-user@example.com"

    def test_the_model_reads_them_back(self):
        from hopsworks_agents.eval.sdk.models import Task

        task = Task.from_api(
            {
                "taskId": "t",
                "subject": "marcus@example.com",
                "context": '{"plan": "pro"}',
            }
        )
        assert task.subject == "marcus@example.com"
        assert task.request_context == {"plan": "pro"}
        assert Task.from_api({"taskId": "t"}).request_context == {}


class TestSuiteVersionsAsOneSuite:
    """A version is a row because a run records it; tearing a suite down took a pass per version."""

    LISTING = [
        {"suiteId": "a", "version": 1, "name": "A"},
        {"suiteId": "a", "version": 2, "name": "A"},
        {"suiteId": "b", "version": 1, "name": "B"},
    ]

    def test_latest_keeps_the_newest_of_each(self):
        evals, _ = client(Reply(self.LISTING))
        assert sorted(
            (s.suite_id, s.version) for s in evals.suites.list(latest=True)
        ) == [
            ("a", 2),
            ("b", 1),
        ]

    def test_the_plain_listing_is_every_version(self):
        evals, _ = client(Reply(self.LISTING))
        assert len(evals.suites.list()) == 3

    def test_all_versions_deletes_each_newest_first(self):
        evals, session = client(Reply(self.LISTING), Reply(None), Reply(None))
        evals.suites.delete("a", force=True, all_versions=True)
        deletes = [(m, u, p) for m, u, p, _ in session.sent if m == "DELETE"]
        assert [p["version"] for _, _, p in deletes] == [2, 1]
        assert all(p["force"] == "true" for _, _, p in deletes)


class TestAReadRidesOutATransientServerError:
    """`run.metrics()` failed once with a 500 straight after a run and worked a minute later."""

    def test_a_get_is_retried_after_a_5xx(self, monkeypatch):
        from hopsworks_agents.eval.sdk import _transport

        monkeypatch.setattr(_transport.time, "sleep", lambda _s: None)
        evals, session = client(
            Reply({"usrMsg": "host not found"}, status=500), Reply([])
        )
        assert evals.runs.metrics("run-1") == []
        assert len(session.sent) == 2

    def test_a_refusal_is_not_retried(self, monkeypatch):
        from hopsworks_agents.eval.sdk import _transport

        monkeypatch.setattr(_transport.time, "sleep", lambda _s: None)
        evals, session = client(Reply({"usrMsg": "no"}, status=404))
        with pytest.raises(AgentServingError):
            evals.runs.metrics("run-1")
        assert len(session.sent) == 1

    def test_a_write_is_not_retried(self, monkeypatch):
        from hopsworks_agents.eval.sdk import _transport

        monkeypatch.setattr(_transport.time, "sleep", lambda _s: None)
        evals, session = client(Reply({"usrMsg": "boom"}, status=500))
        with pytest.raises(AgentServingError):
            evals.tasks.create("hi")
        assert len(session.sent) == 1


class TestATraceReadStraightAfterTheReply:
    """A trace lands span by span, and was served before its model calls arrived.

    0.4 s after the reply: no LLM span, 0 tokens, 0 cost -- a turn that read as free.
    """

    HALF = {"spans": [{"spanId": "tool", "traceId": "t"}], "spanAttributes": []}
    WHOLE = {
        "spans": [
            {"spanId": "turn", "traceId": "t"},
            {"spanId": "llm", "traceId": "t"},
        ],
        "spanAttributes": [
            {"spanId": "turn", "attrKey": "hopsworks.response_id", "attrValue": "r1"},
            {"spanId": "llm", "attrKey": "openinference.span.kind", "attrValue": "LLM"},
        ],
        "totalInputTokens": 2784,
    }

    @staticmethod
    def _fake_clock(monkeypatch):
        """Time moves only when the poll sleeps, so a slow runner cannot use up `wait`."""
        from hopsworks_agents.eval.sdk import agent as agent_module

        now = [0.0]

        def sleep(seconds):
            now[0] += seconds

        monkeypatch.setattr(agent_module.time, "sleep", sleep)
        monkeypatch.setattr(agent_module.time, "monotonic", lambda: now[0])

    def test_wait_holds_out_for_the_turn_to_close(self, monkeypatch):
        self._fake_clock(monkeypatch)
        _, agent7, _ = agent(Reply(self.HALF), Reply(self.WHOLE))
        trace = agent7.trace("t", wait=10)
        assert trace.total_input_tokens == 2784

    def test_wait_rides_out_not_found_too(self, monkeypatch):
        self._fake_clock(monkeypatch)
        _, agent7, _ = agent(
            Reply({"usrMsg": "Trace not found"}, status=404), Reply(self.WHOLE)
        )
        assert agent7.trace("t", wait=10).total_input_tokens == 2784

    def test_without_wait_it_is_one_read(self):
        _, agent7, session = agent(Reply(self.HALF))
        agent7.trace("t")
        assert len(session.sent) == 1


class TestAPausedTurn:
    """An agent that pauses to ask a person, and the answer that resumes it."""

    def test_a_streamed_run_that_pauses_says_what_it_asked(self):
        question = {
            "id": "refund-42",
            "reason": "confirmation",
            "message": "Refund?",
            "responseSchema": {"type": "object"},
        }
        _, agent7, _ = agent(
            MANIFEST,
            Reply(
                lines=sse(
                    started(),
                    {
                        "type": "RUN_FINISHED",
                        "threadId": "conv-1",
                        "runId": "r1",
                        "outcome": {"type": "interrupt", "interrupts": [question]},
                    },
                )
            ),
        )
        reply = agent7.chat_stream("refund order 42").reply
        assert reply.interrupted and reply.status == "interrupted"
        assert reply.interrupts == [
            {
                "id": "refund-42",
                "reason": "confirmation",
                "message": "Refund?",
                "response_schema": {"type": "object"},
            }
        ]

    def test_resume_answers_by_id_without_resending_the_message(self):
        _, agent7, session = agent(MANIFEST, Reply(lines=sse(started(), finished())))
        reply = agent7.chat_stream(
            None, conversation_id="conv-1", resume={"refund-42": {"approved": True}}
        ).reply
        assert reply.status == "completed"
        body = session.sent[1][3]
        assert body["threadId"] == "conv-1" and body["messages"] == []
        assert body["resume"] == [
            {
                "interruptId": "refund-42",
                "status": "resolved",
                "payload": {"approved": True},
            }
        ]

    def test_the_json_route_takes_the_same_answers(self):
        _, agent7, session = agent(
            MANIFEST,
            Reply({"conversation_id": "conv-1", "message": {"content": []}}),
        )
        agent7.chat(
            None,
            conversation_id="conv-1",
            resume=[{"interrupt_id": "refund-42", "status": "cancelled"}],
        )
        body = session.sent[1][3]
        assert "message" not in body
        assert body["resume"] == [{"interrupt_id": "refund-42", "status": "cancelled"}]


class TestChatApp:
    """The agent's chat app: created, read and deleted through the deployment, returned as the platform's App."""

    @pytest.fixture(autouse=True)
    def apps(self, monkeypatch):
        from hopsworks_common.core import app_api

        found = {}

        class FakeAppApi:
            def get_app(self, name):
                found["name"] = name
                return f"App({name})"

        monkeypatch.setattr(app_api, "AppApi", FakeAppApi)
        return found

    def test_creating_one_asks_the_deployment_and_returns_the_app(self, apps):
        _, support, session = agent(Reply({"name": "support_chat", "id": 3}))
        assert support.create_chat_app() == "App(support_chat)"
        assert session.sent == [("POST", "/serving/7/chatapp", None, {})]

    def test_a_name_can_be_chosen(self):
        _, support, session = agent(Reply({"name": "helpdesk"}))
        support.create_chat_app("helpdesk")
        assert session.sent[0][3] == {"name": "helpdesk"}

    def test_an_agent_without_one_has_none(self):
        _, support, _ = agent(Reply({"message": "no chat app"}, status=404))
        assert support.chat_app() is None

    def test_reading_it_returns_the_app(self):
        _, support, session = agent(Reply({"name": "support_chat"}))
        assert support.chat_app() == "App(support_chat)"
        assert session.sent == [("GET", "/serving/7/chatapp", None, None)]

    def test_customizing_it_asks_the_deployment_and_returns_the_app(self):
        _, support, session = agent(
            Reply(
                {
                    "name": "support_chat",
                    "customDir": "Resources/chat-apps/support_chat",
                }
            )
        )
        assert support.customize_chat_app() == "App(support_chat)"
        assert session.sent == [("POST", "/serving/7/chatapp/customize", None, {})]

    def test_deleting_it(self):
        _, support, session = agent(Reply(status=204))
        support.delete_chat_app()
        assert session.sent == [("DELETE", "/serving/7/chatapp", None, None)]


class TestWhereFeedbackWasGiven:
    def test_a_verdict_from_the_chat_app_says_so(self):
        from hopsworks_agents.eval.sdk.models import Feedback

        given = Feedback.from_api(
            {"feedbackId": "f", "reviewer": "user:meb10000", "source": "chat-app"}
        )
        assert given.given_via == "chat-app"
        # who gave it is a separate question
        assert given.source != "chat-app"

    def test_a_verdict_that_does_not_say_has_none(self):
        from hopsworks_agents.eval.sdk.models import Feedback

        assert Feedback.from_api({"feedbackId": "f"}).given_via is None


class TestChecks:
    """Uploading and registering a project's own checks, and reading a run back through one."""

    FILE = (
        "from hopsworks_agents.eval.checks import check\n"
        "@check(needs_trace=False, description='Says the')\n"
        "def answers_in_english(ctx, prefix: str = 'the'):\n"
        "    return ctx.answer.lower().startswith(prefix)\n"
    )

    @staticmethod
    def _fake_dataset_api(monkeypatch):
        from hopsworks_common.core import dataset_api

        calls: list[tuple] = []

        class FakeDatasetApi:
            def mkdir(self, path):
                calls.append(("mkdir", path))

            def upload(self, local, target, overwrite=True):
                calls.append(("upload", os.path.basename(local), target, overwrite))

        monkeypatch.setattr(dataset_api, "DatasetApi", FakeDatasetApi)
        return calls

    def test_upload_puts_the_file_in_the_project_and_registers_one_entry(
        self, tmp_path, monkeypatch
    ):
        calls = self._fake_dataset_api(monkeypatch)
        (tmp_path / "english.py").write_text(self.FILE)
        evals, session = client(
            Reply([]),  # find: no entry of that name yet
            Reply({"templateId": "e", "name": "english", "spec": "[]"}),
        )
        saved = evals.checks.upload(str(tmp_path / "english.py"), tags=["support"])
        assert saved.template_id == "e"
        assert calls == [
            ("mkdir", "Resources/agent_evals/checks"),
            ("upload", "english.py", "Resources/agent_evals/checks", True),
        ]
        method, url, _params, body = session.sent[-1]
        assert (method, url) == ("POST", "/agent-evals/evaluators")
        assert json.loads(body["spec"]) == [
            {
                "type": "python",
                "name": "english",
                "file": "Resources/agent_evals/checks/english.py",
                "params": {"answers_in_english": {"prefix": "the"}},
            }
        ]
        assert body["description"] == "answers_in_english: Says the"
        assert json.loads(body["tags"]) == ["support", "custom-code"]

    def test_upload_without_registering_saves_no_entry(self, tmp_path, monkeypatch):
        calls = self._fake_dataset_api(monkeypatch)
        (tmp_path / "english.py").write_text(self.FILE)
        evals, session = client()
        assert evals.checks.upload(str(tmp_path / "english.py"), register=False) is None
        assert [c[0] for c in calls] == ["mkdir", "upload"]
        assert session.sent == []

    def test_register_names_the_deployments_repository_without_uploading(
        self, tmp_path, monkeypatch
    ):
        calls = self._fake_dataset_api(monkeypatch)
        (tmp_path / "english.py").write_text(self.FILE)
        evals, session = client(
            Reply([]),
            Reply({"templateId": "e", "name": "english", "spec": "[]"}),
        )
        evals.checks.register(
            str(tmp_path / "english.py"), git="deployment", path="evaluation/english.py"
        )
        assert calls == []
        _method, _url, _params, body = session.sent[-1]
        assert json.loads(body["spec"]) == [
            {
                "type": "python",
                "name": "english",
                "git": "deployment",
                "path": "evaluation/english.py",
                "params": {"answers_in_english": {"prefix": "the"}},
            }
        ]

    def test_register_updates_this_sources_entry_and_refuses_another(
        self, tmp_path, monkeypatch
    ):
        self._fake_dataset_api(monkeypatch)
        (tmp_path / "pricing.py").write_text(self.FILE)
        own = {
            "templateId": "e",
            "name": "pricing",
            "spec": json.dumps([{"type": "python", "name": "pricing", "file": "Resources/x/pricing.py"}]),
            "tags": json.dumps(["custom-code", "support"]),
        }  # fmt: skip
        evals, session = client(Reply([own]), Reply(own))
        evals.checks.register(
            str(tmp_path / "pricing.py"), file="Resources/x/pricing.py"
        )
        _method, _url, _params, body = session.sent[-1]
        assert body["templateId"] == "e"
        assert json.loads(body["tags"]) == ["support", "custom-code"]

        # An LLM judge that happens to be named "pricing" is not replaced.
        judge = {
            "templateId": "j",
            "name": "pricing",
            "spec": json.dumps([{"type": "llm_judge"}]),
        }
        evals, session = client(Reply([judge]))
        with pytest.raises(AgentServingError, match="is not this source's"):
            evals.checks.register(
                str(tmp_path / "pricing.py"), file="Resources/x/pricing.py"
            )
        assert [m for m, *_ in session.sent] == ["GET"]

        # Nor is this file's entry pointing somewhere else.
        other = {"templateId": "o", "name": "pricing", "spec": json.dumps([{"type": "python", "name": "pricing", "file": "Resources/y/pricing.py"}])}  # fmt: skip
        evals, _session = client(Reply([other]))
        with pytest.raises(AgentServingError, match="is not this source's"):
            evals.checks.register(
                str(tmp_path / "pricing.py"), file="Resources/x/pricing.py"
            )

    def test_declared_in_asks_the_backend_and_reads_as_declared_does(self):
        evals, session = client(
            Reply(
                [
                    {
                        "name": "answers_in_english",
                        "readsExpectation": False,
                        "needsTrace": False,
                        "description": "Says the",
                        "defaults": {"prefix": "the"},
                    }
                ]
            )
        )
        declared = evals.checks.declared_in("Resources/agent_evals/checks/english.py")
        assert session.sent == [
            (
                "GET",
                "/agent-evals/checks/declared",
                {"path": "Resources/agent_evals/checks/english.py"},
                None,
            )
        ]
        assert declared == [
            {
                "name": "answers_in_english",
                "reads_expectation": False,
                "needs_trace": False,
                "description": "Says the",
                "defaults": {"prefix": "the"},
            }
        ]

    def test_checks_manifest_reads_what_a_version_froze(self):
        frozen = {"ab12-pricing.py": {"url": "https://x/r.git", "commit": "abc"}}
        evals, session = client(Reply(frozen))
        assert evals.suites.checks_manifest("s1", version=2) == frozen
        assert session.sent == [
            ("GET", "/agent-evals/suites/s1/checks-manifest", {"version": 2}, None)
        ]

    def test_replay_grades_every_trial_and_writes_nothing(self):
        evals, session = client(
            Reply({"runId": "r1", "suiteId": "s1", "suiteVersion": 1, "status": "SUCCEEDED"}),
            Reply(
                [
                    {
                        "taskId": "t1",
                        "version": 1,
                        "inputMessages": json.dumps([{"role": "user", "content": "hi"}]),
                        "expectations": {"agrees": "yes"},
                        "subject": "alice",
                        "context": json.dumps({"tier": "gold"}),
                    }
                ]
            ),
            Reply(
                [
                    {"trialId": "a", "runId": "r1", "taskId": "t1", "status": "PASSED", "finalOutput": "yes indeed", "inputTokens": 13},
                    {"trialId": "b", "runId": "r1", "taskId": "t1", "status": "FAILED", "finalOutput": "no"},
                ]
            ),
        )  # fmt: skip

        @declare_check(needs_trace=False, reads_expectation=True)
        def agrees(ctx):
            return CheckResult(
                passed=ctx.expectation in ctx.answer,
                assertions={
                    "subject": ctx.task.subject,
                    "tier": ctx.task.context.get("tier"),
                    "status": ctx.trial.status,
                    "tokens": ctx.trial.input_tokens,
                },
            )

        graded = evals.runs.replay("r1", agrees)
        assert [(t.trial_id, r.passed) for t, r in graded] == [
            ("a", True),
            ("b", False),
        ]
        assert graded[0][1].assertions == {
            "subject": "alice",
            "tier": "gold",
            "status": "PASSED",
            "tokens": 13,
        }
        assert [m for m, *_ in session.sent] == ["GET", "GET", "GET"]


class TestCaseIdentity:
    def test_the_same_question_about_two_pictures_is_two_cases(self):
        from hopsworks_agents.eval.sdk.evals import _case_key
        from hopsworks_agents.eval.sdk.models import Task

        def asked(**fields):
            return _case_key(Task(task_id="t", **fields), ["Describe this image"])

        cat = asked(attachments=[{"name": "image.png", "sha256": "aa", "size": 10}])
        # how a file is sent is part of the case: a picture stored as a plain
        # file reaches the agent as a file part, which is another request
        as_file = asked(
            attachments=[{"name": "image.png", "sha256": "aa", "mimeType": "image/png"}]
        )
        assert as_file != cat
        dog = asked(attachments=[{"name": "image.png", "sha256": "bb", "size": 10}])
        assert cat != dog
        # stored before digests were kept: told apart by size
        assert asked(attachments=[{"name": "a.png", "size": 1}]) != asked(
            attachments=[{"name": "a.png", "size": 2}]
        )
        # the order is part of the case: "which picture is first?" about the
        # same two pictures swapped is sent as a different request
        both = [{"name": "a.png", "sha256": "aa"}, {"name": "b.png", "sha256": "bb"}]
        assert asked(attachments=both) != asked(attachments=both[::-1])

    def test_a_task_that_attaches_nothing_keeps_the_key_it_had(self):
        from hopsworks_agents.eval.sdk.evals import _case_key
        from hopsworks_agents.eval.sdk.models import Task

        assert _case_key(Task(task_id="t"), ["Where is order 4182?"]) == (
            "Where is order 4182?"
        )
