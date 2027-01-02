"""Multimodal evaluation: attachments reach the agent, and what it returns beyond text is graded.

The delivery rules are the chat panel's, so these tests pin them: a suite that
sends a picture differently from the panel measures an agent nobody talks to.
"""

import base64
import json

import pytest
from hopsworks_agents.eval.client import HopsworksAgentClient
from hopsworks_agents.eval.evaluator_spec import SpecError, _evaluators_from_spec
from hopsworks_agents.eval.evaluators import (
    FilePartContainsEvaluator,
    FilePartRegexEvaluator,
    ResponsePartEvaluator,
)
from hopsworks_agents.eval.judge_config import JudgeConfig
from hopsworks_agents.eval.judges import LlmJudgeEvaluator, _images_for
from hopsworks_agents.eval.models import (
    ExecutionMode,
    Part,
    Suite,
    Task,
    Trial,
    TrialStatus,
)
from hopsworks_agents.eval.parts import (
    ATTACHMENT_TOO_LARGE,
    MAX_BINARY_BYTES,
    MAX_TEXT_BYTES,
    MODALITY_NOT_ACCEPTED,
    TOO_MANY_ATTACHMENTS,
    _deliver,
    _limits,
    _parts_of,
    _trial_dir,
)
from hopsworks_agents.eval.run_job import (
    _store_output_parts,
    _to_suite,
    _trial_rows,
    _without_undeclared,
)
from hopsworks_agents.eval.runner import AgentResponse, _run_suite


PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16
WAV = b"RIFF" + b"\x00" * 40
CSV = b"region,revenue\nEast,2775\nWest,1200\n"


def manifest(*modalities, **extra):
    hopsworks = {"trace_correlation": True, "eval_mode": True, **extra}
    if modalities:
        hopsworks["input_modalities"] = list(modalities)
    return {"capabilities": {"custom": {"hopsworks": hopsworks}}}


def part(name, media_type, data, kind=None):
    kind = kind or (
        "image"
        if media_type.startswith("image/")
        else "audio"
        if media_type.startswith("audio/")
        else "file"
    )
    return Part(type=kind, media_type=media_type, name=name, data=data, size=len(data))


# region delivery


class TestDelivery:
    def test_a_picture_goes_as_an_image_part_when_the_agent_takes_images(self):
        delivery = _deliver(
            [part("chart.png", "image/png", PNG)], manifest("text", "image")
        )
        assert delivery.refusal is None
        assert delivery.parts == [
            {
                "type": "image",
                "media_type": "image/png",
                "data": base64.b64encode(PNG).decode(),
            }
        ]
        assert delivery._text("What is this?") == "What is this?"

    def test_a_recording_goes_as_an_audio_part(self):
        delivery = _deliver(
            [part("clip.wav", "audio/wav", WAV)], manifest("text", "audio")
        )
        assert delivery.parts[0]["type"] == "audio"

    def test_a_text_file_is_inlined_as_the_panel_inlines_it(self):
        delivery = _deliver([part("sales.csv", "text/csv", CSV)], manifest("text"))
        assert delivery.parts == []
        assert delivery._text("Total revenue by region") == (
            "Total revenue by region\n\n--- Attached file: sales.csv ---\n"
            f"{CSV.decode()}\n--- End of sales.csv ---"
        )

    def test_a_text_file_is_inlined_even_when_the_agent_takes_files(self):
        # The panel decides text before it decides file.
        delivery = _deliver(
            [part("notes.md", "application/octet-stream", b"# hi")],
            manifest("text", "file"),
        )
        assert delivery.parts == []
        assert "--- Attached file: notes.md ---" in delivery._text("")

    def test_a_binary_file_goes_as_a_file_part_with_its_name(self):
        delivery = _deliver(
            [part("report.pdf", "application/pdf", b"%PDF-1.7")],
            manifest("text", "file"),
        )
        assert delivery.parts[0]["type"] == "file"
        assert delivery.parts[0]["name"] == "report.pdf"

    def test_a_picture_to_an_agent_taking_files_but_not_images_goes_as_a_file(self):
        delivery = _deliver(
            [part("chart.png", "image/png", PNG)], manifest("text", "file")
        )
        assert delivery.parts[0]["type"] == "file"

    def test_what_the_agent_cannot_take_refuses_the_trial_by_name(self):
        delivery = _deliver([part("chart.png", "image/png", PNG)], manifest("text"))
        assert delivery.refusal is not None
        kind, message = delivery.refusal
        assert kind == MODALITY_NOT_ACCEPTED
        assert "chart.png" in message
        assert "text" in message

    def test_over_the_panels_limits_refuses(self):
        big_text = part("big.csv", "text/csv", b"x" * (MAX_TEXT_BYTES + 1))
        big_image = part("big.png", "image/png", b"x" * (MAX_BINARY_BYTES + 1))
        assert _deliver([big_text], manifest("text")).refusal[0] == ATTACHMENT_TOO_LARGE
        assert (
            _deliver([big_image], manifest("text", "image")).refusal[0]
            == ATTACHMENT_TOO_LARGE
        )

    def test_an_attachment_listed_over_the_limit_is_refused_by_its_size(self):
        # its bytes were never read: the listed size is enough to refuse it
        listed = Part(
            type="image",
            media_type="image/png",
            name="huge.png",
            size=MAX_BINARY_BYTES + 1,
        )
        refusal = _deliver([listed], manifest("text", "image")).refusal
        assert refusal[0] == ATTACHMENT_TOO_LARGE and "huge.png" in refusal[1]

    def test_more_files_than_a_message_may_carry_refuses_the_trial(self):
        files = [part(f"p{i}.png", "image/png", PNG) for i in range(11)]
        refusal = _deliver(files, manifest("text", "image")).refusal
        assert refusal[0] == TOO_MANY_ATTACHMENTS and "11 files" in refusal[1]
        # ten is what an agent that declares nothing takes
        assert _deliver(files[:10], manifest("text", "image")).refusal is None

    def test_the_agents_own_limits_are_the_ones_applied(self):
        # an agent built for many pictures says so, and one that wants small
        # files says that; a run sends what the chat panel would send it
        roomy = manifest("text", "image", attachment_limits={"max_files": 20})
        files = [part(f"p{i}.png", "image/png", PNG) for i in range(11)]
        assert _deliver(files, roomy).refusal is None

        strict = manifest("text", "image", attachment_limits={"max_file_bytes": 8})
        refusal = _deliver([part("chart.png", "image/png", PNG)], strict).refusal
        assert refusal[0] == ATTACHMENT_TOO_LARGE and "up to 8 bytes" in refusal[1]

    def test_files_within_their_own_limit_can_be_too_much_together(self):
        together = manifest(
            "text", "image", attachment_limits={"max_total_bytes": len(PNG) + 1}
        )
        two = [part("a.png", "image/png", PNG), part("b.png", "image/png", PNG)]
        refusal = _deliver(two, together).refusal
        assert refusal[0] == ATTACHMENT_TOO_LARGE and "together" in refusal[1]

    def test_a_declared_limit_that_is_not_a_number_falls_back_to_the_default(self):
        odd = manifest("text", "image", attachment_limits={"max_files": "many"})
        assert _limits(odd)["max_files"] == 10
        assert _limits(manifest("text"))["max_files"] == 10

    def test_an_agent_that_declares_no_modalities_takes_text_as_in_the_panel(self):
        # the chat panel reads a missing list, or one that is not strings, as
        # text only; a run that sent a picture would send what the panel never does
        for undeclared in (
            manifest(),
            {"capabilities": {"custom": {"hopsworks": {"input_modalities": [1]}}}},
        ):
            refused = _deliver([part("chart.png", "image/png", PNG)], undeclared)
            assert refused.refusal[0] == MODALITY_NOT_ACCEPTED
            inlined = _deliver([part("sales.csv", "text/csv", CSV)], undeclared)
            assert inlined.refusal is None and inlined.inlined


# endregion

# region reply parts


class TestReplyParts:
    def test_keeps_message_parts_and_artifact_parts_with_their_bytes(self):
        body = {
            "message": {
                "role": "assistant",
                "content": [
                    {"type": "text", "text": "Highest: East"},
                    {
                        "type": "image",
                        "media_type": "image/png",
                        "data": base64.b64encode(PNG).decode(),
                    },
                ],
            },
            "artifacts": [
                {
                    "name": "totals.csv",
                    "parts": [
                        {
                            "type": "file",
                            "name": "totals.csv",
                            "media_type": "text/csv",
                            "data": base64.b64encode(CSV).decode(),
                        }
                    ],
                },
                {"name": "summary", "parts": [{"type": "text", "text": "East wins"}]},
            ],
        }
        parts = _parts_of(body)
        assert [(p.type, p.name) for p in parts] == [
            ("image", "image-1.png"),
            ("file", "totals.csv"),
            ("file", "summary"),
        ]
        assert parts[0].data == PNG
        assert parts[1].artifact == "totals.csv"
        assert parts[1]._text() == CSV.decode()
        assert parts[2]._text() == "East wins"

    def test_data_that_is_not_base64_is_not_a_picture(self):
        body = {
            "message": {
                "content": [
                    {"type": "image", "media_type": "image/png", "data": "not base64!"},
                    {"type": "file", "name": "empty.csv", "media_type": "text/csv"},
                ]
            }
        }
        broken, empty = _parts_of(body)
        assert broken.malformed and broken.data == b""
        # an empty file is a file; a part that cannot be decoded is not one
        assert not empty.malformed
        trial_parts = [broken]
        result = graded(ResponsePartEvaluator(part_type="image"), trial_parts)
        assert result.passed is False
        assert "not valid base64" in result.reason
        assert broken._row()["malformed"] is True

    def test_a_picture_with_no_bytes_is_not_a_picture_and_an_empty_file_is_a_file(
        self,
    ):
        # an agent whose chart failed to render sends an image part with nothing in it
        body = {
            "message": {
                "content": [
                    {"type": "image", "media_type": "image/png", "data": ""},
                    {"type": "audio", "media_type": "audio/wav"},
                    {"type": "file", "name": "empty.csv", "media_type": "text/csv"},
                ]
            }
        }
        picture, clip, empty = _parts_of(body)
        assert picture.malformed and clip.malformed and not empty.malformed
        assert not graded(ResponsePartEvaluator(part_type="image"), [picture]).passed
        assert graded(ResponsePartEvaluator(part_type="file"), [empty]).passed

    def test_a_reply_is_held_up_to_a_budget_and_listed_past_it(self, monkeypatch):
        import hopsworks_agents.eval.parts as parts_module

        monkeypatch.setattr(parts_module, "MAX_REPLY_BYTES", 100)
        big = base64.b64encode(b"x" * 80).decode()
        body = {
            "message": {
                "content": [
                    {"type": "file", "name": "a.bin", "media_type": "x/y", "data": big},
                    {"type": "file", "name": "b.bin", "media_type": "x/y", "data": big},
                ]
            }
        }
        first, second = _parts_of(body)
        assert first.data and not first.not_held
        # listed, with its size, and not decoded into memory
        assert second.not_held and second.data == b"" and second.size == 80
        assert second._row()["not_held"] is True and not second.malformed

    def test_a_url_part_is_kept_without_bytes(self):
        parts = _parts_of(
            {
                "message": {
                    "content": [{"type": "url", "url": "https://x/y.png", "name": "y"}]
                }
            }
        )
        assert parts[0].type == "url"
        assert parts[0].url == "https://x/y.png"
        assert parts[0].data == b""

    def test_a_binary_file_is_not_text(self):
        assert part("blob.bin", "application/octet-stream", PNG)._text() is None
        assert (
            part("data.bin", "application/octet-stream", b"a,b\n1,2")._text()
            == "a,b\n1,2"
        )

    def test_the_client_sends_parts_after_the_text_and_reads_them_back(self):
        class Session:
            def __init__(self):
                self.posted = []

            def post(self, url, **kwargs):
                self.posted.append(kwargs)

                class Response:
                    status_code = 200
                    text = ""

                    @staticmethod
                    def json():
                        return {
                            "message": {
                                "content": [
                                    {"type": "text", "text": "ok"},
                                    {
                                        "type": "image",
                                        "media_type": "image/png",
                                        "data": base64.b64encode(PNG).decode(),
                                    },
                                ]
                            },
                            "status": "completed",
                        }

                return Response()

        session = Session()
        client = HopsworksAgentClient(
            session=session,
            api_base="https://cluster",
            project_id=1,
            project_name="p",
            deployment_id=7,
            agent_url="https://agent",
        )
        sent = {"type": "image", "media_type": "image/png", "data": "AAAA"}
        response = client._send_prompt(
            "q", traceparent="t", baggage="b", timeout_s=5, parts=[sent]
        )
        content = session.posted[0]["json"]["message"]["content"]
        assert content == [{"type": "text", "text": "q"}, sent]
        assert response.text == "ok"
        assert [p.type for p in response.parts] == ["image"]
        assert response.parts[0].data == PNG

    def test_the_agents_own_refusal_for_size_counts_against_it(self):
        from hopsworks_agents.eval.client import _refused_for_size

        class Refusal:
            status_code = 413

            def __init__(self, body):
                self._body = body

            def json(self):
                if self._body is None:
                    raise ValueError("not JSON")
                return self._body

        assert _refused_for_size(Refusal({"detail": {"code": "request_too_large"}}))
        # a 413 from a proxy in between says nothing about the agent
        assert not _refused_for_size(Refusal(None))
        assert not _refused_for_size(Refusal({"detail": "Payload Too Large"}))

    def test_the_client_reads_an_attachment_through_the_evals_api(self):
        class Session:
            url = ""

            def get(self, url, **kwargs):
                Session.url = url

                class Response:
                    content = PNG

                    @staticmethod
                    def raise_for_status():
                        return None

                return Response()

        client = HopsworksAgentClient(
            session=Session(),
            api_base="https://cluster",
            project_id=1,
            project_name="p",
            deployment_id=7,
            agent_url="https://agent",
        )
        assert client._fetch_attachment("t 1", "chart.png") == PNG
        assert Session.url.endswith(
            "/project/1/agent-evals/tasks/t%201/attachments/chart.png"
        )


# endregion

# region the runner


class MultimodalClient:
    def __init__(self, *, modalities=("text", "image"), reply_parts=(), files=None):
        self._manifest = manifest(*modalities)
        self._reply_parts = list(reply_parts)
        self._files = files if files is not None else {"chart.png": PNG}
        self.calls: list[dict] = []
        self.fetched: list[tuple[str, str]] = []

    def _fetch_manifest(self):
        return self._manifest

    def _fetch_attachment(self, task_id, name):
        self.fetched.append((task_id, name))
        if name not in self._files:
            raise FileNotFoundError(name)
        return self._files[name]

    def _send_prompt(self, prompt, *, traceparent, baggage, timeout_s, **kwargs):
        self.calls.append({"prompt": prompt, **kwargs})
        return AgentResponse(
            text="a chart of revenue",
            trace_id=traceparent.split("-")[1],
            latency_ms=5.0,
            parts=list(self._reply_parts),
        )

    def _fetch_trace(self, trace_id):
        return {"trace_id": trace_id, "root_span_id": "r", "tool_calls": []}


def suite(*tasks, checks=()):
    return Suite(
        suite_id="s",
        execution_mode=ExecutionMode.READ_ONLY,
        tasks=list(tasks),
        evaluators=json.dumps(list(checks)),
    )


def task(task_id="t1", question="What is in this chart?", attachments=None, **kw):
    return Task(
        task_id=task_id,
        input_messages=json.dumps(
            [{"role": "user", "content": q} for q in question]
            if isinstance(question, list)
            else [{"role": "user", "content": question}]
        ),
        task_type="multi_turn" if isinstance(question, list) else "single_turn",
        attachments=attachments
        if attachments is not None
        else [{"name": "chart.png", "mimeType": "image/png", "size": len(PNG)}],
        **kw,
    )


def run(client, the_suite, n_trials=1, **config):
    from hopsworks_agents.eval.evaluator_spec import _evaluators_for_suite
    from hopsworks_agents.eval.runner import RunnerConfig

    return _run_suite(
        client,
        the_suite,
        run_id="r",
        deployment_id=7,
        evaluators=_evaluators_for_suite(the_suite),
        config=RunnerConfig(n_trials=n_trials, readiness_poll_s=0, **config),
        sleep=lambda _s: None,
    )


class TestRunner:
    def test_attachments_are_fetched_once_and_sent_on_the_first_turn_only(self):
        client = MultimodalClient()
        the_task = task(question=["What is in this chart?", "And the trend?"])
        result = run(client, suite(the_task), n_trials=2)
        assert client.fetched == [("t1", "chart.png")]
        first_turns = [
            c for c in client.calls if c["prompt"] == "What is in this chart?"
        ]
        second_turns = [c for c in client.calls if c["prompt"] == "And the trend?"]
        assert len(first_turns) == 2
        assert all(c["parts"][0]["type"] == "image" for c in first_turns)
        assert all("parts" not in c for c in second_turns)
        assert all(
            t.status is TrialStatus.TRACE_MISSING or t.parts_captured
            for t in result.trials
        )
        assert "[attached: chart.png]" in result.trials[0].transcript

    def test_a_text_attachment_is_inlined_into_the_question(self):
        client = MultimodalClient(modalities=("text",), files={"sales.csv": CSV})
        the_task = task(
            question="Total revenue by region",
            attachments=[{"name": "sales.csv", "mimeType": "text/csv"}],
        )
        run(client, suite(the_task))
        assert "--- Attached file: sales.csv ---" in client.calls[0]["prompt"]
        assert "parts" not in client.calls[0]

    def test_an_attachment_with_no_type_is_typed_by_its_name(self):
        # attached from bytes, or by an older client: a picture is still a picture
        client = MultimodalClient()
        the_task = task(attachments=[{"name": "chart.png", "size": len(PNG)}])
        run(client, suite(the_task))
        sent = client.calls[0]["parts"][0]
        assert (sent["type"], sent["media_type"]) == ("image", "image/png")

    def test_an_attachment_over_the_limit_is_not_downloaded(self):
        client = MultimodalClient()
        the_task = task(
            attachments=[
                {
                    "name": "huge.png",
                    "mimeType": "image/png",
                    "size": MAX_BINARY_BYTES + 1,
                }
            ]
        )
        trial = run(client, suite(the_task)).trials[0]
        assert client.fetched == []
        assert trial.status is TrialStatus.FAILED
        assert trial.error_type == ATTACHMENT_TOO_LARGE
        assert client.calls == []

    def test_a_text_file_within_the_text_limit_is_read_whatever_the_binary_limit(
        self,
    ):
        # one rule decides what is fetched and what is sent: a CSV larger than
        # the binary limit and well inside the text one must arrive whole
        csv = b"region,revenue\n" + b"East,2775\n" * 200
        client = MultimodalClient(files={"sales.csv": csv})
        client._manifest = manifest(
            "text",
            attachment_limits={"max_file_bytes": 1024, "max_total_bytes": 1024 * 1024},
        )
        the_task = task(
            question="Total revenue",
            attachments=[
                {"name": "sales.csv", "mimeType": "text/csv", "size": len(csv)}
            ],
        )
        trial = run(client, suite(the_task)).trials[0]
        assert trial.error_type in (None, "")
        assert csv.decode() in client.calls[0]["prompt"]

    def test_attachment_bytes_are_held_only_while_the_task_runs(self):
        client = MultimodalClient()
        tasks = [task(task_id=f"t{i}") for i in range(3)]
        seen = []
        original = client._send_prompt

        def watching(prompt, **kwargs):
            seen.append(sum(bool(t.attached) for t in tasks))
            return original(prompt, **kwargs)

        client._send_prompt = watching
        run(client, suite(*tasks), n_trials=2, max_concurrency=1)
        # one task's bytes at a time at concurrency one, and none afterwards
        assert set(seen) == {1}
        assert all(not t.attached for t in tasks)
        # still read once per task, not once per trial
        assert sorted(client.fetched) == [(f"t{i}", "chart.png") for i in range(3)]

    def test_a_small_request_fits_a_small_request_limit(self):
        # the estimate is a floor: a one-byte file under a 4 KiB request limit
        # is sent, and the agent, which measures the request, decides
        client = MultimodalClient(files={"chart.png": b"x"})
        client._manifest = manifest(
            "text",
            "image",
            attachment_limits={
                "max_request_bytes": 4096,
                "max_total_bytes": 1024,
                "max_file_bytes": 512,
            },
        )
        the_task = task(
            attachments=[{"name": "chart.png", "mimeType": "image/png", "size": 1}]
        )
        trial = run(client, suite(the_task)).trials[0]
        assert trial.error_type in (None, "")
        assert len(client.calls) == 1

    def test_one_slow_trial_does_not_hold_the_rest_unrecorded(self):
        import threading

        release = threading.Event()
        recorded: list[str] = []

        class Slow(MultimodalClient):
            def _send_prompt(self, prompt, **kwargs):
                if prompt == "slow":
                    release.wait(timeout=10)
                return super()._send_prompt(prompt, **kwargs)

        client = Slow()
        tasks = [task(task_id="t0", question="slow", attachments=[])] + [
            task(task_id=f"t{i}", question="quick", attachments=[])
            for i in range(1, 20)
        ]

        def on_progress(batch):
            recorded.extend(t.task_id for t in batch)
            if len(recorded) >= 5:
                release.set()

        from hopsworks_agents.eval.evaluator_spec import _evaluators_for_suite
        from hopsworks_agents.eval.runner import RunnerConfig

        the_suite = suite(*tasks)
        result = _run_suite(
            client,
            the_suite,
            run_id="r",
            deployment_id=7,
            evaluators=_evaluators_for_suite(the_suite),
            config=RunnerConfig(readiness_poll_s=0, max_concurrency=2, write_batch=1),
            sleep=lambda _s: None,
            on_progress=on_progress,
        )
        # the quick trials were recorded while the slow one was still running
        assert recorded.index("t0") >= 5
        # and every trial is in the result, once
        assert sorted(t.task_id for t in result.trials) == sorted(
            t.task_id for t in the_suite.tasks
        )

    def test_a_message_too_large_once_encoded_fails_the_trial_unsent(self):
        # each file fits and so do all together, but base64 makes the request
        # a third larger than the files, and the agent takes only so much
        client = MultimodalClient(files={"chart.png": b"x" * 30000})
        client._manifest = manifest(
            "text", "image", attachment_limits={"max_request_bytes": 35000}
        )
        the_task = task(
            attachments=[{"name": "chart.png", "mimeType": "image/png", "size": 30000}]
        )
        trial = run(client, suite(the_task)).trials[0]
        assert trial.status is TrialStatus.FAILED
        assert (
            trial.error_type == ATTACHMENT_TOO_LARGE
            and "as sent" in trial.error_message
        )
        assert client.fetched == [] and client.calls == []

    def test_a_passing_storage_error_costs_one_trial_not_the_task(self):
        class Flaky(MultimodalClient):
            failures = 1

            def _fetch_attachment(self, task_id, name):
                if Flaky.failures:
                    Flaky.failures -= 1
                    raise OSError("try again")
                return super()._fetch_attachment(task_id, name)

        client = Flaky()
        trials = run(client, suite(task()), n_trials=3, max_concurrency=1).trials
        unreadable = [t for t in trials if t.error_type == "ATTACHMENT_UNREADABLE"]
        assert len(unreadable) == 1 and len(client.calls) == 2

    def test_an_agent_that_cannot_take_the_attachment_fails_the_trial_unsent(self):
        client = MultimodalClient(modalities=("text",))
        result = run(client, suite(task()))
        trial = result.trials[0]
        assert trial.status is TrialStatus.FAILED
        assert trial.error_type == MODALITY_NOT_ACCEPTED
        assert client.calls == []

    def test_an_unreadable_attachment_is_the_harness_failing(self):
        client = MultimodalClient(files={})
        trial = run(client, suite(task())).trials[0]
        assert trial.status is TrialStatus.INFRA_ERROR
        assert trial.error_type == "ATTACHMENT_UNREADABLE"
        assert client.calls == []

    def test_the_replys_parts_are_graded(self):
        reply = [part("chart.png", "image/png", PNG)]
        client = MultimodalClient(reply_parts=reply)
        result = run(
            client,
            suite(
                task(),
                checks=[
                    {"type": "response_part", "name": "chart", "part_type": "image"},
                    {
                        "type": "response_part",
                        "name": "no files",
                        "part_type": "file",
                        "min_count": 0,
                        "max_count": 0,
                    },
                ],
            ),
        )
        trial = result.trials[0]
        assert trial.parts_captured
        assert [p.name for p in trial.output_parts] == ["chart.png"]
        assert trial.status is TrialStatus.PASSED
        assert all(r.passed for r in trial.evaluator_results)

    def test_a_task_without_attachments_runs_as_before(self):
        client = MultimodalClient()
        run(client, suite(task(attachments=[])))
        assert client.fetched == []
        assert "parts" not in client.calls[0]


# endregion

# region the part checks


def graded(evaluator, parts, *, captured=True, the_task=None):
    trial = Trial(
        trial_id="x",
        run_id="r",
        task_id="t",
        task_version=1,
        trial_index=0,
        deployment_id=7,
        output_parts=list(parts),
        parts_captured=captured,
    )
    return evaluator._grade(the_task or Task("t", "[]"), trial, None)


class TestPartChecks:
    def test_response_part_counts_by_type_and_media_type(self):
        parts = [
            part("a.png", "image/png", PNG),
            part("b.jpg", "image/jpeg", PNG),
            part("t.csv", "text/csv", CSV),
        ]
        assert graded(
            ResponsePartEvaluator(part_type="image", min_count=2), parts
        ).passed
        assert graded(ResponsePartEvaluator(media_type="text/csv"), parts).passed
        result = graded(ResponsePartEvaluator(part_type="audio"), parts)
        assert result.passed is False
        assert "expected at least 1" in result.reason
        assert not graded(
            ResponsePartEvaluator(part_type="image", min_count=0, max_count=1), parts
        ).passed

    def test_response_part_filters_by_name(self):
        parts = [part("revenue.png", "image/png", PNG), part("x.png", "image/png", PNG)]
        evaluator = ResponsePartEvaluator(
            name_pattern=r"^revenue", min_count=1, max_count=1
        )
        assert graded(evaluator, parts).passed

    def test_part_checks_are_ungradable_on_a_trace(self):
        for evaluator in (
            ResponsePartEvaluator(),
            FilePartContainsEvaluator(expected="East"),
            FilePartRegexEvaluator(r"East"),
        ):
            result = graded(evaluator, [], captured=False)
            assert result.ungradable
            assert "trace" in result.reason

    def test_file_part_contains_reads_the_files_text(self):
        parts = [part("totals.csv", "text/csv", CSV)]
        assert graded(FilePartContainsEvaluator(expected="east,2775"), parts).passed
        assert not graded(FilePartContainsEvaluator(expected="North"), parts).passed

    def test_file_part_contains_reads_the_tasks_expectation(self):
        the_task = Task("t", "[]", expectations={"file_part_contains": "West,1200"})
        parts = [part("totals.csv", "text/csv", CSV)]
        assert graded(FilePartContainsEvaluator(), parts, the_task=the_task).passed
        assert graded(FilePartContainsEvaluator(), parts).ungradable

    def test_no_text_file_is_a_failure_not_ungradable(self):
        result = graded(
            FilePartContainsEvaluator(expected="East"),
            [part("chart.png", "image/png", PNG)],
        )
        assert result.passed is False
        assert not result.ungradable

    def test_file_part_regex_both_ways(self):
        parts = [part("totals.csv", "text/csv", CSV)]
        assert graded(FilePartRegexEvaluator(r"East,\d+"), parts).passed
        assert graded(
            FilePartRegexEvaluator(r"North", should_match=False), parts
        ).passed
        assert not graded(
            FilePartRegexEvaluator(r"East", should_match=False), parts
        ).passed

    def test_a_flag_in_quotes_is_refused_not_read_as_true(self):
        # bool("false") is true: the check would run inverted
        for entry in (
            {"type": "file_part_regex", "pattern": "x", "should_match": "false"},
            {"type": "regex", "pattern": "x", "should_match": "false"},
            {"type": "regex", "pattern": "x", "should_match": 0},
        ):
            with pytest.raises(SpecError, match="true or false"):
                _evaluators_from_spec([entry])
        built = _evaluators_from_spec(
            [{"type": "file_part_regex", "pattern": "x", "should_match": False}]
        )
        assert built[0].should_match is False

    def test_file_part_regex_anchors_at_each_line(self):
        parts = [part("totals.csv", "text/csv", b"region,revenue\nEast,2775\n")]
        assert graded(FilePartRegexEvaluator(r"^East,2775$"), parts).passed

    def test_no_file_at_all_passes_a_pattern_that_must_not_match(self):
        # nothing matched, which is what was asked; the same reply fails a
        # pattern that must match, as there was nothing to match
        assert graded(FilePartRegexEvaluator(r"secret", should_match=False), []).passed
        assert not graded(FilePartRegexEvaluator(r"secret"), []).passed

    def test_the_spec_builds_and_refuses_them(self):
        built = _evaluators_from_spec(
            [
                {"type": "response_part", "part_type": "image", "min_count": "2"},
                {"type": "file_part_contains", "media_type": "text/csv"},
                {"type": "file_part_regex", "pattern": "a+"},
            ]
        )
        assert [e.type for e in built] == [
            "response_part",
            "file_part_contains",
            "file_part_regex",
        ]
        assert built[0].min_count == 2
        for bad in (
            {"type": "response_part", "part_type": "video"},
            {"type": "response_part", "min_count": -1},
            {"type": "response_part", "min_count": 1.5},
            {"type": "response_part", "min_count": 2, "max_count": 1},
            {"type": "file_part_regex"},
        ):
            with pytest.raises(SpecError):
                _evaluators_from_spec([bad])

    # endregion

    # region the judge

    def test_a_pattern_the_run_cannot_compile_fails_the_check_not_the_run(self):
        # saved through a validator that reads another dialect; the run goes on
        # and every trial says why this one check could not grade it
        built = _evaluators_from_spec(
            [
                {"type": "file_part_regex", "name": "bad", "pattern": "(?<=a{1,2})b"},
                {"type": "response_part", "name": "also bad", "name_pattern": "["},
            ]
        )
        results = [graded(check, []) for check in built]
        assert all(r.ungradable and r.assertions.get("skipped") for r in results)
        assert "regular expression" in results[0].reason


class TestJudgeImages:
    def test_images_from_the_task_and_the_reply_reach_the_completer(self):
        seen = {}

        def complete(prompt, images=None):
            seen["prompt"], seen["images"] = prompt, images
            return json.dumps({"scores": {"overall": 5}})

        judge = LlmJudgeEvaluator(
            complete,
            JudgeConfig(inputs=("user_request", "agent_response", "rubric", "images")),
        )
        the_task = Task(
            "t", "Describe it", expectations={"llm_judge": "names the trend"}
        )
        the_task.attached = [part("in.png", "image/png", PNG)]
        trial = Trial(
            trial_id="x",
            run_id="r",
            task_id="t",
            task_version=1,
            trial_index=0,
            deployment_id=7,
            final_output="up",
            output_parts=[part("out.png", "image/png", PNG)],
            parts_captured=True,
        )
        result = judge._grade(the_task, trial, None)
        assert result.passed
        assert [i.name for i in seen["images"]] == ["in.png", "out.png"]
        assert "Image 1: in.png, attached to the question" in seen["prompt"]
        assert "Image 2: out.png, returned by the agent" in seen["prompt"]

    def test_a_reply_of_only_a_picture_is_judged_not_passed_over(self):
        # the wrong chart with no text beside it: left ungradable it would pass
        # on its presence alone, since an ungradable check decides nothing
        calls = []

        def complete(prompt, images=None):
            calls.append(images)
            return json.dumps({"scores": {"overall": 1}})

        judge = LlmJudgeEvaluator(
            complete,
            JudgeConfig(inputs=("user_request", "agent_response", "rubric", "images")),
        )
        the_task = Task(
            "t", "Chart revenue", expectations={"llm_judge": "a revenue chart"}
        )
        trial = Trial(
            trial_id="x",
            run_id="r",
            task_id="t",
            task_version=1,
            trial_index=0,
            deployment_id=7,
            final_output="",
            output_parts=[part("wrong.png", "image/png", PNG)],
            parts_captured=True,
        )
        result = judge._grade(the_task, trial, None)
        assert [i.name for i in calls[0]] == ["wrong.png"]
        assert result.passed is False and not result.ungradable

    def test_the_returned_picture_is_shown_however_many_the_task_attaches(self):
        # eight attached pictures used to fill every place, and the judge
        # graded an answer it was never shown
        seen = {}

        def complete(prompt, images=None):
            seen["images"] = images
            return json.dumps({"scores": {"overall": 5}})

        judge = LlmJudgeEvaluator(
            complete,
            JudgeConfig(inputs=("user_request", "agent_response", "rubric", "images")),
        )
        the_task = Task("t", "Which is it?", expectations={"llm_judge": "the chart"})
        the_task.attached = [part(f"in{i}.png", "image/png", PNG) for i in range(8)]
        trial = Trial(
            "x",
            "r",
            "t",
            1,
            0,
            7,
            final_output="",
            output_parts=[part("out.png", "image/png", PNG)],
            parts_captured=True,
        )
        judge._grade(the_task, trial, None)
        names = [i.name for i in seen["images"]]
        assert "out.png" in names and len(names) == 8

    def test_an_answer_the_judge_cannot_be_shown_is_not_graded(self):
        # an SVG-only reply: a score from a judge that saw nothing is not a
        # grade, and it must not pass as one
        calls = []

        def complete(prompt, images=None):
            calls.append(images)
            return json.dumps({"scores": {"overall": 5}})

        judge = LlmJudgeEvaluator(
            complete,
            JudgeConfig(inputs=("user_request", "agent_response", "rubric", "images")),
        )
        the_task = Task("t", "Chart it", expectations={"llm_judge": "a chart"})
        trial = Trial(
            "x",
            "r",
            "t",
            1,
            0,
            7,
            final_output="",
            output_parts=[part("chart.svg", "image/svg+xml", b"<svg/>")],
            parts_captured=True,
        )
        result = judge._grade(the_task, trial, None)
        assert calls == []
        assert result.ungradable and result.assertions.get("skipped") is True

    def test_a_newline_beside_an_unviewable_picture_is_not_an_answer_in_words(self):
        calls = []

        def complete(prompt, images=None):
            calls.append(images)
            return json.dumps({"scores": {"overall": 5}})

        judge = LlmJudgeEvaluator(
            complete,
            JudgeConfig(inputs=("user_request", "agent_response", "rubric", "images")),
        )
        the_task = Task("t", "Chart it", expectations={"llm_judge": "a chart"})
        trial = Trial(
            "x",
            "r",
            "t",
            1,
            0,
            7,
            final_output="\n",
            output_parts=[part("chart.svg", "image/svg+xml", b"<svg/>")],
            parts_captured=True,
        )
        result = judge._grade(the_task, trial, None)
        assert calls == []
        assert result.ungradable and result.assertions.get("skipped") is True

    def test_no_text_and_no_picture_is_still_no_answer(self):
        judge = LlmJudgeEvaluator(
            lambda prompt, images=None: "{}",
            JudgeConfig(inputs=("user_request", "agent_response", "rubric", "images")),
        )
        the_task = Task("t", "Chart it", expectations={"llm_judge": "a chart"})
        trial = Trial("x", "r", "t", 1, 0, 7, final_output="", parts_captured=True)
        assert judge._grade(the_task, trial, None).ungradable

    def test_without_the_input_a_prompt_only_completer_still_works(self):
        def complete(prompt):
            return json.dumps({"scores": {"overall": 5}})

        judge = LlmJudgeEvaluator(complete, JudgeConfig())
        the_task = Task("t", "q", expectations={"llm_judge": "r"})
        the_task.attached = [part("in.png", "image/png", PNG)]
        trial = Trial("x", "r", "t", 1, 0, 7, final_output="a", parts_captured=True)
        assert judge._grade(the_task, trial, None).passed

    def test_types_no_provider_reads_are_listed_but_not_sent(self):
        the_task = Task("t", "q")
        the_task.attached = [part("in.svg", "image/svg+xml", b"<svg/>")]
        trial = Trial("x", "r", "t", 1, 0, 7)
        images, listing, _ = _images_for(the_task, trial)
        assert images == []
        assert "not shown: image/svg+xml" in listing


# endregion

# region the job


class FakeFeature:
    def __init__(self, name):
        self.name = name
        self.type = "string"


class FakeGroup:
    name = "agent_eval_trials"

    def __init__(self, *names):
        self.features = [FakeFeature(n) for n in names]


class TestJob:
    def test_tasks_carry_their_attachments_from_the_api(self):
        the_suite = _to_suite(
            {"suiteId": "s"},
            [
                {
                    "taskId": "t",
                    "inputMessages": "[]",
                    "attachments": [
                        {"name": "chart.png", "mimeType": "image/png", "size": 3},
                        {"mimeType": "nameless"},
                    ],
                }
            ],
        )
        assert the_suite.tasks[0].attachments == [
            {"name": "chart.png", "mimeType": "image/png", "size": 3}
        ]

    def test_the_trial_row_stores_the_parts_without_their_bytes(self):
        trial = Trial(
            "r/t/1/0",
            "r",
            "t",
            1,
            0,
            7,
            output_parts=[
                Part(
                    "image", "image/png", "c.png", PNG, len(PNG), path="t-v1-t0/1-c.png"
                )
            ],
        )
        from datetime import datetime, timezone

        row = _trial_rows([trial], datetime.now(tz=timezone.utc))[0]
        assert json.loads(row["output_parts"]) == [
            {
                "type": "image",
                "media_type": "image/png",
                "name": "c.png",
                "size": len(PNG),
                "path": "t-v1-t0/1-c.png",
            }
        ]
        bare = Trial("r/t/1/1", "r", "t", 1, 1, 7)
        assert (
            _trial_rows([bare], datetime.now(tz=timezone.utc))[0]["output_parts"] == ""
        )

    def test_a_group_created_before_the_column_is_written_without_it(self):
        import pandas as pd

        frame = pd.DataFrame([{"trial_id": "x", "output_parts": "[]"}])
        assert list(_without_undeclared(FakeGroup("trial_id"), frame).columns) == [
            "trial_id"
        ]
        assert list(
            _without_undeclared(FakeGroup("trial_id", "output_parts"), frame).columns
        ) == ["trial_id", "output_parts"]

    def test_output_bytes_are_stored_under_the_run_and_the_path_recorded(self):
        class DatasetApi:
            def __init__(self):
                self.made, self.uploaded = [], []

            def mkdir(self, path):
                self.made.append(path)

            def upload(self, local, target, overwrite=False):
                from pathlib import Path

                self.uploaded.append(
                    (Path(local).name, target, Path(local).read_bytes())
                )

        api = DatasetApi()
        trial = Trial(
            "r/t/1/0",
            "r",
            "task/1",
            1,
            0,
            7,
            output_parts=[
                part("my chart.png", "image/png", PNG),
                Part("url", url="https://x"),
                part(
                    "huge.bin",
                    "application/octet-stream",
                    b"x" * (10 * 1024 * 1024 + 1),
                ),
            ],
        )
        _store_output_parts(api, "proj", "run-1", [trial])
        folder = _trial_dir("task/1", 1, 0)
        root = "/Projects/proj/Resources/agent_evals/runs/run-1/outputs"
        assert api.made == [f"{root}/{folder}"]
        assert api.uploaded == [("1-my_chart.png", f"{root}/{folder}", PNG)]
        assert trial.output_parts[0].path == f"{folder}/1-my_chart.png"
        assert trial.output_parts[1].path == ""
        assert trial.output_parts[2].path == ""
        # stored once: a second call has nothing left to do
        _store_output_parts(api, "proj", "run-1", [trial])
        assert len(api.uploaded) == 1
        # and no longer held: the bytes are a file now, the size is kept
        assert trial.output_parts[0].data == b""
        assert trial.output_parts[0]._row()["size"] == len(PNG)
        assert trial.output_parts[2].data == b""

    def test_a_dataset_service_that_stalls_does_not_hold_the_rows(self):
        import threading
        import time

        gate = threading.Event()

        class Stalled:
            calls = 0

            def mkdir(self, path):
                pass

            def upload(self, local, target, overwrite=False):
                Stalled.calls += 1
                gate.wait(timeout=60)

        def trial(i):
            return Trial(
                f"r/t{i}/1/0",
                "r",
                f"t{i}",
                1,
                0,
                7,
                output_parts=[part("chart.png", "image/png", PNG)],
            )

        state: dict = {}
        first, later = [trial(0), trial(1)], [trial(2)]
        started = time.monotonic()
        _store_output_parts(Stalled(), "proj", "r", first, state=state, timeout_s=0.2)
        _store_output_parts(Stalled(), "proj", "r", later, state=state, timeout_s=0.2)
        gate.set()
        # one wait, not one per part: the service is given up on for this run
        assert time.monotonic() - started < 30 and Stalled.calls == 1
        assert state["stalled"] is True
        assert all(
            p.data == b"" and not p.path for t in first + later for p in t.output_parts
        )

    def test_bytes_are_let_go_when_storing_fails_or_cannot_happen(self):
        class Broken:
            def mkdir(self, path):
                pass

            def upload(self, local, target, overwrite=False):
                raise OSError("quota")

        def trials():
            return [
                Trial(
                    f"r/t{i}/1/0",
                    "r",
                    f"t{i}",
                    1,
                    0,
                    7,
                    output_parts=[part("chart.png", "image/png", PNG)],
                )
                for i in range(24)
            ]

        # a storage that refuses every write, and none at all: either way a
        # run's replies must not pile up in memory waiting for it
        for api in (Broken(), None):
            batch = trials()
            _store_output_parts(api, "proj", "run-1", batch)
            assert all(p.data == b"" for t in batch for p in t.output_parts)
            assert all(not p.path for t in batch for p in t.output_parts)
            assert all(
                p._row()["size"] == len(PNG) for t in batch for p in t.output_parts
            )

    def test_an_empty_file_and_a_name_with_dots_can_be_read_back(self):
        class DatasetApi:
            uploaded: list = []

            def mkdir(self, path):
                pass

            def upload(self, local, target, overwrite=False):
                from pathlib import Path

                self.uploaded.append((Path(local).name, Path(local).read_bytes()))

        api = DatasetApi()
        trial = Trial(
            "r/t/1/0",
            "r",
            "t",
            1,
            0,
            7,
            output_parts=[
                part("empty.csv", "text/csv", b""),
                part("report..final...csv", "text/csv", b"a,b"),
            ],
        )
        _store_output_parts(api, "proj", "run-1", [trial])
        # an empty file is still a file the agent returned
        assert api.uploaded[0] == ("1-empty.csv", b"")
        # the backend refuses a stored name with a run of dots, so none is written
        assert api.uploaded[1][0] == "2-report.final.csv"
        assert all(p.path for p in trial.output_parts)


# endregion
