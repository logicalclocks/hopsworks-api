"""Edge cases of system.yaml validation and of the build lease under races."""

from __future__ import annotations

import json
import os
import time
from unittest import mock

import pytest
from hopsworks.cli import system_doc


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("- a\n- b\n", "the document is not a mapping"),
        ("system: {}\nschema_version: 0\n", "`schema_version` must be a positive"),
        ("system: {}\nschema_version: '1'\n", "`schema_version` must be a positive"),
    ],
)
def test_documents_that_are_no_system_yaml(text, problem):
    assert problem in system_doc.problems(text)[0]


def test_the_owner_of_a_lease_without_a_user_name(monkeypatch):
    monkeypatch.setattr(
        system_doc.getpass, "getuser", mock.Mock(side_effect=KeyError("uid"))
    )
    assert system_doc._owner().startswith("?@")


@pytest.mark.parametrize("held", [{}, {"expires": None}, {"expires": "tomorrow"}])
def test_a_lease_without_a_readable_expiry_has_expired(held):
    assert system_doc.expired(held)


def _write_lease(directory, **fields):
    (directory / system_doc.LEASE).write_text(json.dumps(fields))


def test_a_lease_written_between_the_read_and_the_write_is_not_overwritten(
    tmp_path, monkeypatch
):
    _write_lease(tmp_path, owner="other", token="t", expires="2999-01-01T00:00:00Z")
    monkeypatch.setattr(system_doc, "lease", lambda directory: None)
    with pytest.raises(system_doc.LeaseHeld, match="could not take the build lease"):
        system_doc.acquire(tmp_path)
    assert json.loads((tmp_path / system_doc.LEASE).read_text())["owner"] == "other"


def test_an_expired_lease_renewed_by_its_holder_during_a_takeover_is_kept(
    tmp_path, monkeypatch
):
    _write_lease(tmp_path, owner="other", token="t", expires="2000-01-01T00:00:00Z")
    lapsed = system_doc.lease(tmp_path)
    renewed = {**lapsed, "expires": "2999-01-01T00:00:00Z"}
    reads = iter([lapsed, renewed] * 5)
    monkeypatch.setattr(system_doc, "lease", lambda directory: next(reads))
    with pytest.raises(system_doc.LeaseHeld, match="could not take the build lease"):
        system_doc.acquire(tmp_path)
    assert (tmp_path / system_doc.LEASE).exists()


def test_clearing_a_lease_that_is_already_gone_succeeds(tmp_path):
    assert system_doc._clear_expired(tmp_path, {"token": "t"}) is True


def test_a_live_guard_is_waited_for_until_the_deadline(tmp_path, monkeypatch):
    (tmp_path / f"{system_doc.LEASE}.guard").mkdir()
    clock = mock.Mock(wraps=time)
    clock.monotonic.side_effect = [0.0, 1.0, 1000.0]
    monkeypatch.setattr(system_doc, "time", clock)
    with (
        pytest.raises(system_doc.LeaseHeld, match="is held; try again"),
        system_doc._guard(tmp_path),
    ):
        pass
    clock.sleep.assert_called_once_with(0.05)
    assert os.path.isdir(tmp_path / f"{system_doc.LEASE}.guard")
