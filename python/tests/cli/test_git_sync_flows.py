"""The git-sync flows of ``hops session push``: repository state, commit and push, keys, tokens and consent."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from unittest import mock

import pytest
from hopsworks.cli import git_sync, output
from hopsworks.core import dataset_api

from tests.cli.helpers import completed, set_outcome


def _state(url="git@github.com:org/repo.git", root="/tmp/repo"):
    return {
        "root": root,
        "remotes": {"origin": url},
        "remote": "origin",
        "url": url,
        "branch": "main",
        "head": "deadbeef",
    }


@pytest.fixture
def datasets():
    return mock.Mock(spec=dataset_api.DatasetApi)


# region subprocess wrappers


def test_git_that_cannot_start_reads_as_a_failure(monkeypatch):
    monkeypatch.setattr(
        git_sync.subprocess, "run", mock.Mock(side_effect=FileNotFoundError("git"))
    )
    assert git_sync._git(["status"]) == (1, "")


@pytest.mark.skipif(os.name == "nt", reason="Windows has no POSIX file modes")
def test_generate_key_creates_a_private_ssh_dir(tmp_path, monkeypatch):
    key = tmp_path / ".ssh" / "new_key"

    def keygen(args, **kwargs):
        Path(args[-1]).write_text("private")
        return completed()

    monkeypatch.setattr(git_sync.subprocess, "run", keygen)
    assert git_sync._generate_key(key) is True
    assert oct(key.parent.stat().st_mode & 0o777) == "0o700"


@pytest.mark.parametrize(
    "outcome",
    [OSError("no ssh-keygen"), completed(returncode=1)],
    ids=["no-ssh-keygen", "failed"],
)
def test_generate_key_fails_without_a_key(tmp_path, monkeypatch, outcome):
    run = mock.Mock()
    set_outcome(run, outcome)
    monkeypatch.setattr(git_sync.subprocess, "run", run)
    assert git_sync._generate_key(tmp_path / ".ssh" / "new_key") is False


@pytest.mark.parametrize(
    ("gh", "replies", "expected", "warning"),
    [
        (None, [], None, ""),
        ("/bin/gh", [completed(returncode=1)], None, ""),
        (
            "/bin/gh",
            [completed(), completed(returncode=1, stderr="key exists")],
            False,
            "key exists",
        ),
        ("/bin/gh", [completed(), completed()], True, ""),
        ("/bin/gh", [subprocess.TimeoutExpired("gh", 20)], None, ""),
    ],
    ids=["no-gh", "not-logged-in", "refused", "added", "timed-out"],
)
def test_gh_add_key_outcomes(monkeypatch, capsys, gh, replies, expected, warning):
    monkeypatch.setattr(git_sync.shutil, "which", lambda name: gh)
    monkeypatch.setattr(git_sync.subprocess, "run", mock.Mock(side_effect=replies))
    assert git_sync._gh_add_key(Path("/k.pub")) is expected
    assert warning in capsys.readouterr().err


@pytest.mark.parametrize(
    ("outcome", "public_key", "passphrase_free"),
    [
        (completed(stdout="ssh-ed25519 AAAA me\n"), "ssh-ed25519 AAAA me", True),
        (completed(returncode=1), None, False),
        (OSError(), None, False),
    ],
    ids=["readable", "failed", "no-ssh-keygen"],
)
def test_public_key_and_passphrase_checks(
    monkeypatch, outcome, public_key, passphrase_free
):
    run = mock.Mock()
    set_outcome(run, outcome)
    monkeypatch.setattr(git_sync.subprocess, "run", run)
    assert git_sync._public_key_line(Path("/k")) == public_key
    assert git_sync._key_passphrase_free(Path("/k")) is passphrase_free


def test_default_key_is_the_first_existing_identity_file(tmp_path, monkeypatch):
    present = tmp_path / "id_ed25519"
    present.write_text("k")
    lines = f"user git\nidentityfile {tmp_path}/absent\nidentityfile {present}\n"
    monkeypatch.setattr(
        git_sync.subprocess, "run", mock.Mock(return_value=completed(stdout=lines))
    )
    assert git_sync._default_key("github.com") == present


@pytest.mark.parametrize(
    "outcome",
    [completed(stdout="user git\n"), OSError()],
    ids=["no-identity-file", "no-ssh"],
)
def test_default_key_falls_back_to_id_rsa(tmp_path, monkeypatch, outcome):
    run = mock.Mock()
    set_outcome(run, outcome)
    monkeypatch.setattr(git_sync.Path, "home", classmethod(lambda cls: tmp_path))
    monkeypatch.setattr(git_sync.subprocess, "run", run)
    assert git_sync._default_key("github.com") == tmp_path / ".ssh" / "id_rsa"


# endregion

# region repository state


def _fake_git(monkeypatch, cwd, replies):
    monkeypatch.chdir(cwd)
    base = {
        ("rev-parse", "--is-inside-work-tree"): (0, "true"),
        ("rev-parse", "--show-toplevel"): (0, str(cwd)),
        ("rev-parse", "--abbrev-ref", "HEAD"): (0, "main"),
        ("config", "branch.main.remote"): (1, ""),
        ("remote", "get-url", "origin"): (0, "git@github.com:org/repo.git"),
        ("remote",): (0, "origin"),
        ("rev-parse", "HEAD"): (0, "deadbeef"),
    }
    base.update(replies)
    monkeypatch.setattr(git_sync, "_git", lambda args, cwd=None: base[tuple(args)])


def test_detached_head_is_not_synced(tmp_path, monkeypatch, capsys):
    _fake_git(
        monkeypatch, tmp_path, {("rev-parse", "--abbrev-ref", "HEAD"): (0, "HEAD")}
    )
    assert git_sync._repo_state() is None
    assert "detached HEAD" in capsys.readouterr().err


def test_a_branch_without_a_remote_is_not_synced(tmp_path, monkeypatch, capsys):
    _fake_git(monkeypatch, tmp_path, {("remote", "get-url", "origin"): (2, "")})
    assert git_sync._repo_state() is None
    assert "branch main has no remote" in capsys.readouterr().err


def test_the_branch_remote_is_used_and_unreadable_remotes_are_left_out(
    tmp_path, monkeypatch
):
    _fake_git(
        monkeypatch,
        tmp_path,
        {
            ("config", "branch.main.remote"): (0, "fork"),
            ("remote", "get-url", "fork"): (0, "git@github.com:me/repo.git"),
            ("remote",): (0, "fork\nbroken"),
            ("remote", "get-url", "broken"): (2, ""),
        },
    )
    state = git_sync._repo_state()
    assert state["remote"] == "fork"
    assert state["remotes"] == {"fork": "git@github.com:me/repo.git"}


def test_outside_a_repository_json_output_stays_clean(tmp_path, monkeypatch, capsys):
    _fake_git(
        monkeypatch, tmp_path, {("rev-parse", "--is-inside-work-tree"): (128, "")}
    )
    monkeypatch.setattr(output, "JSON_MODE", True)
    assert git_sync._repo_state() is None
    assert capsys.readouterr().out == ""


# endregion

# region commit and push


def _git_in(path, *args):
    return subprocess.run(
        ["git", *args], cwd=path, check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture
def clone(tmp_path):
    """A clone with one pushed commit, a tracked file and its bare origin."""
    origin = tmp_path / "origin.git"
    subprocess.run(
        ["git", "init", "-q", "--bare", "-b", "main", str(origin)],
        check=True,
        capture_output=True,
    )
    work = tmp_path / "work"
    work.mkdir()
    _git_in(work, "init", "-q", "-b", "main")
    _git_in(work, "config", "user.email", "t@example.com")
    _git_in(work, "config", "user.name", "t")
    _git_in(work, "remote", "add", "origin", str(origin))
    (work / "tracked.txt").write_text("v1\n")
    _git_in(work, "add", "tracked.txt")
    _git_in(work, "commit", "-q", "-m", "init")
    _git_in(work, "push", "-q", "origin", "main")
    return work


def _answers(monkeypatch, confirms, prompts=()):
    monkeypatch.setattr(
        git_sync.click, "confirm", mock.Mock(side_effect=list(confirms))
    )
    monkeypatch.setattr(git_sync.click, "prompt", mock.Mock(side_effect=list(prompts)))


def test_a_clean_pushed_tree_passes(clone):
    assert git_sync._ensure_clean_and_pushed(_state(root=str(clone)), False) is True


@pytest.mark.parametrize("interactive", [False, True])
def test_dirty_work_is_not_synced_without_consent(
    clone, monkeypatch, capsys, interactive
):
    (clone / "tracked.txt").write_text("v2\n")
    _answers(monkeypatch, [False])
    assert (
        git_sync._ensure_clean_and_pushed(_state(root=str(clone)), interactive) is False
    )
    assert "git sync skipped" in capsys.readouterr().err


@pytest.mark.parametrize("untracked", [False, True])
def test_tracked_changes_are_committed_and_pushed_and_untracked_stay(
    clone, monkeypatch, capsys, untracked
):
    (clone / "tracked.txt").write_text("v2\n")
    if untracked:
        (clone / ".env").write_text("SECRET=1\n")
    _answers(monkeypatch, [True, True], ["sync it"])
    state = _state(root=str(clone))
    assert git_sync._ensure_clean_and_pushed(state, True) is True
    assert state["head"] == _git_in(clone, "rev-parse", "origin/main")
    assert _git_in(clone, "log", "-1", "--format=%s") == "sync it"
    assert ("?? .env" in _git_in(clone, "status", "--porcelain")) is untracked
    assert ("Unstaged changes remain local" in capsys.readouterr().err) is untracked


def test_declining_to_stage_pushes_only_the_committed_work(clone, monkeypatch, capsys):
    (clone / "tracked.txt").write_text("v2\n")
    _answers(monkeypatch, [True, False])
    state = _state(root=str(clone))
    assert git_sync._ensure_clean_and_pushed(state, True) is True
    assert _git_in(clone, "log", "-1", "--format=%s") == "init"
    assert "M tracked.txt" in capsys.readouterr().err


def test_a_failed_commit_skips_the_sync(clone, monkeypatch, capsys):
    hook = clone / ".git" / "hooks" / "pre-commit"
    hook.write_text("#!/bin/sh\nexit 1\n")
    hook.chmod(0o755)
    (clone / "tracked.txt").write_text("v2\n")
    _git_in(clone, "add", "tracked.txt")
    _answers(monkeypatch, [True], ["msg"])
    assert git_sync._ensure_clean_and_pushed(_state(root=str(clone)), True) is False
    assert "git commit failed" in capsys.readouterr().err


def test_a_failed_push_skips_the_sync(clone, monkeypatch, capsys):
    _git_in(clone, "commit", "-q", "--allow-empty", "-m", "local")
    _git_in(clone, "remote", "set-url", "--push", "origin", str(clone / "missing.git"))
    _answers(monkeypatch, [True])
    assert git_sync._ensure_clean_and_pushed(_state(root=str(clone)), True) is False
    assert "git push failed" in capsys.readouterr().err


# endregion

# region preferences and staged keys


def test_prefs_from_an_unreadable_file_are_empty(tmp_home):
    git_sync.config.CONFIG_PATH.write_text("not toml [")
    assert git_sync._prefs() == {}


def test_saved_prefs_merge_into_the_gitsync_table(tmp_home):
    git_sync._save_prefs(answer="always", key_file=None)
    git_sync._save_prefs(method="ssh")
    assert git_sync._prefs() == {"answer": "always", "method": "ssh"}
    if os.name != "nt":  # Windows has no POSIX file modes.
        assert oct(git_sync.config.CONFIG_PATH.stat().st_mode & 0o777) == "0o600"


def test_saving_a_pref_replaces_an_unreadable_file(tmp_home):
    git_sync.config.CONFIG_PATH.write_text("not toml [")
    git_sync._save_prefs(answer="never")
    assert git_sync._prefs() == {"answer": "never"}


def test_a_pref_that_cannot_be_saved_is_reported(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(git_sync.config, "CONFIG_PATH", tmp_path / "absent" / "h.toml")
    git_sync._save_prefs(answer="always")
    assert "Could not persist the git-sync preference" in capsys.readouterr().err


def test_a_pref_is_reported_while_another_hops_command_holds_the_config(
    tmp_home, monkeypatch, capsys
):
    import contextlib

    import click

    @contextlib.contextmanager
    def held():
        raise click.ClickException("held by another hops command")
        yield

    monkeypatch.setattr(git_sync.config, "_locked", held)
    git_sync._save_prefs(answer="always")
    assert "held by another hops command" in capsys.readouterr().err


def test_staged_keys_of_an_unreadable_home_are_none(datasets):
    datasets.list.side_effect = RuntimeError("no home")
    assert git_sync.staged_keys(datasets, "Users/lex") == []


def test_a_key_that_cannot_be_removed_is_reported_and_the_rest_go(datasets, capsys):
    datasets.remove.side_effect = [RuntimeError("busy"), None]
    assert git_sync.unstage_keys(datasets, "Users/lex", ["a", "b"]) == ["b"]
    assert "Could not remove Users/lex/.ssh/a (busy)" in capsys.readouterr().err


def test_a_different_key_staged_under_the_same_name_is_kept(
    tmp_path, monkeypatch, datasets, capsys
):
    monkeypatch.setattr(git_sync, "_public_key_line", lambda k: "ssh-ed25519 LOCAL me")
    datasets.list.return_value = ["Users/lex/.ssh/id_ed25519"]
    datasets.download.side_effect = lambda remote, local_path, overwrite: Path(
        local_path
    ).write_text("ssh-ed25519 OTHER someone\n")
    assert git_sync._stage_key(datasets, "Users/lex", tmp_path / "id_ed25519") == (
        "id_ed25519"
    )
    datasets.upload.assert_not_called()
    assert "A different key named id_ed25519" in capsys.readouterr().err


def test_a_key_without_a_public_half_is_staged_alone(tmp_path, monkeypatch, datasets):
    monkeypatch.setattr(git_sync, "_public_key_line", lambda k: None)
    datasets.list.side_effect = RuntimeError("no .ssh yet")
    datasets.mkdir.side_effect = RuntimeError("exists")
    key = tmp_path / "id_ed25519"
    assert git_sync._stage_key(datasets, "Users/lex", key) == "id_ed25519"
    datasets.upload.assert_called_once_with(
        local_path=str(key), upload_path="Users/lex/.ssh", overwrite=False
    )


def test_a_key_that_cannot_be_uploaded_skips_the_sync(
    tmp_path, monkeypatch, datasets, capsys
):
    monkeypatch.setattr(git_sync, "_public_key_line", lambda k: None)
    datasets.list.return_value = []
    datasets.upload.side_effect = RuntimeError("quota")
    assert git_sync._stage_key(datasets, "Users/lex", tmp_path / "k") is None
    assert "Could not stage the SSH key (quota)" in capsys.readouterr().err


# endregion

# region provider tokens and the method


@pytest.fixture
def providers(monkeypatch):
    git = mock.Mock()
    git.provider_for_host.return_value = None
    git.canonical_provider.side_effect = lambda name: {"gitlab": "GitLab"}.get(
        name.lower(), name
    )
    git.find_provider.return_value = None
    for name in ("provider_for_host", "canonical_provider", "find_provider"):
        monkeypatch.setattr(git_sync.git_cmd, name, getattr(git, name))
    monkeypatch.setattr(git_sync.git_cmd, "register_provider", git.register_provider)
    return git


def test_an_unknown_host_without_a_terminal_has_no_token(providers):
    assert git_sync._ensure_token("git.example", False) is False


def test_an_unknown_host_asks_for_its_provider_and_registers_a_token(
    providers, monkeypatch
):
    prompt = mock.Mock(side_effect=["gitlab", "jim", "glpat"])
    monkeypatch.setattr(git_sync.click, "prompt", prompt)
    monkeypatch.setattr(git_sync.click, "confirm", lambda *a, **k: True)
    assert git_sync._ensure_token("gitlab.example", True) is True
    assert prompt.call_args_list[0].kwargs["default"] == "GitLab"
    providers.register_provider.assert_called_once_with(
        "GitLab", "jim", "glpat", "gitlab.example"
    )


def test_unreadable_providers_skip_the_sync(providers, capsys):
    providers.provider_for_host.return_value = "GitHub"
    providers.find_provider.side_effect = RuntimeError("403")
    assert git_sync._ensure_token("github.com", True) is False
    assert "Could not read your Git providers (403)" in capsys.readouterr().err


def test_declining_to_register_a_token_skips_the_sync(providers, monkeypatch):
    providers.provider_for_host.return_value = "GitHub"
    monkeypatch.setattr(git_sync.click, "confirm", lambda *a, **k: False)
    assert git_sync._ensure_token("github.com", True) is False
    providers.register_provider.assert_not_called()


def test_a_token_that_cannot_be_registered_skips_the_sync(
    providers, monkeypatch, capsys
):
    providers.provider_for_host.return_value = "GitHub"
    providers.register_provider.side_effect = RuntimeError("bad token")
    monkeypatch.setattr(git_sync.click, "confirm", lambda *a, **k: True)
    monkeypatch.setattr(git_sync.click, "prompt", mock.Mock(side_effect=["jim", "x"]))
    assert git_sync._ensure_token("github.com", True) is False
    assert "Could not register the token (bad token)" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("prefs", "interactive", "expected"),
    [({"method": "token"}, True, "token"), ({}, False, "ssh")],
)
def test_the_method_without_asking(providers, prefs, interactive, expected):
    assert git_sync._choose_method("github.com", False, prefs, interactive) == expected


def test_without_key_generation_the_menu_offers_a_token_and_remembers_it(
    providers, monkeypatch, capsys
):
    monkeypatch.setattr(git_sync, "_can_generate_key", lambda: False)
    prompt = mock.Mock(return_value="3")
    monkeypatch.setattr(git_sync.click, "prompt", prompt)
    save = mock.Mock()
    monkeypatch.setattr(git_sync, "_save_prefs", save)
    assert git_sync._choose_method("github.com", False, {}, True) == "token"
    assert list(prompt.call_args.kwargs["type"].choices) == ["1", "3"]
    assert "[2] (unavailable here" in capsys.readouterr().err
    save.assert_called_once_with(method="token")


# endregion

# region consent and the whole flow


@pytest.fixture
def flow(monkeypatch, tmp_path):
    """An SSH-remote repository, a terminal, and every gate passing unless a test says otherwise."""
    monkeypatch.setattr(git_sync, "_repo_state", lambda: _state())
    monkeypatch.setattr(git_sync.sys.stdin, "isatty", lambda: True)
    monkeypatch.setattr(git_sync.Path, "home", classmethod(lambda cls: tmp_path))
    gates = mock.Mock()
    gates._prefs.return_value = {"answer": "always"}
    gates._ensure_token.return_value = True
    gates._ensure_clean_and_pushed.return_value = True
    gates._key_passphrase_free.return_value = True
    gates._stage_key.side_effect = lambda ds, root, key: key.name
    for name in (
        "_prefs",
        "_save_prefs",
        "_ensure_token",
        "_ensure_clean_and_pushed",
        "_key_passphrase_free",
        "_stage_key",
        "_generate_key",
        "_gh_add_key",
    ):
        monkeypatch.setattr(git_sync, name, getattr(gates, name))
    return gates


@pytest.mark.parametrize(("choice", "saved"), [("e", "never"), ("n", None)])
def test_declined_consent_syncs_nothing(flow, monkeypatch, choice, saved):
    flow._prefs.return_value = {}
    monkeypatch.setattr(git_sync.click, "prompt", lambda *a, **k: choice)
    assert git_sync.maybe_collect(None, "Users/lex") is None
    if saved:
        flow._save_prefs.assert_called_once_with(answer=saved)
    else:
        flow._save_prefs.assert_not_called()


def test_consent_for_this_time_only_is_not_remembered(flow, monkeypatch):
    flow._prefs.return_value = {"method": "token"}
    monkeypatch.setattr(git_sync.click, "prompt", lambda *a, **k: "y")
    assert git_sync.maybe_collect(None, "Users/lex")["auth"] == "token"
    flow._save_prefs.assert_not_called()


def test_no_method_syncs_nothing(flow, monkeypatch):
    monkeypatch.setattr(git_sync, "_choose_method", lambda *args: None)
    assert git_sync.maybe_collect(None, "Users/lex") is None


@pytest.mark.parametrize("gate", ["_ensure_token", "_ensure_clean_and_pushed"])
def test_a_token_flow_gate_that_fails_syncs_nothing(flow, gate):
    flow._prefs.return_value = {"answer": "always", "method": "token"}
    getattr(flow, gate).return_value = False
    assert git_sync.maybe_collect(None, "Users/lex") is None


def test_an_existing_hopsworks_key_is_reused(flow, monkeypatch, tmp_path, capsys):
    key = tmp_path / ".ssh" / git_sync._NEW_KEY_NAME
    key.parent.mkdir()
    key.write_text("private")
    key.with_suffix(".pub").write_text("ssh-ed25519 AAAA hopsworks-teleport\n")
    monkeypatch.setattr(git_sync, "_choose_method", lambda *args: "ssh-new")
    flow._gh_add_key.return_value = None
    got = git_sync.maybe_collect(None, "Users/lex")
    assert got["key_name"] == git_sync._NEW_KEY_NAME
    flow._generate_key.assert_not_called()
    err = capsys.readouterr().err
    assert "Reusing the Hopsworks key" in err
    assert "https://github.com/settings/keys" in err
    assert "ssh-ed25519 AAAA hopsworks-teleport" in err


def test_a_failed_key_generation_syncs_nothing(flow, monkeypatch, capsys):
    monkeypatch.setattr(git_sync, "_choose_method", lambda *args: "ssh-new")
    flow._generate_key.return_value = False
    assert git_sync.maybe_collect(None, "Users/lex") is None
    assert "ssh-keygen failed" in capsys.readouterr().err


def test_a_refused_gh_registration_still_syncs(flow, monkeypatch, tmp_path):
    monkeypatch.setattr(git_sync, "_choose_method", lambda *args: "ssh-new")
    flow._generate_key.side_effect = lambda key: key.write_text("k") or True
    (tmp_path / ".ssh").mkdir()
    flow._gh_add_key.return_value = False
    assert git_sync.maybe_collect(None, "Users/lex")["auth"] == "ssh"


def test_the_key_to_stage_is_asked_for_in_a_terminal(flow, monkeypatch, tmp_path):
    chosen = tmp_path / "deploy_key"
    chosen.write_text("k")
    monkeypatch.setattr(git_sync, "_choose_method", lambda *args: "ssh")
    monkeypatch.setattr(git_sync, "_default_key", lambda host: tmp_path / "id_rsa")
    prompt = mock.Mock(return_value=str(chosen))
    monkeypatch.setattr(git_sync.click, "prompt", prompt)
    assert git_sync.maybe_collect(None, "Users/lex")["key_name"] == "deploy_key"
    assert prompt.call_args.kwargs["default"] == str(tmp_path / "id_rsa")


def test_a_key_that_cannot_be_staged_syncs_nothing(flow, monkeypatch, tmp_path):
    key = tmp_path / "id_rsa"
    key.write_text("k")
    flow._prefs.return_value = {
        "answer": "always",
        "method": "ssh",
        "key_file": str(key),
    }
    monkeypatch.setattr(git_sync.sys.stdin, "isatty", lambda: False)
    flow._stage_key.side_effect = None
    flow._stage_key.return_value = None
    assert git_sync.maybe_collect(None, "Users/lex") is None


# endregion
