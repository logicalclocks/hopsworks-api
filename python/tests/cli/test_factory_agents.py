"""A factory system built by Claude Code or GitHub Copilot, and the GitHub host it pushes to."""

from __future__ import annotations

import json
import shlex
import subprocess

import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli import agents, factory_spec, system_doc, teardown
from hopsworks.cli.commands import git as git_cmd
from hopsworks.cli.main import cli

from tests.cli.test_build import _doc, _example, _run, quiet  # noqa: F401


def _windows(monkeypatch):
    """The tmux windows the build opens, with every agent installed."""
    windows = []
    real_run = subprocess.run
    monkeypatch.setenv("TMUX", "/tmp/tmux-1/default,1,0")
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(
        agents.subprocess,
        "run",
        lambda cmd, **kw: (
            windows.append(cmd) if cmd[0] == "tmux" else real_run(cmd, **kw)
        ),
    )
    return windows


def test_a_new_system_records_its_agent(tmp_path, monkeypatch, quiet):  # noqa: F811
    done = _example(tmp_path, monkeypatch, ["1"], "churn-example")
    assert done.exit_code == 0, done.output
    assert _doc(tmp_path / "churn-example")["system"]["agent"] == "claude"
    copilot = _run(
        tmp_path,
        monkeypatch,
        ["1"],
        "--agent",
        "copilot",
        "--answers",
        _answers(tmp_path, "recs-example"),
    )
    assert copilot.exit_code == 0, copilot.output
    assert _doc(tmp_path / "recs-example")["system"]["agent"] == "copilot"


def _answers(tmp_path, name):
    from tests.cli.test_build import _answers as answers

    return answers(tmp_path, slug=name, example=name)


def test_a_system_is_resumed_with_its_own_agent(
    tmp_path,
    monkeypatch,
    quiet,  # noqa: F811
    agents_started,
):
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    target = tmp_path / "churn-example"
    agents.record(target, "copilot")
    windows = _windows(monkeypatch)
    done = CliRunner().invoke(cli, ["factory", "run", "ml-test", "churn-example"])
    assert done.exit_code == 0, done.output
    [window] = windows
    lease = system_doc.lease(target)
    line = shlex.split(window[-1])
    assert line == [
        "env",
        f"{system_doc.TOKEN_ENV}={lease['token']}",
        "/usr/bin/hops",
        "factory",
        "launch",
        "--dir",
        str(target),
        "--",
        "/hops-build churn-example",
    ]
    # The window's launch opens the system's own agent under the lease it was handed.
    monkeypatch.setenv(system_doc.TOKEN_ENV, lease["token"])
    launched = CliRunner().invoke(cli, line[3:])
    monkeypatch.chdir(tmp_path)
    assert launched.exit_code == 0, launched.output
    [(argv, env, _)] = agents_started
    assert argv == [
        "copilot",
        "--allow-all",
        "--no-auto-update",
        "-i",
        "/hops-build churn-example",
    ]
    assert env["COPILOT_ALLOW_ALL"] == "true"
    assert env[system_doc.TOKEN_ENV] == lease["token"]


def test_a_legacy_system_refuses_another_agent(tmp_path, monkeypatch, quiet):  # noqa: F811
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    target = tmp_path / "churn-example"
    doc = _doc(target)
    del doc["system"]["agent"]
    (target / "system.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    done = CliRunner().invoke(
        cli, ["factory", "run", "ml-test", "churn-example", "--agent", "copilot"]
    )
    assert done.exit_code != 0
    assert "built with Claude Code" in done.output


def test_here_runs_the_agent_in_this_process(
    tmp_path,
    monkeypatch,
    quiet,  # noqa: F811
    agents_started,
):
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    windows = _windows(monkeypatch)
    done = CliRunner().invoke(
        cli, ["factory", "run", "ml-test", "churn-example", "--here"]
    )
    monkeypatch.chdir(tmp_path)
    assert done.exit_code == 0, done.output
    assert windows == []
    [(argv, env, held)] = agents_started
    assert argv == ["claude", "/hops-build churn-example"]
    assert env[system_doc.TOKEN_ENV] == held["token"]
    # Given back when the agent exits.
    assert system_doc.lease(tmp_path / "churn-example") is None


def test_a_change_waits_for_the_lease_before_writing(tmp_path, monkeypatch, quiet):  # noqa: F811
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    target = tmp_path / "churn-example"
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    system_doc.acquire(target)
    before = (target / "system.yaml").read_text(encoding="utf-8")
    answers = tmp_path / "change.json"
    answers.write_text("{}", encoding="utf-8")
    done = CliRunner().invoke(
        cli,
        [
            "factory",
            "run",
            "ml-test",
            "churn-example",
            "--change",
            "retrain",
            "--answers",
            str(answers),
            "--here",
        ],
    )
    assert done.exit_code == 4, done.output
    assert "is being built by" in done.output
    assert (target / "system.yaml").read_text(encoding="utf-8") == before


def _system(tmp_path, agent):
    target = tmp_path / "churn"
    target.mkdir()
    (target / "system.yaml").write_text(
        yaml.safe_dump(
            {"schema_version": 1, "system": {"slug": "churn", "agent": agent}}
        ),
        encoding="utf-8",
    )
    return target


def _launch(monkeypatch, *args):
    """`hops factory launch ARGS`; the agents it starts are in the `agents_started` fixture."""
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    return CliRunner().invoke(cli, ["factory", "launch", *args])


def test_launch_opens_the_systems_agent_on_the_prompt(
    tmp_path, monkeypatch, agents_started
):
    target = _system(tmp_path, "copilot")
    prompt = tmp_path / "prompt.md"
    prompt.write_text("Why did the training job fail?\n", encoding="utf-8")
    done = _launch(monkeypatch, "--dir", str(target), "--prompt-file", str(prompt))
    monkeypatch.chdir(tmp_path)
    assert done.exit_code == 0, done.output
    [(argv, env, held)] = agents_started
    assert argv == [
        "copilot",
        "--allow-all",
        "--no-auto-update",
        "-i",
        "Why did the training job fail?",
    ]
    assert env[system_doc.TOKEN_ENV] == held["token"]
    assert system_doc.lease(target) is None


def test_launch_refuses_another_agent_for_a_system(
    tmp_path, monkeypatch, agents_started
):
    target = _system(tmp_path, "copilot")
    done = _launch(
        monkeypatch, "--dir", str(target), "--agent", "claude", "--", "/hops-build"
    )
    assert done.exit_code != 0
    assert agents_started == []
    assert system_doc.lease(target) is None


def test_launch_outside_a_system_takes_no_lease(tmp_path, monkeypatch, agents_started):
    done = _launch(
        monkeypatch,
        "--dir",
        str(tmp_path),
        "--agent",
        "copilot",
        "--",
        "look",
        "around",
    )
    monkeypatch.chdir(tmp_path)
    assert done.exit_code == 0, done.output
    [(argv, env, _)] = agents_started
    assert argv == ["copilot", "--allow-all", "--no-auto-update", "-i", "look around"]
    assert system_doc.TOKEN_ENV not in env


@pytest.mark.parametrize(
    ("url", "provider"),
    [
        ("https://github.com/acme/churn.git", "github"),
        ("https://octo.ghe.com/acme/churn.git", "github"),
        ("git@octo.ghe.com:acme/churn.git", "github"),
        ("https://github.mycorp.example/acme/churn.git", "github"),
        ("https://octo.ghe.com.evil.io/acme/churn.git", "git"),
        ("https://gitlab.com/acme/churn.git", "gitlab"),
    ],
)
def test_repo_provider(url, provider, monkeypatch):
    monkeypatch.delenv("GH_HOST", raising=False)
    assert factory_spec.repo_provider(url) == provider


@pytest.mark.parametrize(
    ("url", "credential"),
    [
        ("https://me@github.com/acme/churn.git", True),
        ("https://me@octo.ghe.com/acme/churn.git", True),
        ("https://me@bitbucket.org/acme/churn.git", False),
        ("https://x-access-token:t@gitlab.com/acme/churn.git", True),
        ("https://octo.ghe.com/acme/churn.git", False),
    ],
)
def test_has_credential(url, credential, monkeypatch):
    monkeypatch.delenv("GH_HOST", raising=False)
    assert factory_spec.has_credential(url) is credential


def test_teardown_reads_the_body_and_keeps_tokens_to_their_host(monkeypatch):
    seen = []

    def gh(args, **kw):
        seen.append(kw["env"])
        return subprocess.CompletedProcess(
            args, 0, 'HTTP/2.0 200 OK\nContent-Type: application/json\n\n{"id": 7}', ""
        )

    monkeypatch.setenv("GH_HOST", "octo.ghe.com")
    monkeypatch.setenv("GH_TOKEN", "tenant-token")
    monkeypatch.setattr(teardown.shutil, "which", lambda name: "/usr/bin/gh")
    monkeypatch.setattr(teardown.subprocess, "run", gh)
    assert teardown._github("octo.ghe.com", "GET", "repos/a/b") == (200, {"id": 7})
    assert seen[-1]["GH_TOKEN"] == "tenant-token"
    assert teardown._github("github.com", "GET", "repos/a/b") == (200, {"id": 7})
    assert "GH_TOKEN" not in seen[-1]


def test_a_new_github_registration_defaults_to_the_cluster_host(monkeypatch):
    monkeypatch.setenv("GH_HOST", "octo.ghe.com")
    assert git_cmd.cluster_host("GitHub") == "octo.ghe.com"
    assert git_cmd.cluster_host("GitLab") == "gitlab.com"
    assert git_cmd.provider_for_host("octo.ghe.com") == "GitHub"
    assert git_cmd.default_host("GitHub") == "github.com"


def test_github_token_prints_the_token_for_the_cluster_host(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setenv("GH_HOST", "octo.ghe.com")
    (tmp_path / ".git-credentials").write_text(
        "https://me:public@github.com\nhttps://me:tenant@octo.ghe.com\n",
        encoding="utf-8",
        newline="\n",
    )
    done = CliRunner().invoke(cli, ["factory", "github-token"])
    assert done.exit_code == 0, done.output
    assert done.output.strip() == "tenant"
    monkeypatch.setenv("GH_HOST", "other.ghe.com")
    assert CliRunner().invoke(cli, ["factory", "github-token"]).exit_code == 1


def test_github_token_in_a_terminal_follows_the_account(tmp_path, monkeypatch):
    from hopsworks.cli import github_host

    home, mount = tmp_path / "home", tmp_path / "mount"
    home.mkdir()
    mount.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(home / ".gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.delenv("GH_HOST", raising=False)
    monkeypatch.setattr(github_host, "MOUNT", mount)
    monkeypatch.setattr(github_host, "gh_login", lambda name: False)
    monkeypatch.chdir(home)
    # The Terminal started with account A; the user has since switched the provider to B.
    (home / ".git-credentials").write_text(
        "https://a:token-a@github.com\n", encoding="utf-8", newline="\n"
    )
    (mount / "github").write_text("https://b:token-b@github.com", "utf-8")
    done = CliRunner().invoke(cli, ["factory", "github-token"])
    assert done.exit_code == 0, done.output
    assert done.output.strip() == "token-b"
    # git over HTTPS pushes as B too.
    assert (home / ".git-credentials").read_text("utf-8") == (
        "https://b:token-b@github.com\n"
    )
    # The provider is removed: neither gh nor git keeps A or B.
    (mount / "github").write_text("", "utf-8")
    done = CliRunner().invoke(cli, ["factory", "github-token"])
    assert done.exit_code == 1
    assert done.output == ""
    assert github_host.credential_for("github.com") is None


def _terminal(tmp_path, monkeypatch, mounted):
    """A Terminal's home and git credentials mount, with `mounted` as the account's GitHub credential."""
    from hopsworks.cli import github_host

    home, mount = tmp_path / "home", tmp_path / "mount"
    home.mkdir()
    mount.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(home / ".gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.delenv("GH_HOST", raising=False)
    monkeypatch.setattr(github_host, "MOUNT", mount)
    monkeypatch.setattr(github_host, "gh_login", lambda name: False)
    monkeypatch.chdir(home)
    (mount / "github").write_text(mounted, "utf-8")
    return home


def test_github_token_holds_back_another_accounts_token(tmp_path, monkeypatch):
    from hopsworks.cli import github_host

    # GitHub says whose a token is; the user name it is saved under is only a label.
    owners = {"token-a": "octo-a", "token-b": "Octo-B"}
    monkeypatch.setattr(github_host, "token_login", lambda host, token: owners[token])
    # The Factory showed B; the Terminal's mount still has A, as it does until the kubelet syncs.
    home = _terminal(tmp_path, monkeypatch, "https://a:token-a@github.com")
    done = CliRunner().invoke(cli, ["factory", "github-token", "--account", "octo-b"])
    assert done.exit_code == 1
    assert "token-a" not in done.output
    assert "octo-a's, not octo-b's" in done.output
    # Nothing was written for the account the build must not act as.
    assert not (home / ".git-credentials").exists()
    # A provider labeled B whose token is A's is A's all the same.
    (tmp_path / "mount" / "github").write_text(
        "https://octo-b:token-a@github.com", "utf-8"
    )
    done = CliRunner().invoke(cli, ["factory", "github-token", "--account", "octo-b"])
    assert done.exit_code == 1
    assert "octo-a's, not octo-b's" in done.output
    # The mount follows: the same call now answers, whatever the label or the case of the login.
    (tmp_path / "mount" / "github").write_text(
        "https://me@corp.example:token-b@github.com", "utf-8"
    )
    done = CliRunner().invoke(cli, ["factory", "github-token", "--account", "octo-b"])
    assert done.exit_code == 0, done.output
    assert done.output.strip() == "token-b"
    # A host that does not say whose the token is leaves the account unverified.
    monkeypatch.setattr(github_host, "token_login", lambda host, token: None)
    done = CliRunner().invoke(cli, ["factory", "github-token", "--account", "octo-b"])
    assert done.exit_code == 1
    assert "did not say which account" in done.output


def test_github_token_does_not_bring_back_a_token_renewed_during_the_check(
    tmp_path, monkeypatch
):
    from hopsworks.cli import github_host

    home = _terminal(tmp_path, monkeypatch, "https://b:token-old@github.com")

    def renewed_while_asked(host, token):
        (tmp_path / "mount" / "github").write_text(
            "https://b:token-new@github.com", "utf-8"
        )
        return "octo-b"

    monkeypatch.setattr(github_host, "token_login", renewed_while_asked)
    done = CliRunner().invoke(cli, ["factory", "github-token", "--account", "octo-b"])
    assert done.exit_code == 1
    assert "token-old" not in done.output
    assert "token-new" not in done.output
    assert "renewed while it was checked" in done.output
    assert not (home / ".git-credentials").exists()


def test_github_token_checks_the_credential_git_sends_to_the_push_url(
    tmp_path, monkeypatch
):
    from hopsworks.cli import github_host

    home = _terminal(tmp_path, monkeypatch, "https://b:token-b@github.com")
    # A helper for one owner's repositories alone answers as A there.
    other = tmp_path / "other-credentials"
    other.write_text("https://a:token-a@github.com\n", encoding="utf-8", newline="\n")
    key = "credential.https://github.com/acme.helper"
    for args in (
        ["credential.helper", "store"],
        [key, ""],
        ["--add", key, f"store --file {other.as_posix()}"],
    ):
        subprocess.run(["git", "config", "--global", *args], check=True)
    # For the host git answers as the account.
    done = CliRunner().invoke(cli, ["factory", "github-token"])
    assert done.exit_code == 0, done.output
    assert github_host.git_credential("github.com") == ("b", "token-b")
    mine, theirs = (
        "https://github.com/octo-b/hops-x.git",
        "https://github.com/acme/hops-x.git",
    )
    assert github_host.git_credential("github.com", theirs) == ("a", "token-a")
    check = ["factory", "github-token", "--remote", "origin"]
    # No repository here, so no remote to push to.
    done = CliRunner().invoke(cli, check)
    assert done.exit_code == 1
    assert "no remote named origin" in done.output
    subprocess.run(["git", "init", "-q"], check=True)
    subprocess.run(["git", "remote", "add", "origin", mine], check=True)
    done = CliRunner().invoke(cli, check)
    assert done.exit_code == 0, done.output
    assert done.output.strip() == "token-b"

    def push_to(*urls):
        subprocess.run(
            ["git", "config", "--unset-all", "remote.origin.pushurl"], check=False
        )
        for url in urls:
            subprocess.run(
                ["git", "remote", "set-url", "--push", "--add", "origin", url],
                check=True,
            )
        return CliRunner().invoke(cli, check)

    # The fetch URL is the account's, and the push goes where another helper answers.
    done = push_to(theirs)
    assert done.exit_code == 1
    assert "token-b" not in done.output
    assert f"to {theirs} from this directory" in done.output
    # Every push URL is checked, not the first alone.
    assert push_to(mine, theirs).exit_code == 1
    assert push_to(mine, mine.replace("hops-x", "hops-y")).exit_code == 0
    # A user name in the URL selects the credential: the account's own is found, another's is not,
    # and a password in the URL is what git sends. Neither is shown.
    assert push_to("https://b@github.com/octo-b/hops-x.git").exit_code == 0
    done = push_to("https://someone:s3cret@github.com/octo-b/hops-x.git")
    assert done.exit_code == 1
    assert "s3cret" not in done.output
    assert "someone" not in done.output
    assert "to https://github.com/octo-b/hops-x.git from this directory" in done.output
    assert push_to("https://someone@github.com/octo-b/hops-x.git").exit_code == 1
    # Over SSH, or on another host, the token is not what git sends: the push is not approved.
    for url in (
        "git@github.com:octo-b/hops-x.git",
        "ssh://git:s3cret@github.com/octo-b/hops-x.git",
        "https://someone:s3cret@gitlab.com/octo-b/hops-x.git",
    ):
        done = push_to(url)
        assert done.exit_code == 1, url
        assert "cannot be checked" in done.output
        assert "s3cret" not in done.output
        assert "token-b" not in done.output
    # A header git adds itself authenticates the push, whatever the helper answers.
    assert push_to(mine).exit_code == 0
    subprocess.run(
        [
            "git",
            "config",
            "http.https://github.com/.extraheader",
            "AUTHORIZATION: basic s3cret",
        ],
        check=True,
    )
    done = push_to(mine)
    assert done.exit_code == 1
    assert "Authorization header of its own" in done.output
    assert "s3cret" not in done.output
    assert "token-b" not in done.output
    assert home.is_dir()


def test_github_token_is_held_back_when_git_would_push_as_another(
    tmp_path, monkeypatch
):
    from hopsworks.cli import github_host

    _terminal(tmp_path, monkeypatch, "https://b:token-b@github.com")
    # gh has a login of its own, whose helper git keeps: git answers as A.
    other = tmp_path / "other-credentials"
    other.write_text("https://a:token-a@github.com\n", encoding="utf-8", newline="\n")
    subprocess.run(
        [
            "git",
            "config",
            "--global",
            "credential.helper",
            f"store --file {other.as_posix()}",
        ],
        check=True,
    )
    monkeypatch.setattr(github_host, "gh_login", lambda name: True)
    done = CliRunner().invoke(cli, ["factory", "github-token"])
    assert done.exit_code == 1
    assert "token-b" not in done.output
    assert "git does not use the account's credential for github.com (b)" in done.output
    # Without that login the store answers for the host, and the token is given.
    monkeypatch.setattr(github_host, "gh_login", lambda name: False)
    done = CliRunner().invoke(cli, ["factory", "github-token"])
    assert done.exit_code == 0, done.output
    assert done.output.strip() == "token-b"
    assert github_host.git_credential("github.com") == ("b", "token-b")


def test_github_token_outside_a_terminal_writes_nothing(tmp_path, monkeypatch):
    from hopsworks.cli import github_host

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.delenv("GH_HOST", raising=False)
    monkeypatch.setattr(github_host, "MOUNT", tmp_path / "none")
    monkeypatch.setattr(
        github_host, "sync", lambda *a, **k: pytest.fail("wrote outside a Terminal")
    )
    assert CliRunner().invoke(cli, ["factory", "github-token"]).exit_code == 1
    assert not (tmp_path / ".git-credentials").exists()


@pytest.mark.usefixtures("quiet")
def test_a_copilot_system_refuses_a_change_outside_the_lease(tmp_path, monkeypatch):
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    agents.record(tmp_path / "churn-example", "copilot")
    before = (tmp_path / "churn-example" / "system.yaml").read_text(encoding="utf-8")
    answers = tmp_path / "change.json"
    answers.write_text("{}", encoding="utf-8")
    done = CliRunner().invoke(
        cli,
        [
            "factory",
            "run",
            "ml-test",
            "churn-example",
            "--change",
            "retrain",
            "--answers",
            str(answers),
            "--no-launch",
        ],
    )
    assert done.exit_code != 0
    assert "--here" in done.output
    assert (tmp_path / "churn-example" / "system.yaml").read_text(
        encoding="utf-8"
    ) == before


def _draft(tmp_path, monkeypatch, *args, claude_sessions=()):
    """`hops factory draft ARGS` in a draft directory; returns (result, argv, env)."""
    home = tmp_path / "home"
    draft = home / "factory-drafts" / "ml-batch"
    draft.mkdir(parents=True, exist_ok=True)
    (draft / "instructions.md").write_text("Fill in the draft.", encoding="utf-8")
    for session in claude_sessions:
        transcripts = home / ".claude" / "projects" / "p"
        transcripts.mkdir(parents=True, exist_ok=True)
        (transcripts / f"{session}.jsonl").write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    monkeypatch.delenv("COPILOT_HOME", raising=False)
    monkeypatch.chdir(draft)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    ran = []
    monkeypatch.setattr(
        "hopsworks.cli.commands.factory.os.execvpe",
        lambda name, argv, env: ran.append((argv, env)),
    )
    done = CliRunner().invoke(
        cli,
        ["factory", "draft", "--instructions-file", "instructions.md", *args],
    )
    return done, draft, ran


def test_a_new_draft_starts_claude_with_the_kickoff(tmp_path, monkeypatch):
    done, draft, ran = _draft(tmp_path, monkeypatch, "--kickoff", "Summarize.")
    assert done.exit_code == 0, done.output
    [(argv, _)] = ran
    session = (draft / ".claude-session").read_text(encoding="utf-8")
    assert argv == [
        "claude",
        "--session-id",
        session,
        "--append-system-prompt",
        "Fill in the draft.",
        "Summarize.",
    ]
    assert (draft / ".agent").read_text(encoding="utf-8").strip() == "claude"


def test_a_legacy_draft_resumes_its_claude_session(tmp_path, monkeypatch):
    session = "11111111-2222-3333-4444-555555555555"
    home = tmp_path / "home" / "factory-drafts" / "ml-batch"
    home.mkdir(parents=True)
    (home / ".claude-session").write_text(session, encoding="utf-8")
    done, _, ran = _draft(
        tmp_path, monkeypatch, "--", "more", "data", claude_sessions=[session]
    )
    assert done.exit_code == 0, done.output
    [(argv, _)] = ran
    assert argv[:3] == ["claude", "--resume", session]
    assert argv[-1] == "more data"


def test_a_copilot_draft_gets_its_instructions_as_agents_md(tmp_path, monkeypatch):
    done, draft, ran = _draft(
        tmp_path, monkeypatch, "--agent", "copilot", "--kickoff", "Summarize."
    )
    assert done.exit_code == 0, done.output
    [(argv, env)] = ran
    session = (draft / ".copilot-session").read_text(encoding="utf-8")
    assert argv == [
        "copilot",
        "--allow-all",
        "--no-auto-update",
        "--session-id",
        session,
        "-i",
        "Summarize.",
    ]
    assert (draft / "AGENTS.md").read_text(encoding="utf-8") == "Fill in the draft."
    assert env["COPILOT_ALLOW_ALL"] == "true"
    state = tmp_path / "home" / ".copilot" / "session-state" / session
    state.mkdir(parents=True)
    again, _, ran = _draft(tmp_path, monkeypatch)
    assert again.exit_code == 0, again.output
    assert ran[0][0] == [
        "copilot",
        "--allow-all",
        "--no-auto-update",
        f"--resume={session}",
    ]


def test_another_agent_starts_a_new_draft_session(tmp_path, monkeypatch):
    done, draft, _ = _draft(tmp_path, monkeypatch, "--kickoff", "Hi.")
    assert done.exit_code == 0, done.output
    switched, _, ran = _draft(
        tmp_path, monkeypatch, "--agent", "copilot", "--kickoff", "Hi."
    )
    assert switched.exit_code == 0, switched.output
    assert ran[0][0][:4] == [
        "copilot",
        "--allow-all",
        "--no-auto-update",
        "--session-id",
    ]
    assert (draft / ".agent").read_text(encoding="utf-8").strip() == "copilot"


@pytest.mark.parametrize(
    "repo, confirmed",
    [
        ({"create": True}, True),
        ({"create": True, "account": "octo-b"}, True),
        ({"create": False, "url": "https://gitlab.com/acme/churn.git"}, False),
        ({"create": False, "local": True}, False),
    ],
)
def test_a_new_repository_answer_is_the_go_ahead_to_create_it(
    tmp_path,
    monkeypatch,
    quiet,  # noqa: F811
    repo,
    confirmed,
    agents_started,
):
    from hopsworks.cli import session
    from hopsworks_common.core import factory_api

    from tests.cli.test_build import FACTORY

    spec = yaml.safe_load(FACTORY)
    spec["form"]["sections"][0]["fields"].append(
        {"id": "repo", "type": "repository", "label": "Code"}
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
    monkeypatch.setattr(
        factory_api,
        "_get",
        lambda name, version=None: {
            "name": name,
            "version": 1,
            "enabled": True,
            "definition": yaml.safe_dump(spec),
            "spec": spec,
        },
    )
    monkeypatch.setattr(session, "get_project", lambda ctx: None)
    _windows(monkeypatch)
    answers = tmp_path.parent / f"{tmp_path.name}-answers.json"
    answers.write_text(
        json.dumps({"slug": "churn-example", "example": "churn-example", "repo": repo}),
        encoding="utf-8",
    )
    done = CliRunner().invoke(
        cli,
        ["factory", "run", "ml-test", "--answers", str(answers), "--here"],
    )
    monkeypatch.chdir(tmp_path)
    assert done.exit_code == 0, done.output
    [(argv, _, _)] = agents_started
    go_ahead = agents.with_repo_go_ahead(
        "/hops-build churn-example", "churn-example", repo.get("account")
    )
    assert argv == ["claude", go_ahead if confirmed else "/hops-build churn-example"]
    recorded = yaml.safe_load(
        (tmp_path / "churn-example" / "system.yaml").read_text(encoding="utf-8")
    )["system"]["repo"]
    assert recorded.get("account") == (repo.get("account") if confirmed else None)
    if repo.get("account") and confirmed:
        assert "under my GitHub account octo-b," in argv[1]


@pytest.mark.parametrize(
    ("answer", "account"),
    [
        ({"create": True, "account": "octo-b"}, "octo-b"),
        ({"create": True, "account": "me@corp.example"}, "me@corp.example"),
        ({"account": "octo-b"}, "octo-b"),
        # Not a user name: nothing a build could compare, or safely quote.
        ({"create": True, "account": "octo b; rm -rf ~"}, None),
        ({"create": True, "account": 7}, None),
        ({"create": True}, None),
        # Only a repository the build creates has an account to create it under.
        ({"create": False, "local": True, "account": "octo-b"}, None),
        (
            {
                "create": False,
                "url": "https://github.com/acme/churn.git",
                "account": "octo-b",
            },
            None,
        ),
    ],
)
def test_a_new_repository_records_the_account_the_factory_showed(answer, account):
    from hopsworks.cli import factory_spec

    assert factory_spec.repo_record(answer).get("account") == account


def test_a_create_that_finds_the_system_keeps_its_agent(tmp_path, monkeypatch, quiet):  # noqa: F811
    path = _answers(tmp_path, "recs-example")
    first = _run(tmp_path, monkeypatch, ["1"], "--agent", "copilot", "--answers", path)
    assert first.exit_code == 0, first.output
    target = tmp_path / "recs-example"
    # A retry with no --agent resumes it with its own.
    again = _run(tmp_path, monkeypatch, ["1"], "--answers", path)
    assert again.exit_code == 0, again.output
    assert _doc(target)["system"]["agent"] == "copilot"
    other = _run(tmp_path, monkeypatch, ["1"], "--agent", "claude", "--answers", path)
    assert other.exit_code != 0
    assert "built with GitHub Copilot" in other.output
    assert _doc(target)["system"]["agent"] == "copilot"
    # A system recorded before agents could be chosen is Claude Code's.
    doc = _doc(target)
    del doc["system"]["agent"]
    (target / "system.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    legacy = _run(tmp_path, monkeypatch, ["1"], "--agent", "copilot", "--answers", path)
    assert legacy.exit_code != 0
    assert "built with Claude Code" in legacy.output
    assert "agent" not in _doc(target)["system"]


def test_a_resume_with_no_agent_to_start_takes_no_lease(tmp_path, monkeypatch, quiet):  # noqa: F811
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    target = tmp_path / "churn-example"
    agents.record(target, "copilot")
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(
        agents.shutil,
        "which",
        lambda name: None if name == "copilot" else f"/usr/bin/{name}",
    )
    done = CliRunner().invoke(
        cli, ["factory", "run", "ml-test", "churn-example", "--here"]
    )
    # Resumed as --no-launch: it says how to start the agent and holds no lease.
    assert done.exit_code == 0, done.output
    assert "hops factory launch" in done.output
    assert system_doc.lease(target) is None


def test_a_resume_with_copilot_signed_out_takes_no_lease(tmp_path, monkeypatch, quiet):  # noqa: F811
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    target = tmp_path / "churn-example"
    agents.record(target, "copilot")
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(agents, "copilot_signed_in", lambda: False)
    done = CliRunner().invoke(
        cli, ["factory", "run", "ml-test", "churn-example", "--here"]
    )
    assert done.exit_code != 0
    assert "not signed in" in done.output
    assert system_doc.lease(target) is None


def test_a_change_with_no_agent_to_start_still_waits_for_the_lease(
    tmp_path,
    monkeypatch,
    quiet,  # noqa: F811
):
    assert _example(tmp_path, monkeypatch, ["1"], "churn-example").exit_code == 0
    target = tmp_path / "churn-example"
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: None)
    system_doc.acquire(target)
    before = (target / "system.yaml").read_text(encoding="utf-8")
    answers = tmp_path / "change.json"
    answers.write_text("{}", encoding="utf-8")
    done = CliRunner().invoke(
        cli,
        [
            "factory",
            "run",
            "ml-test",
            "churn-example",
            "--change",
            "retrain",
            "--answers",
            str(answers),
            "--here",
        ],
    )
    assert done.exit_code == 4, done.output
    assert "is being built by" in done.output
    assert (target / "system.yaml").read_text(encoding="utf-8") == before


def test_a_custom_factory_retry_keeps_a_legacy_systems_agent(tmp_path, monkeypatch):
    from hopsworks.cli import session
    from hopsworks_common.core import factory_api

    from tests.cli.test_factory import _definition

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(factory_api, "_get", lambda name, version=None: _definition())
    monkeypatch.setattr(session, "get_project", lambda ctx: None)
    answers = tmp_path / "answers.json"
    # The review factory's slug field is `name`.
    answers.write_text(
        json.dumps({"name": "q3-review", "question": "why"}), encoding="utf-8"
    )
    run = ["factory", "run", "churn-review", "--answers", str(answers), "--no-launch"]
    first = CliRunner().invoke(cli, run)
    assert first.exit_code == 0, first.output
    target = tmp_path / "q3-review"
    doc = _doc(target)
    assert doc["system"]["agent"] == "claude"
    del doc["system"]["agent"]
    (target / "system.yaml").write_text(yaml.safe_dump(doc), encoding="utf-8")
    retry = CliRunner().invoke(cli, [*run, "--agent", "copilot"])
    assert retry.exit_code != 0
    assert "built with Claude Code" in retry.output
    assert "agent" not in _doc(target)["system"]
