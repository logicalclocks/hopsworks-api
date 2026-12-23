#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

import os  # noqa: I001
import sys
import types
import zipfile

import build  # noqa: F401  # eagerly load so test patches resolve build.ProjectBuilder
import build.env  # noqa: F401  # eagerly load so test patches resolve build.env.DefaultIsolatedEnv
import pytest
from hopsworks_common.client.exceptions import ModelServingException, RestAPIError
from hsml import deployment_tracing_config as deployment_tracing_config, model_serving
from hsml.deployment_memory_config import DeploymentMemoryConfig


@pytest.fixture
def ms():
    return model_serving.ModelServing(project_name="proj", project_id=99)


@pytest.fixture
def stub_apis(mocker):
    """Patch the DatasetApi and EnvironmentApi factories used by deploy_agent.

    Returns the (ds_api, env_api, env) MagicMocks so tests can assert call patterns.
    """
    ds_api = mocker.MagicMock(name="ds_api")
    # Default: dest dir already exists, uploads return their target path.
    ds_api.exists.return_value = True
    ds_api.upload.side_effect = lambda local, dest, overwrite=False: (
        f"{dest}/{os.path.basename(local)}"
    )

    env = mocker.MagicMock(name="env")
    env_api = mocker.MagicMock(name="env_api")
    env_api.get_environment.return_value = env

    mocker.patch("hsml.model_serving._dataset_api.DatasetApi", return_value=ds_api)
    mocker.patch(
        "hsml.model_serving._environment_api.EnvironmentApi",
        return_value=env_api,
    )
    return ds_api, env_api, env


class TestDeployAgentEntryValidation:
    def test_rejects_nonexistent_path(self, ms):
        with pytest.raises(ValueError, match="must be a .py file"):
            ms.deploy_agent(entry="/nope/does/not/exist.py", name="agent")

    def test_rejects_dir_without_pyproject(self, ms, tmp_path):
        with pytest.raises(ValueError, match="must be a .py file"):
            ms.deploy_agent(entry=str(tmp_path), name="agent")

    def test_rejects_non_py_file(self, ms, tmp_path):
        bad = tmp_path / "agent.txt"
        bad.write_text("not python")
        with pytest.raises(ValueError, match="must be a .py file"):
            ms.deploy_agent(entry=str(bad), name="agent")


class TestTracingForwarding:
    def test_create_predictor_forwards_tracing(self, ms, mocker):
        # Arrange
        tracing = deployment_tracing_config.DeploymentTracingConfig(
            enabled=True,
            otel_tracing_storage=deployment_tracing_config.DeploymentTracingConfig.STORAGE_OFFLINE,
        )
        model = mocker.Mock()
        model._get_default_serving_name.return_value = "my_model"
        mock_for_model = mocker.patch("hsml.model_serving.Predictor.for_model")

        # Act
        ms.create_predictor(model, tracing=tracing)

        # Assert
        assert mock_for_model.call_args.kwargs["tracing"] is tracing

    def test_create_predictor_forwards_tags(self, ms, mocker):
        # Arrange
        model = mocker.Mock()
        model._get_default_serving_name.return_value = "my_model"
        mock_for_model = mocker.patch("hsml.model_serving.Predictor.for_model")
        tags = {"owner": "team-a"}

        # Act
        ms.create_predictor(model, tags=tags)

        # Assert
        assert mock_for_model.call_args.kwargs["tags"] == tags

    def test_create_predictor_forwards_knative_mode(self, ms, mocker):
        # Arrange
        model = mocker.Mock()
        model._get_default_serving_name.return_value = "my_model"
        mock_for_model = mocker.patch("hsml.model_serving.Predictor.for_model")

        # Act
        ms.create_predictor(model, knative_mode=False)

        # Assert
        assert mock_for_model.call_args.kwargs["knative_mode"] is False

    def test_create_predictor_forwards_triton_image_tag(self, ms, mocker):
        # Arrange
        model = mocker.Mock()
        model._get_default_serving_name.return_value = "my_model"
        mock_for_model = mocker.patch("hsml.model_serving.Predictor.for_model")

        # Act
        ms.create_predictor(model, triton_image_tag="26.09-py3")

        # Assert
        assert mock_for_model.call_args.kwargs["triton_image_tag"] == "26.09-py3"

    def test_create_predictor_forwards_loading_strategy(self, ms, mocker):
        # Arrange
        model = mocker.Mock()
        model._get_default_serving_name.return_value = "my_model"
        mock_for_model = mocker.patch("hsml.model_serving.Predictor.for_model")

        # Act
        ms.create_predictor(model, loading_strategy="RUNAI_STREAMER")

        # Assert
        assert mock_for_model.call_args.kwargs["loading_strategy"] == "RUNAI_STREAMER"

    def test_create_predictor_sends_no_loading_strategy_by_default(self, ms, mocker):
        # Arrange
        model = mocker.Mock()
        model._get_default_serving_name.return_value = "my_model"
        mock_for_model = mocker.patch("hsml.model_serving.Predictor.for_model")

        # Act
        ms.create_predictor(model)

        # Assert
        assert mock_for_model.call_args.kwargs["loading_strategy"] is None

    def test_create_endpoint_forwards_knative_mode(self, ms, mocker):
        # Arrange
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.create_endpoint(
            name="endpoint",
            script_file="script.py",
            knative_mode=True,
        )

        # Assert
        assert mock_for_server.call_args.kwargs["knative_mode"] is True

    def test_deploy_agent_forwards_knative_mode(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(script), name="myagent", knative_mode=False)

        # Assert
        assert mock_for_server.call_args.kwargs["knative_mode"] is False

    def test_create_deployment_sets_tags_on_predictor(self, ms, mocker):
        # create_deployment normalizes the tags through the shared Tag helper and
        # stashes the resulting list[Tag] on the predictor so Predictor.to_dict
        # serializes them into the serving-create body (FSTORE-2049).
        # Arrange
        from hopsworks_common.tag import Tag

        predictor = mocker.Mock()
        mock_deployment = mocker.patch("hsml.model_serving.Deployment")
        tags = {"name": "owner", "value": "team-a"}

        # Act
        ms.create_deployment(predictor, tags=tags)

        # Assert
        assert Tag._tags_to_dict(predictor._tags) == {
            "count": 1,
            "items": [{"name": "owner", "value": "team-a"}],
        }
        mock_deployment.assert_called_once_with(predictor=predictor, name=None)

    def test_get_deployment_warns_on_missing_mandatory_tags(self, ms, mocker):
        # Arrange
        d = mocker.Mock()
        d.missing_mandatory_tags = [{"name": "owner"}]
        mocker.patch.object(ms._serving_api, "_get", return_value=d)

        # Act / Assert
        with pytest.warns(UserWarning, match="Missing mandatory tags"):
            ms.get_deployment("my_deployment")

    def test_get_deployment_no_warning_when_tags_present(self, ms, mocker):
        # Arrange
        import warnings

        d = mocker.Mock()
        d.missing_mandatory_tags = []
        mocker.patch.object(ms._serving_api, "_get", return_value=d)

        # Act
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            ms.get_deployment("my_deployment")

        # Assert
        assert not [w for w in caught if "Missing mandatory tags" in str(w.message)]

    def test_create_endpoint_forwards_tracing(self, ms, mocker):
        # Arrange
        tracing = deployment_tracing_config.DeploymentTracingConfig(
            enabled=True,
            otel_tracing_storage=deployment_tracing_config.DeploymentTracingConfig.STORAGE_BOTH,
        )
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.create_endpoint(
            name="endpoint",
            script_file="script.py",
            tracing=tracing,
        )

        # Assert
        assert mock_for_server.call_args.kwargs["tracing"] is tracing

    def test_create_endpoint_forwards_git_source(self, ms, mocker):
        # Arrange
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.create_endpoint(
            name="endpoint",
            script_file="src/endpoint.py",
            git_url="https://github.com/example/repo.git",
            git_provider="github",
            git_branch="main",
        )

        # Assert
        kwargs = mock_for_server.call_args.kwargs
        assert kwargs["script_file"] == "src/endpoint.py"
        assert kwargs["git_url"] == "https://github.com/example/repo.git"
        assert kwargs["git_provider"] == "GitHub"
        assert kwargs["git_branch"] == "main"

    def test_create_endpoint_forwards_git_auto_redeploy(self, ms, mocker):
        # Arrange
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.create_endpoint(
            name="endpoint",
            script_file="src/endpoint.py",
            git_url="https://github.com/example/repo.git",
            git_provider="github",
            git_auto_redeploy=True,
        )

        # Assert
        assert mock_for_server.call_args.kwargs["git_auto_redeploy"] is True

    def test_create_endpoint_rejects_git_auto_redeploy_without_git_url(
        self, ms, mocker
    ):
        # Mirrors ServingUtil: the backend rejects the flag without a git source, so fail
        # locally rather than after a round trip.
        mocker.patch("hsml.model_serving.Predictor.for_server")

        with pytest.raises(ValueError, match="git_auto_redeploy requires git_url"):
            ms.create_endpoint(
                name="endpoint",
                script_file="src/endpoint.py",
                git_auto_redeploy=True,
            )


class TestDeployAgentIdentifierValidation:
    @pytest.fixture
    def script(self, tmp_path):
        s = tmp_path / "agent.py"
        s.write_text("")
        return s

    @pytest.mark.parametrize(
        "bad", ["../escape", "a/b", "..", ".", "name with space", ""]
    )
    def test_rejects_unsafe_name(self, ms, script, bad):
        with pytest.raises(ValueError, match="name must match"):
            ms.deploy_agent(entry=str(script), name=bad)

    @pytest.mark.parametrize("bad", ["my_agent", "my-agent", "1agent", "MyAgent"])
    def test_rejects_a_name_the_backend_would_refuse_before_any_write(
        self, ms, script, mocker, bad
    ):
        # The backend takes letters and digits only; refused here, before the environment and upload.
        upload = mocker.patch("hopsworks_common.core.dataset_api.DatasetApi.upload")
        with pytest.raises(ValueError, match="part of its inference URL"):
            ms.deploy_agent(entry=str(script), name=bad)
        upload.assert_not_called()

    def test_a_refused_default_name_says_it_came_from_the_entry(self, ms, tmp_path):
        script = tmp_path / "my_agent.py"
        script.write_text("")
        with pytest.raises(ValueError, match="entry's file name.*name='myagent'"):
            ms.deploy_agent(entry=str(script))

    def test_a_refused_name_is_told_a_name_the_backend_takes(self, ms, tmp_path):
        # every deployment is a KServe one, whose name is a lowercase DNS label
        script = tmp_path / "My_Agent2.py"
        script.write_text("")
        with pytest.raises(ValueError, match="name='myagent2'"):
            ms.deploy_agent(entry=str(script))

    @pytest.mark.parametrize("bad", ["../escape", "a/b", ".."])
    def test_rejects_unsafe_environment(self, ms, script, bad):
        with pytest.raises(ValueError, match="environment must match"):
            ms.deploy_agent(entry=str(script), name="ok", environment=bad)

    @pytest.mark.parametrize(
        "bad", ["", "/abs/path", "..", "../escape", "Resources/../.."]
    )
    def test_rejects_unsafe_upload_dir(self, ms, script, bad):
        with pytest.raises(ValueError, match="upload_dir"):
            ms.deploy_agent(entry=str(script), name="ok", upload_dir=bad)

    def test_normalizes_upload_dir(self, ms, mocker, script, stub_apis):
        # Trailing slash and intermediate '.'/'..' segments that resolve safely should be allowed
        # and the result reused as the upload base.
        ds_api, _, _ = stub_apis
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mocker.patch("hsml.model_serving.Predictor.for_server")

        ms.deploy_agent(
            entry=str(script), name="ok", upload_dir="Resources/foo/../agents/"
        )

        ds_api.upload.assert_called_once_with(
            str(script.resolve()), "Resources/agents/ok", overwrite=True
        )


class TestDeployAgentScript:
    def test_uploads_script_creates_env_and_predictor(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Arrange
        ds_api, env_api, env = stub_apis
        script = tmp_path / "myagent.py"
        script.write_text("print('hi')")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")
        deployed = mocker.MagicMock(name="deployment")
        mock_for_server.return_value.deploy.return_value = deployed

        # Act
        result = ms.deploy_agent(entry=str(script), name="myagent")

        # Assert
        assert result is deployed
        ds_api.upload.assert_called_once_with(
            str(script.resolve()), "Resources/agents/myagent", overwrite=True
        )
        env_api.get_environment.assert_called_once_with("myagent")
        env_api.create_environment.assert_not_called()
        env.install_wheel.assert_not_called()
        env.install_requirements.assert_not_called()
        kwargs = mock_for_server.call_args.kwargs
        assert kwargs["name"] == "myagent"
        assert (
            kwargs["script_file"]
            == "/Projects/proj/Resources/agents/myagent/myagent.py"
        )
        assert kwargs["environment"] == "myagent"

    def test_default_name_from_script_basename(self, ms, mocker, tmp_path, stub_apis):
        # Arrange: omit `name` — should be derived from the .py basename without extension.
        ds_api, env_api, _ = stub_apis
        script = tmp_path / "myagent.py"
        script.write_text("")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(script))

        # Assert
        env_api.get_environment.assert_called_once_with("myagent")
        ds_api.upload.assert_called_once_with(
            str(script.resolve()), "Resources/agents/myagent", overwrite=True
        )
        assert mock_for_server.call_args.kwargs["name"] == "myagent"

    def test_custom_upload_dir(self, ms, mocker, tmp_path, stub_apis):
        # Arrange
        ds_api, _, _ = stub_apis
        script = tmp_path / "agent.py"
        script.write_text("")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(script), name="agent", upload_dir="Jupyter/agents")

        # Assert: the file lands under the custom base directory.
        ds_api.upload.assert_called_once_with(
            str(script.resolve()), "Jupyter/agents/agent", overwrite=True
        )
        assert (
            mock_for_server.call_args.kwargs["script_file"]
            == "/Projects/proj/Jupyter/agents/agent/agent.py"
        )

    def test_creates_env_when_missing(self, ms, mocker, tmp_path, stub_apis):
        # Arrange
        ds_api, env_api, env = stub_apis
        env_api.get_environment.return_value = None
        env_api.create_environment.return_value = env
        script = tmp_path / "myagent.py"
        script.write_text("")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(script), name="myagent")

        # Assert
        env_api.create_environment.assert_called_once_with(
            "myagent", base_environment_name="python-agent-pipeline"
        )

    def test_custom_environment_name_overrides_default(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Arrange
        ds_api, env_api, _ = stub_apis
        script = tmp_path / "agent.py"
        script.write_text("")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(script), name="myagent", environment="shared_env")

        # Assert
        env_api.get_environment.assert_called_once_with("shared_env")
        assert mock_for_server.call_args.kwargs["environment"] == "shared_env"

    def test_existing_deployment_metadata_is_rewritten_and_saved(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Arrange
        ds_api, _, _ = stub_apis
        script = tmp_path / "agent.py"
        script.write_text("")
        existing = mocker.MagicMock(name="existing_deployment")
        existing.predictor.id = 42
        mocker.patch.object(ms, "get_deployment", return_value=existing)
        new_predictor = mocker.MagicMock(name="new_predictor")
        mock_for_server = mocker.patch(
            "hsml.model_serving.Predictor.for_server",
            return_value=new_predictor,
        )

        # Act
        result = ms.deploy_agent(
            entry=str(script), name="myagent", description="updated"
        )

        # Assert: the existing deployment is returned, its predictor is replaced
        # with one carrying the same id, and save() is called instead of deploy().
        assert result is existing
        ds_api.upload.assert_called_once()
        mock_for_server.assert_called_once()
        assert mock_for_server.call_args.kwargs["description"] == "updated"
        assert new_predictor._id == 42
        assert existing.predictor is new_predictor
        assert existing.description == "updated"
        existing.save.assert_called_once_with()
        new_predictor.deploy.assert_not_called()
        existing.start.assert_not_called()
        existing.stop.assert_not_called()
        existing.restart.assert_not_called()

    def test_uploads_requirements_and_installs(self, ms, mocker, tmp_path, stub_apis):
        # Arrange
        ds_api, _, env = stub_apis
        script = tmp_path / "agent.py"
        script.write_text("")
        reqs = tmp_path / "requirements.txt"
        reqs.write_text("requests\n")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(script), name="myagent", requirements=str(reqs))

        # Assert
        upload_calls = [c.args for c in ds_api.upload.call_args_list]
        assert (str(reqs.resolve()), "Resources/agents/myagent") in upload_calls
        env.install_requirements.assert_called_once_with(
            "Resources/agents/myagent/requirements.txt"
        )

    def test_forwards_tracing(self, ms, mocker, tmp_path, stub_apis):
        # Arrange
        ds_api, _, _ = stub_apis
        script = tmp_path / "agent.py"
        script.write_text("")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")
        tracing = deployment_tracing_config.DeploymentTracingConfig(
            enabled=True,
            otel_tracing_storage=deployment_tracing_config.DeploymentTracingConfig.STORAGE_OFFLINE,
        )

        # Act
        ms.deploy_agent(entry=str(script), name="myagent", tracing=tracing)

        # Assert
        ds_api.upload.assert_called_once()
        assert mock_for_server.call_args.kwargs["tracing"] is tracing

    def test_git_source_uses_relative_entry_without_upload(self, ms, mocker, stub_apis):
        # Arrange
        ds_api, env_api, _ = stub_apis
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")
        deployed = mocker.MagicMock(name="deployment")
        mock_for_server.return_value.deploy.return_value = deployed

        # Act
        result = ms.deploy_agent(
            entry="src/agents/myagent.py",
            git_url="https://github.com/example/repo.git",
            git_provider="github",
            git_branch="main",
        )

        # Assert
        assert result is deployed
        ds_api.upload.assert_not_called()
        ds_api.exists.assert_not_called()
        env_api.get_environment.assert_called_once_with("myagent")
        kwargs = mock_for_server.call_args.kwargs
        assert kwargs["name"] == "myagent"
        assert kwargs["script_file"] == "src/agents/myagent.py"
        assert kwargs["git_url"] == "https://github.com/example/repo.git"
        assert kwargs["git_provider"] == "GitHub"
        assert kwargs["git_branch"] == "main"

    def test_git_source_forwards_git_auto_redeploy(self, ms, mocker, stub_apis):
        # Arrange
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(
            entry="src/agents/myagent.py",
            git_url="https://github.com/example/repo.git",
            git_provider="github",
            git_auto_redeploy=True,
        )

        # Assert
        assert mock_for_server.call_args.kwargs["git_auto_redeploy"] is True

    def test_rejects_git_auto_redeploy_without_git_source(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # The flag is only meaningful for a git-backed agent; the backend rejects it otherwise.
        mocker.patch.object(ms, "get_deployment", return_value=None)
        script = tmp_path / "myagent.py"
        script.write_text("")

        with pytest.raises(ValueError, match="git_auto_redeploy requires git_url"):
            ms.deploy_agent(entry=str(script), git_auto_redeploy=True)


class TestDeployAgentPackage:
    def _make_package(self, tmp_path, pkg_name="myagent"):
        pkg = tmp_path / pkg_name
        pkg.mkdir()
        (pkg / "pyproject.toml").write_text(
            f'[project]\nname = "{pkg_name}"\nversion = "0.1.0"\n'
        )
        return pkg

    def _write_wheel(self, wheel_path, top_level="myagent"):
        """Write a minimal valid zip to `wheel_path` exposing `<top_level>/__main__.py`."""
        with zipfile.ZipFile(wheel_path, "w") as z:
            z.writestr(f"{top_level}/__init__.py", "")
            z.writestr(f"{top_level}/__main__.py", "")

    def _patch_builder(self, mocker, wheel_path, top_level="myagent"):
        self._write_wheel(wheel_path, top_level=top_level)
        mocker.patch("build.env.DefaultIsolatedEnv")
        mock_builder = mocker.patch("build.ProjectBuilder")
        mock_builder.from_isolated_env.return_value.build.return_value = str(wheel_path)
        return mock_builder

    def _capture_runner(self, ds_api):
        """Override the default upload stub to snapshot runner.py before its tempdir is gone."""
        captured = {}

        def fake_upload(local, dest, overwrite=False):
            if local.endswith("runner.py"):
                with open(local) as f:
                    captured["content"] = f.read()
            return f"{dest}/{os.path.basename(local)}"

        ds_api.upload.side_effect = fake_upload
        return captured

    def test_builds_uninstalls_and_installs_wheel_and_writes_runner(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Arrange
        ds_api, _, env = stub_apis
        pkg = self._make_package(tmp_path)
        wheel_local = tmp_path / "myagent-0.1.0-py3-none-any.whl"
        mock_builder = self._patch_builder(mocker, wheel_local)
        captured = self._capture_runner(ds_api)
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(pkg), name="myagent")

        # Assert: wheel was built (in an isolated env), uninstalled, then installed.
        mock_builder.from_isolated_env.assert_called_once()
        assert mock_builder.from_isolated_env.call_args.args[1] == str(pkg.resolve())
        env.uninstall.assert_called_once_with("myagent")
        env.install_wheel.assert_called_once_with(
            f"Resources/agents/myagent/{wheel_local.name}"
        )

        # The runner script was uploaded as the predictor's script_file.
        assert (
            mock_for_server.call_args.kwargs["script_file"]
            == "/Projects/proj/Resources/agents/myagent/runner.py"
        )
        # The runner contains the runpy invocation for the package.
        assert "runpy.run_module('myagent'" in captured["content"]
        # Registered as __main__, so tracing reaches the names it imported.
        assert "alter_sys=True" in captured["content"]
        assert "run_name='__main__'" in captured["content"]

    def test_wheel_basename_return_is_resolved_against_build_dir(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Some versions of `build` return just the wheel filename, not an absolute path.
        # We must still hand a real path to the uploader, so deploy_agent should resolve
        # the result against the build directory it passed in.
        ds_api, _, _ = stub_apis
        pkg = self._make_package(tmp_path)
        wheel_filename = "myagent-0.1.0-py3-none-any.whl"
        captured_build_dir = {}

        def fake_build(distribution, output_directory):
            captured_build_dir["dir"] = output_directory
            self._write_wheel(os.path.join(output_directory, wheel_filename))
            return wheel_filename  # basename only, as on older `build` versions

        mocker.patch("build.env.DefaultIsolatedEnv")
        mock_builder = mocker.patch("build.ProjectBuilder")
        mock_builder.from_isolated_env.return_value.build.side_effect = fake_build

        captured_uploads = []
        ds_api.upload.side_effect = lambda local, dest, overwrite=False: (
            captured_uploads.append(local) or f"{dest}/{os.path.basename(local)}"
        )

        mocker.patch.object(ms, "get_deployment", return_value=None)
        mocker.patch("hsml.model_serving.Predictor.for_server")

        ms.deploy_agent(entry=str(pkg), name="myagent")

        wheel_uploads = [p for p in captured_uploads if p.endswith(wheel_filename)]
        assert len(wheel_uploads) == 1
        wheel_local_path = wheel_uploads[0]
        assert os.path.isabs(wheel_local_path)
        assert wheel_local_path == os.path.join(
            captured_build_dir["dir"], wheel_filename
        )

    def test_default_name_from_package_dir_basename(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Arrange: omit `name` — should be the package directory's basename.
        _, env_api, env = stub_apis
        pkg = self._make_package(tmp_path, pkg_name="mypkg")
        wheel_local = tmp_path / "mypkg-0.1.0-py3-none-any.whl"
        self._patch_builder(mocker, wheel_local, top_level="mypkg")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(pkg))

        # Assert
        env_api.get_environment.assert_called_once_with("mypkg")
        env.uninstall.assert_called_once_with("mypkg")
        assert mock_for_server.call_args.kwargs["name"] == "mypkg"

    def test_uninstall_404_swallowed_on_first_deploy(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Arrange
        _, _, env = stub_apis
        pkg = self._make_package(tmp_path)
        wheel_local = tmp_path / "myagent-0.1.0-py3-none-any.whl"
        self._patch_builder(mocker, wheel_local)

        not_found = mocker.MagicMock()
        not_found.status_code = 404
        not_found.json.return_value = {}
        env.uninstall.side_effect = RestAPIError("", not_found)

        mocker.patch.object(ms, "get_deployment", return_value=None)
        mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act: must not raise on the 404 from the first-time uninstall.
        ms.deploy_agent(entry=str(pkg), name="myagent")

        # Assert: install still happened.
        env.install_wheel.assert_called_once()

    def test_uninstall_non_404_propagates(self, ms, mocker, tmp_path, stub_apis):
        # Arrange
        _, _, env = stub_apis
        pkg = self._make_package(tmp_path)
        wheel_local = tmp_path / "myagent-0.1.0-py3-none-any.whl"
        self._patch_builder(mocker, wheel_local)

        server_error = mocker.MagicMock()
        server_error.status_code = 500
        server_error.json.return_value = {}
        env.uninstall.side_effect = RestAPIError("", server_error)

        mocker.patch.object(ms, "get_deployment", return_value=None)
        mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act & Assert
        with pytest.raises(RestAPIError):
            ms.deploy_agent(entry=str(pkg), name="myagent")
        env.install_wheel.assert_not_called()

    def test_runner_uses_importable_module_not_distribution_name(
        self, ms, mocker, tmp_path, stub_apis
    ):
        # Distribution name "myagent" is not a valid Python identifier; the importable
        # package is "myagent". The runner must use the importable name.
        ds_api, _, env = stub_apis
        pkg = self._make_package(tmp_path, pkg_name="myagent")
        wheel_local = tmp_path / "myagent-0.1.0-py3-none-any.whl"
        self._patch_builder(mocker, wheel_local, top_level="myagent")
        captured = self._capture_runner(ds_api)
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mocker.patch("hsml.model_serving.Predictor.for_server")

        # Act
        ms.deploy_agent(entry=str(pkg), name="myagent")

        # Assert: pip-side uninstall uses the dist name; runpy uses the importable name.
        env.uninstall.assert_called_once_with("myagent")
        assert "runpy.run_module('myagent'" in captured["content"]

    def test_raises_when_wheel_has_no_runnable_module(
        self, ms, mocker, tmp_path, stub_apis
    ):
        ds_api, _, _ = stub_apis
        pkg = self._make_package(tmp_path)
        wheel_local = tmp_path / "myagent-0.1.0-py3-none-any.whl"
        # Wheel exists but has no top-level package with __main__.py.
        with zipfile.ZipFile(wheel_local, "w") as z:
            z.writestr("myagent/__init__.py", "")

        mocker.patch("build.env.DefaultIsolatedEnv")
        mock_builder = mocker.patch("build.ProjectBuilder")
        mock_builder.from_isolated_env.return_value.build.return_value = str(
            wheel_local
        )
        mocker.patch.object(ms, "get_deployment", return_value=None)

        with pytest.raises(ValueError, match="no top-level package with `__main__.py`"):
            ms.deploy_agent(entry=str(pkg), name="myagent")


class TestEnsureDatasetDir:
    def test_noop_when_path_exists(self, mocker):
        ds_api = mocker.MagicMock()
        ds_api.exists.return_value = True

        model_serving._ensure_dataset_dir(ds_api, "Resources/agents/x")

        ds_api.mkdir.assert_not_called()

    def test_creates_missing_path_walking_up(self, mocker):
        ds_api = mocker.MagicMock()
        # "Resources" exists; everything below it does not.
        ds_api.exists.side_effect = lambda p: p == "Resources"

        model_serving._ensure_dataset_dir(ds_api, "Resources/agents/myagent")

        # Parents are created before children.
        assert [c.args[0] for c in ds_api.mkdir.call_args_list] == [
            "Resources/agents",
            "Resources/agents/myagent",
        ]


class TestReadPackageName:
    def test_reads_static_name(self, tmp_path):
        (tmp_path / "pyproject.toml").write_text(
            '[project]\nname = "myagent"\nversion = "0.1.0"\n'
        )

        assert model_serving._read_package_name(str(tmp_path)) == "myagent"

    def test_raises_when_name_missing(self, tmp_path):
        (tmp_path / "pyproject.toml").write_text('[project]\nversion = "0.1.0"\n')

        with pytest.raises(ValueError, match="\\[project\\].name"):
            model_serving._read_package_name(str(tmp_path))

    def test_raises_when_no_project_table(self, tmp_path):
        (tmp_path / "pyproject.toml").write_text("[build-system]\nrequires = []\n")

        with pytest.raises(ValueError, match="\\[project\\].name"):
            model_serving._read_package_name(str(tmp_path))


class TestGetVllmImageTags:
    """The helper users call to find a valid vllm_image_tag for a new deployment."""

    RESPONSE = {
        "items": [
            {
                "variant": "VLLM",
                "tags": ["v0.21.0", "v0.15.0"],
                "defaultTag": "v0.21.0",
            },
            {"variant": "VLLM_OMNI", "tags": ["v0.21.0"], "defaultTag": "v0.21.0"},
        ]
    }

    def _stub(self, ms, mocker, response=None):
        return mocker.patch.object(
            ms._serving_api,
            "_get_vllm_image_tags",
            return_value=self.RESPONSE if response is None else response,
        )

    def test_defaults_to_standard_vllm(self, ms, mocker):
        self._stub(ms, mocker)
        assert ms.get_vllm_image_tags() == ["v0.21.0", "v0.15.0"]

    def test_selects_the_requested_variant(self, ms, mocker):
        self._stub(ms, mocker)
        assert ms.get_vllm_image_tags(variant="VLLM_OMNI") == ["v0.21.0"]

    def test_variant_advertising_nothing_returns_empty(self, ms, mocker):
        self._stub(
            ms,
            mocker,
            response={"items": [{"variant": "VLLM", "tags": [], "defaultTag": None}]},
        )
        assert ms.get_vllm_image_tags() == []

    def test_rejects_unknown_variant(self, ms, mocker):
        send = self._stub(ms, mocker)
        with pytest.raises(ValueError):
            ms.get_vllm_image_tags(variant="SGLANG")
        send.assert_not_called()


class TestGetTritonImageTags:
    """The helper users call to find a valid triton_image_tag, and to tell whether Triton is enabled."""

    def _stub(self, ms, mocker, response):
        return mocker.patch.object(
            ms._serving_api, "_get_triton_image_tags", return_value=response
        )

    def test_returns_the_advertised_tags(self, ms, mocker):
        self._stub(
            ms,
            mocker,
            {"tags": ["26.09-py3", "26.08-py3"], "defaultTag": "26.09-py3"},
        )
        assert ms.get_triton_image_tags() == ["26.09-py3", "26.08-py3"]

    def test_not_enabled_returns_empty(self, ms, mocker):
        self._stub(ms, mocker, {"tags": [], "defaultTag": None})
        assert ms.get_triton_image_tags() == []


class _StubOpenAI:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


class _StubHttpxClient:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


@pytest.fixture
def stub_openai(mocker):
    """Inject a stub `openai` module so the tests pass without the optional extra."""
    module = types.ModuleType("openai")
    module.OpenAI = _StubOpenAI
    module.DefaultHttpxClient = _StubHttpxClient
    mocker.patch.dict(sys.modules, {"openai": module})
    mocker.patch("hopsworks_common.decorators.HAS_OPENAI", True)
    return module


@pytest.fixture
def istio(mocker, main_client):
    istio_client = mocker.MagicMock()
    istio_client._base_url = "https://istio.example.com"
    istio_client._auth._token = "key.secret"
    istio_client._verify = True
    mocker.patch(
        "hopsworks_common.client.istio._get_instance", return_value=istio_client
    )
    return istio_client


@pytest.fixture
def main_client(mocker):
    main = mocker.MagicMock()
    main._verify = True
    mocker.patch("hopsworks_common.client._get_instance", return_value=main)
    return main


class TestOpenAI:
    @pytest.mark.parametrize(
        ("project_name", "project_namespace"),
        [
            ("myproject", "myproject"),
            ("my_project", "my-project"),
            ("model_serving_int_MhGJP", "loadtest-kserve-0-main-000"),
        ],
    )
    def test_get_openai_url_uses_the_namespace(
        self, istio, project_name, project_namespace
    ):
        ms = model_serving.ModelServing(
            project_name, 1, project_namespace=project_namespace
        )

        assert (
            ms.get_openai_url()
            == f"https://istio.example.com/v1/{project_namespace}/v1"
        )

    def test_get_openai_url_is_none_without_istio(self, mocker):
        mocker.patch("hopsworks_common.client.istio._get_instance", return_value=None)
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        assert ms.get_openai_url() is None

    def test_get_openai_url_fetches_the_namespace_when_not_given(
        self, mocker, istio, ms
    ):
        connection = mocker.patch("hsml.model_serving.client._get_connection")
        connection.return_value._get_project.return_value.project_namespace = "lazy"

        assert ms.get_openai_url() == "https://istio.example.com/v1/lazy/v1"
        assert ms.get_openai_url() == "https://istio.example.com/v1/lazy/v1"
        connection.return_value._get_project.assert_called_once()

    def test_get_openai_url_raises_when_the_namespace_is_unknown(
        self, mocker, istio, ms
    ):
        connection = mocker.patch("hsml.model_serving.client._get_connection")
        connection.return_value._get_project.return_value.project_namespace = None

        with pytest.raises(ModelServingException, match="namespace"):
            ms.get_openai_url()

    def test_get_anthropic_url_appends_anthropic_to_the_openai_url(self, istio):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        assert ms.get_anthropic_url() == "https://istio.example.com/v1/ns/v1/anthropic"

    def test_get_anthropic_url_is_none_without_istio(self, mocker):
        mocker.patch("hopsworks_common.client.istio._get_instance", return_value=None)
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        assert ms.get_anthropic_url() is None

    def test_project_namespace_property(self, ms):
        assert ms.project_namespace is None
        assert (
            model_serving.ModelServing("p", 1, project_namespace="ns").project_namespace
            == "ns"
        )

    def test_get_openai_client_builds_the_client(self, istio, stub_openai):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client()

        assert client.kwargs == {
            "base_url": "https://istio.example.com/v1/ns/v1",
            "api_key": "key.secret",
            "default_headers": {"Authorization": "ApiKey key.secret"},
        }

    def test_get_openai_client_merges_caller_headers(self, istio, stub_openai):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client(default_headers={"X-Trace": "1"})

        assert client.kwargs["default_headers"] == {
            "Authorization": "ApiKey key.secret",
            "X-Trace": "1",
        }

    def test_get_openai_client_lets_the_caller_override_authorization(
        self, istio, stub_openai
    ):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client(default_headers={"Authorization": "Bearer other"})

        assert client.kwargs["default_headers"] == {"Authorization": "Bearer other"}

    def test_get_openai_client_passes_other_kwargs_through(self, istio, stub_openai):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        http_client = object()

        client = ms.get_openai_client(
            timeout=5.0, max_retries=0, http_client=http_client
        )

        assert client.kwargs["timeout"] == 5.0
        assert client.kwargs["max_retries"] == 0
        assert client.kwargs["http_client"] is http_client

    def test_get_openai_client_verifies_by_default(
        self, istio, stub_openai, main_client
    ):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client()

        assert "http_client" not in client.kwargs

    def test_get_openai_client_ignores_the_istio_verify_flag(
        self, istio, stub_openai, main_client
    ):
        istio._verify = False
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client()

        assert "http_client" not in client.kwargs

    def test_get_openai_client_disables_verification_without_hostname_verification(
        self, istio, stub_openai, main_client
    ):
        main_client._verify = False
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client()

        assert client.kwargs["http_client"].kwargs == {"verify": False}

    def test_get_openai_client_uses_the_trust_store_as_ssl_context(
        self, mocker, istio, stub_openai, main_client
    ):
        main_client._verify = "/srv/hops/trust/ca.pem"
        context = object()
        create_context = mocker.patch(
            "hsml.core.openai_client.ssl.create_default_context",
            return_value=context,
        )
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client()

        create_context.assert_called_once_with(cafile="/srv/hops/trust/ca.pem")
        assert client.kwargs["http_client"].kwargs == {"verify": context}

    def test_get_openai_client_loads_a_trust_store_directory(
        self, mocker, tmp_path, istio, stub_openai, main_client
    ):
        main_client._verify = str(tmp_path)
        context = object()
        create_context = mocker.patch(
            "hsml.core.openai_client.ssl.create_default_context",
            return_value=context,
        )
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        client = ms.get_openai_client()

        create_context.assert_called_once_with(capath=str(tmp_path))
        assert client.kwargs["http_client"].kwargs == {"verify": context}

    def test_get_openai_client_keeps_the_callers_transport(
        self, istio, stub_openai, main_client
    ):
        main_client._verify = False
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        http_client = object()

        client = ms.get_openai_client(http_client=http_client)

        assert client.kwargs["http_client"] is http_client

    @pytest.mark.parametrize("reserved", ["base_url", "api_key"])
    def test_get_openai_client_rejects_reserved_kwargs(
        self, istio, stub_openai, reserved
    ):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        with pytest.raises(ValueError, match=reserved):
            ms.get_openai_client(**{reserved: "x"})

    def test_get_openai_client_raises_without_istio(self, mocker, stub_openai):
        mocker.patch("hopsworks_common.client.istio._get_instance", return_value=None)
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        with pytest.raises(ModelServingException, match="Istio"):
            ms.get_openai_client()

    def test_get_openai_client_requires_the_openai_package(self, istio, mocker):
        mocker.patch("hopsworks_common.decorators.HAS_OPENAI", False)
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")

        with pytest.raises(ModuleNotFoundError, match="hopsworks\\[openai\\]"):
            ms.get_openai_client()


class TestOpenAIClientOfAListedModel:
    @pytest.fixture
    def listed(self, mocker, istio):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        # One deployment name in three projects: only the source and the id tell them apart.
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_models",
            return_value={
                "items": [
                    {
                        "source": source,
                        "id": id,
                        "gatewayName": "qwen",
                        "gatewayNamespace": namespace,
                    }
                    for source, id, namespace in [
                        ("PROJECT", "qwen", "ns"),
                        ("SHARED", "a/qwen", "a-ns"),
                        ("SHARED", "b/qwen", "b-ns"),
                        ("SHARED", "old/qwen", None),
                    ]
                ]
            },
        )
        return ms

    @pytest.mark.parametrize(
        ("llm", "namespace"),
        [
            ({"source": "PROJECT", "id": "qwen"}, "ns"),
            ({"source": "SHARED", "id": "a/qwen"}, "a-ns"),
            ({"source": "shared", "id": "b/qwen"}, "b-ns"),
            ({"source": "DEFAULT"}, "ns"),
            (None, "ns"),
        ],
    )
    def test_calls_the_gateway_that_serves_the_model(
        self, listed, stub_openai, llm, namespace
    ):
        client = listed.get_openai_client(llm=llm, timeout=3)

        assert (
            client.kwargs["base_url"] == f"https://istio.example.com/v1/{namespace}/v1"
        )
        assert client.kwargs["timeout"] == 3

    def test_ignores_the_gateway_url_of_the_passed_model(self, listed, stub_openai):
        model = next(
            m for m in listed.get_llm_models()["models"] if m["id"] == "a/qwen"
        )

        client = listed.get_openai_client(
            llm={**model, "gateway_url": "https://elsewhere.example.com/v1"}
        )

        assert client.kwargs["base_url"] == "https://istio.example.com/v1/a-ns/v1"

    def test_bounds_the_lookup_of_the_model(self, listed, stub_openai):
        listed.get_openai_client(llm={"source": "SHARED", "id": "a/qwen"})

        assert listed._serving_api._get_llm_models.call_args.kwargs["timeout"] == 60

    def test_refuses_a_model_the_project_cannot_use(self, listed, stub_openai):
        with pytest.raises(ValueError, match="SHARED c/qwen"):
            listed.get_openai_client(llm={"source": "SHARED", "id": "c/qwen"})

    def test_does_not_fall_back_to_the_projects_gateway(self, listed, stub_openai):
        with pytest.raises(ModelServingException, match="which LLM gateway serves"):
            listed.get_openai_client(llm={"source": "SHARED", "id": "old/qwen"})

    def test_raises_without_istio(self, listed, mocker, stub_openai):
        mocker.patch("hopsworks_common.client.istio._get_instance", return_value=None)

        with pytest.raises(ModelServingException, match="Istio client is not set up"):
            listed.get_openai_client(llm={"source": "SHARED", "id": "a/qwen"})


class TestLlmGateway:
    def test_get_llm_gateway_adds_the_url(self, mocker, istio):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_gateway",
            return_value={"enabled": True, "available": False},
        )

        assert ms.get_llm_gateway() == {
            "enabled": True,
            "available": False,
            "url": "https://istio.example.com/v1/ns/v1",
        }

    def test_get_llm_models_lists_picks_and_the_default(self, mocker, istio):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_models",
            return_value={
                "available": True,
                "reason": None,
                "defaultModel": {"source": "EXTERNAL", "id": "acme/big"},
                "defaultInherited": True,
                "defaultRoutable": True,
                "items": [
                    {
                        "source": "SHARED",
                        "id": "other/qwen",
                        "name": "qwen",
                        "gatewayName": "qwen",
                        "gatewayNamespace": "other-ns",
                        "servingId": 7,
                        "owner": "other",
                        "native": {"chat": True, "messages": False, "responses": False},
                        "reachable": {
                            "chat": True,
                            "messages": True,
                            "responses": False,
                        },
                        "contextWindow": 32768,
                        "status": "STOPPED",
                        "reason": "Not running",
                    },
                    {
                        "source": "EXTERNAL",
                        "id": "acme/big",
                        "name": "big",
                        "gatewayName": "acme/big",
                        "gatewayNamespace": "ns",
                        "provider": "acme",
                        "projectOwned": True,
                        "status": "RUNNING",
                    },
                ],
            },
        )

        llms = ms.get_llm_models()

        assert llms["available"] is True
        assert llms["reason"] is None
        assert llms["default_model"] == {"source": "EXTERNAL", "id": "acme/big"}
        assert llms["default_inherited"] is True
        assert llms["default_routable"] is True
        assert llms["models"] == [
            {
                "source": "SHARED",
                "id": "other/qwen",
                "name": "qwen",
                "gateway_name": "qwen",
                "gateway_url": "https://istio.example.com/v1/other-ns/v1",
                "owner": "other",
                "provider": None,
                "project_owned": False,
                "apis": {"chat": True, "messages": True, "responses": False},
                "context_window": 32768,
                "status": "STOPPED",
                "reason": "Not running",
            },
            {
                "source": "EXTERNAL",
                "id": "acme/big",
                "name": "big",
                "gateway_name": "acme/big",
                "gateway_url": "https://istio.example.com/v1/ns/v1",
                "owner": None,
                "provider": "acme",
                "project_owned": True,
                "apis": {"chat": False, "messages": False, "responses": False},
                "context_window": None,
                "status": "RUNNING",
                "reason": None,
            },
        ]

    def test_get_llm_models_has_no_gateway_url_without_a_namespace_or_istio(
        self, mocker, istio
    ):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        item = {"source": "SHARED", "id": "other/qwen", "gatewayName": "qwen"}
        get = mocker.patch.object(ms._serving_api, "_get_llm_models")

        get.return_value = {"items": [item]}
        assert ms.get_llm_models()["models"][0]["gateway_url"] is None

        mocker.patch("hopsworks_common.client.istio._get_instance", return_value=None)
        get.return_value = {"items": [{**item, "gatewayNamespace": "other-ns"}]}
        assert ms.get_llm_models()["models"][0]["gateway_url"] is None

    def test_get_llm_models_reads_the_handles_project(self, mocker, istio):
        # The session may have moved to another project since the handle was taken.
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        get = mocker.patch.object(
            ms._serving_api,
            "_get_llm_models",
            return_value={"available": True, "defaultModel": None, "items": []},
        )

        ms.get_llm_models()

        get.assert_called_once_with(1)

    def test_get_llm_models_without_models_or_default(self, mocker, istio):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_models",
            return_value={"available": False, "reason": "Switched off", "items": None},
        )

        assert ms.get_llm_models() == {
            "available": False,
            "reason": "Switched off",
            "default_model": None,
            "default_inherited": False,
            "default_routable": False,
            "models": [],
        }

    @pytest.mark.parametrize(
        ("llm", "sent"),
        [
            (
                {"source": "external", "id": "acme/big", "name": "ignored"},
                {"source": "EXTERNAL", "id": "acme/big"},
            ),
            (None, None),
            ({"source": "DEFAULT"}, None),
        ],
    )
    def test_set_llm_default_model_sends_the_normalized_pick(
        self, mocker, istio, llm, sent
    ):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        put = mocker.patch.object(
            ms._serving_api,
            "_set_llm_default",
            return_value={
                "available": True,
                "defaultModel": sent,
                "items": [
                    {"source": "EXTERNAL", "id": "acme/big", "projectOwned": True}
                ],
            },
        )

        llms = ms.set_llm_default_model(llm)

        put.assert_called_once_with(1, sent)
        assert llms["default_model"] == sent
        assert llms["models"][0]["project_owned"] is True

    def test_set_llm_default_model_reads_the_list_on_an_empty_answer(
        self, mocker, istio
    ):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        mocker.patch.object(ms._serving_api, "_set_llm_default", return_value=None)
        get = mocker.patch.object(
            ms._serving_api,
            "_get_llm_models",
            return_value={"available": True, "defaultModel": None, "items": []},
        )

        llms = ms.set_llm_default_model(None)

        get.assert_called_once_with(1)
        assert llms["default_model"] is None

    def test_set_llm_default_model_rejects_a_bad_pick(self, mocker, istio):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        put = mocker.patch.object(ms._serving_api, "_set_llm_default")

        with pytest.raises(ValueError):
            ms.set_llm_default_model({"source": "EXTERNAL"})

        put.assert_not_called()

    def test_set_llm_gateway_puts_the_switch(self, mocker, istio):
        ms = model_serving.ModelServing("proj", 1, project_namespace="ns")
        put = mocker.patch.object(
            ms._serving_api,
            "_set_llm_gateway",
            return_value={"enabled": False, "available": True},
        )

        state = ms.set_llm_gateway(False)

        put.assert_called_once_with(False)
        assert state["enabled"] is False
        assert state["available"] is True


class TestDeployAgentFrameworkAndChatConfig:
    AGENT_APP = (
        "from hopsworks_agents.protocol import AgentApp\n"
        'agent_app = AgentApp(name="a", framework="{framework}")\n'
    )

    def _deploy(self, ms, mocker, entry, existing=None, **kwargs):
        mocker.patch.object(ms, "get_deployment", return_value=existing)
        mocker.patch("hsml.model_serving.Predictor.for_server")
        predictor = model_serving.Predictor.for_server.return_value
        ms.deploy_agent(entry=str(entry), name="myagent", **kwargs)
        return predictor

    def _deploy_prepared(self, ms, mocker, entry, existing):
        """Deploy with a `Predictor.for_server` the test has already patched."""
        mocker.patch.object(ms, "get_deployment", return_value=existing)
        predictor = model_serving.Predictor.for_server.return_value
        ms.deploy_agent(entry=str(entry), name="myagent")
        return predictor

    def test_reads_framework_and_contract_from_agent_app(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="LangGraph"))

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._agent_framework == "langgraph"
        assert predictor._chat_config == {"protocol": "hopsworks"}

    def test_explicit_arguments_win(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="langgraph"))

        # Act
        predictor = self._deploy(
            ms, mocker, script, framework="openai_agents", chat_config="openai"
        )

        # Assert
        assert predictor._agent_framework == "openai_agents"
        assert predictor._chat_config == {"protocol": "openai"}

    def test_reads_package_modules(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        (tmp_path / "pyproject.toml").write_text("[project]\nname='p'\n")
        pkg = tmp_path / "src" / "p"
        pkg.mkdir(parents=True)
        (pkg / "app.py").write_text(
            self.AGENT_APP.format(framework="claude_agents").replace(
                "AgentApp(", "protocol.AgentApp("
            )
        )
        mocker.patch(
            "hsml.model_serving._build_and_install_package", return_value="w.py"
        )

        # Act
        predictor = self._deploy(ms, mocker, tmp_path)

        # Assert
        assert predictor._agent_framework == "claude_agents"
        assert predictor._chat_config == {"protocol": "hopsworks"}

    def test_plain_script_gets_custom_framework_and_no_contract(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("class Predict:\n    pass\n")

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._agent_framework == "custom"
        assert predictor._chat_config is None

    def test_redeploy_keeps_stored_framework_and_contract(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # The backend overwrites the framework with whatever arrives, and keeps the stored
        # chat contract only when none is sent.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("from x import AgentApp\napp = AgentApp(name='a')\n")
        existing = mocker.MagicMock()
        existing.predictor.memory = None
        existing.predictor.agent_framework = "llamaindex"

        # Act
        predictor = self._deploy(ms, mocker, script, existing=existing)

        # Assert
        assert predictor._agent_framework == "llamaindex"
        assert predictor._chat_config is None
        existing.save.assert_called_once()

    def test_new_agent_gets_every_memory_tier(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "from langchain_openai import ChatOpenAI\n"
            + self.AGENT_APP.format(framework="langgraph")
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["enabled"] is True
        assert policy["long_term"] is True
        assert policy["search"] == {}
        assert policy["summarize"] == {"provider": "openai"}

    def test_new_agent_without_one_provider_keeps_turns_verbatim(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Two providers in one agent: none is picked to fold with.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "import openai\nimport anthropic.types\n"
            + self.AGENT_APP.format(framework="langgraph")
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["long_term"] is True
        assert policy.get("summarize") is None

    def test_claude_agents_folds_with_anthropic(self, ms, mocker, stub_apis, tmp_path):
        # The framework names the provider, whatever else the agent imports.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "import openai\n" + self.AGENT_APP.format(framework="claude_agents")
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["long_term"] is True
        assert policy["summarize"] == {"provider": "anthropic"}

    def test_claude_agents_in_a_kept_session_folds_nothing(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # The session on HopsFS carries the conversation, so a summary would go unread.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            self.AGENT_APP.format(framework="claude_agents")
            + "\ndef options(ctx):\n    return ctx.claude_session().options\n"
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["long_term"] is True
        assert policy.get("summarize") is None

    def test_an_unrelated_claude_session_attribute_changes_nothing(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Only the handler-context helper of a Claude agent counts.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            self.AGENT_APP.format(framework="openai_agents")
            + "\nclass Holder:\n    def __init__(self):\n        self.claude_session = None\n"
            + "\ndef read(holder):\n    return holder.claude_session\n"
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict()["summarize"] == {"provider": "openai"}

    def test_a_claude_session_run_in_a_thread_folds_nothing(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # The skill's form: the helper handed to to_thread rather than called.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            self.AGENT_APP.format(framework="claude_agents")
            + "\nimport asyncio\n"
            + "\nasync def options(ctx):\n"
            + "    return (await asyncio.to_thread(ctx.claude_session)).options\n"
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict().get("summarize") is None

    def test_a_claude_session_attribute_only_read_changes_nothing(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # A Claude agent on fresh sessions, with an attribute of that name read
        # and never called: it still folds with Anthropic.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            self.AGENT_APP.format(framework="claude_agents")
            + "\ndef read(settings):\n    return settings.claude_session\n"
            + "\nflag = config.claude_session\n"
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict()["summarize"] == {"provider": "anthropic"}

    def test_openai_agents_folds_with_openai(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="openai_agents"))

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict()["summarize"] == {"provider": "openai"}

    @pytest.mark.parametrize(
        "client",
        [
            "from langchain_openai import ChatOpenAI\n"
            "llm = ChatOpenAI(base_url='http://vllm:8000/v1')\n",
            "from openai import AzureOpenAI\n",
            "import os\nimport openai\nurl = os.environ['OPENAI_BASE_URL']\n",
            "from anthropic import AnthropicBedrock\n",
            "import openai\nclient = openai.OpenAI(**{'base_url': 'http://local/v1'})\n",
            "import openai\nconfig = {}\nclient = openai.OpenAI(**config)\n",
            "import openai\nopenai.base_url = 'http://local/v1'\n",
            "import openai\nfrom litellm import completion\n",
        ],
    )
    def test_an_endpoint_of_the_agents_own_gets_no_summarizer(
        self, ms, mocker, stub_apis, tmp_path, client
    ):
        # A summarizer builds its own client for the provider's public API, so
        # it would send the conversation where the agent's own calls do not go.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(client + self.AGENT_APP.format(framework="langgraph"))

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["long_term"] is True
        assert policy.get("summarize") is None

    def test_a_framework_provider_yields_to_litellm_routing(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # openai_agents can run any model through LiteLLM; its framework says
        # nothing about where the calls go then.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "from agents.extensions.models.litellm_model import LitellmModel\n"
            "model = LitellmModel(model='anthropic/claude-sonnet-5-5')\n"
            + self.AGENT_APP.format(framework="openai_agents")
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict().get("summarize") is None

    def test_an_unpacked_call_that_builds_no_client_keeps_the_summarizer(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Fail closed on a client's hidden arguments, not on every ** in the agent.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "import openai\nopts = dict(**{'a': 1})\n"
            + self.AGENT_APP.format(framework="langgraph")
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict()["summarize"] == {"provider": "openai"}

    def test_a_module_that_cannot_be_read_gets_no_summarizer(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # What it holds is unknown, so it may point a client anywhere.
        # Arrange
        (tmp_path / "pyproject.toml").write_text("[project]\nname='p'\n")
        pkg = tmp_path / "p"
        pkg.mkdir()
        (pkg / "app.py").write_text(
            "import openai\n" + self.AGENT_APP.format(framework="langgraph")
        )
        (pkg / "broken.py").write_text("def (:\n")
        mocker.patch(
            "hsml.model_serving._build_and_install_package", return_value="w.py"
        )

        # Act
        predictor = self._deploy(ms, mocker, tmp_path)

        # Assert
        assert predictor._memory.to_dict().get("summarize") is None

    def test_a_module_in_another_encoding_is_read(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # A declared coding is honoured, so its base_url is seen.
        # Arrange
        (tmp_path / "pyproject.toml").write_text("[project]\nname='p'\n")
        pkg = tmp_path / "p"
        pkg.mkdir()
        (pkg / "app.py").write_text(
            "import openai\n" + self.AGENT_APP.format(framework="langgraph")
        )
        (pkg / "client.py").write_bytes(
            "# -*- coding: latin-1 -*-\n# caf\u00e9\nimport openai\n"
            "c = openai.OpenAI(base_url='http://local/v1')\n".encode("latin-1")
        )
        mocker.patch(
            "hsml.model_serving._build_and_install_package", return_value="w.py"
        )

        # Act
        predictor = self._deploy(ms, mocker, tmp_path)

        # Assert
        assert predictor._memory.to_dict().get("summarize") is None

    def test_a_from_import_of_a_provider_module_is_detected(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "from llama_index.llms import openai as llm\n"
            + self.AGENT_APP.format(framework="llamaindex")
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict()["summarize"] == {"provider": "openai"}

    def test_an_aliased_agent_app_is_recognised(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "from hopsworks_agents.protocol import AgentApp as App\n"
            "app = App(name='a', framework='langgraph')\n"
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._agent_framework == "langgraph"
        assert predictor._chat_config == {"protocol": "hopsworks"}
        assert predictor._memory.to_dict()["long_term"] is True

    def test_memory_true_folds_with_the_stored_framework(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # The framework was set in the UI and the code names none: the summary
        # follows what the deployment is saved as.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("from x import AgentApp\napp = AgentApp(name='a')\n")
        existing = mocker.MagicMock()
        existing.predictor.memory = DeploymentMemoryConfig(enabled=False)
        existing.predictor.agent_framework = "claude_agents"

        # Act
        predictor = self._deploy(ms, mocker, script, existing=existing, memory=True)

        # Assert
        assert predictor._agent_framework == "claude_agents"
        assert predictor._memory.to_dict()["summarize"] == {"provider": "anthropic"}

    def test_a_predict_class_agent_from_before_gets_no_policy_on_redeploy(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # A 5.2 agent: no AgentApp, so nothing would read a policy.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("class Predict:\n    pass\n")
        existing = mocker.MagicMock()
        existing.predictor.memory = None
        existing.predictor.agent_framework = None
        untouched = object()
        mocker.patch("hsml.model_serving.Predictor.for_server")
        model_serving.Predictor.for_server.return_value._memory = untouched

        # Act
        predictor = self._deploy_prepared(ms, mocker, script, existing)

        # Assert
        assert predictor._memory is untouched

    def test_a_framework_provider_also_yields_to_an_own_endpoint(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(
            "from openai import AsyncOpenAI\n"
            "client = AsyncOpenAI(base_url='http://vllm:8000/v1')\n"
            + self.AGENT_APP.format(framework="openai_agents")
        )

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._memory.to_dict().get("summarize") is None

    def test_an_agent_app_with_another_chat_contract_gets_the_default(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # The source shows the AgentApp, whatever contract the call names.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="langgraph"))

        # Act
        predictor = self._deploy(ms, mocker, script, chat_config="openai")

        # Assert
        assert predictor._memory.to_dict()["long_term"] is True

    def test_git_agent_on_the_hopsworks_contract_gets_the_default(
        self, ms, mocker, stub_apis
    ):
        # Not read, so nothing says where its model calls go: no summarizer,
        # even for a framework tied to a provider.
        # Act
        predictor = self._deploy(
            ms,
            mocker,
            "agent.py",
            git_url="https://github.com/acme/repo.git",
            git_provider="GitHub",
            framework="openai_agents",
            chat_config="hopsworks",
        )

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["long_term"] is True
        assert policy.get("summarize") is None

    def test_git_agent_that_names_no_contract_gets_no_policy(
        self, ms, mocker, stub_apis
    ):
        # Arrange
        untouched = object()
        mocker.patch("hsml.model_serving.Predictor.for_server")
        model_serving.Predictor.for_server.return_value._memory = untouched
        mocker.patch.object(ms, "get_deployment", return_value=None)

        # Act
        ms.deploy_agent(
            entry="agent.py",
            name="myagent",
            git_url="https://github.com/acme/repo.git",
            git_provider="GitHub",
            framework="langgraph",
        )

        # Assert
        predictor = model_serving.Predictor.for_server.return_value
        assert predictor._memory is untouched

    def test_memory_true_applies_the_default_on_a_redeploy(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Omitted, a redeploy keeps a policy that was switched off; asked for
        # by name, the default replaces it.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="openai_agents"))
        existing = mocker.MagicMock()
        existing.predictor.memory = DeploymentMemoryConfig(enabled=False)

        # Act
        predictor = self._deploy(ms, mocker, script, existing=existing, memory=True)

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["enabled"] is True
        assert policy["long_term"] is True
        assert policy["summarize"] == {"provider": "openai"}

    def test_redeploy_keeps_a_policy_that_was_switched_off(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="openai_agents"))
        stored = DeploymentMemoryConfig(enabled=False)
        existing = mocker.MagicMock()
        existing.predictor.memory = stored

        # Act
        predictor = self._deploy(ms, mocker, script, existing=existing)

        # Assert
        assert predictor._memory is stored

    def test_memory_false_deploys_without_memory(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="langgraph"))

        # Act
        self._deploy(ms, mocker, script, memory=False)

        # Assert
        sent = model_serving.Predictor.for_server.call_args.kwargs["memory"]
        assert sent.to_dict()["enabled"] is False

    def test_explicit_memory_is_not_replaced(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="langgraph"))
        policy = {"enabled": True, "long_term": False}

        # Act
        self._deploy(ms, mocker, script, memory=policy)

        # Assert
        assert model_serving.Predictor.for_server.call_args.kwargs["memory"] is policy

    def test_redeploy_of_an_agent_without_a_policy_gets_the_default(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Nothing stored is nobody having decided, on a redeploy as on a first
        # deploy; a policy that switches memory off is stored, and kept.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework="langgraph"))
        existing = mocker.MagicMock()
        existing.predictor.memory = None

        # Act
        predictor = self._deploy(ms, mocker, script, existing=existing)

        # Assert
        policy = predictor._memory.to_dict()
        assert policy["enabled"] is True
        assert policy["long_term"] is True

    def test_plain_script_gets_no_memory_policy(self, ms, mocker, stub_apis, tmp_path):
        # The policy is read by AgentApp, so an agent without one is sent none.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("class Predict:\n    pass\n")
        untouched = object()
        mocker.patch("hsml.model_serving.Predictor.for_server")
        model_serving.Predictor.for_server.return_value._memory = untouched

        # Act
        predictor = self._deploy_prepared(ms, mocker, script, None)

        # Assert
        assert predictor._memory is untouched

    def test_public_card_is_sent(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")

        # Act
        predictor = self._deploy(ms, mocker, script, public_card=True)

        # Assert
        assert predictor._a2a_public_card is True

    def test_a_new_agent_without_public_card_says_nothing(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._a2a_public_card is None

    def test_redeploy_keeps_the_stored_public_card(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Omitted on a redeploy, the switch goes as null and the backend keeps
        # the stored value, so a public card is not turned off.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")
        existing = mocker.MagicMock()
        existing.predictor.memory = None
        existing.predictor.a2a_public_card = True

        # Act
        predictor = self._deploy(ms, mocker, script, existing=existing)

        # Assert
        assert predictor._a2a_public_card is None

    def test_redeploy_can_turn_the_public_card_off(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")
        existing = mocker.MagicMock()
        existing.predictor.memory = None
        existing.predictor.a2a_public_card = True

        # Act
        predictor = self._deploy(
            ms, mocker, script, existing=existing, public_card=False
        )

        # Assert
        assert predictor._a2a_public_card is False

    def test_redeploy_of_an_agent_without_a_framework_records_custom(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # The framework is what tells an agent from a plain Python endpoint, so an agent
        # deployed before it was always set gets one on its next deploy_agent.
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("from x import AgentApp\napp = AgentApp(name='a')\n")
        existing = mocker.MagicMock()
        existing.predictor.memory = None
        existing.predictor.agent_framework = None

        # Act
        predictor = self._deploy(ms, mocker, script, existing=existing)

        # Assert
        assert predictor._agent_framework == "custom"
        existing.save.assert_called_once()

    def test_git_source_is_not_read(self, ms, mocker, stub_apis):
        # Act
        predictor = self._deploy(
            ms,
            mocker,
            "agent.py",
            git_url="https://github.com/acme/repo.git",
            git_provider="GitHub",
        )

        # Assert
        assert predictor._agent_framework == "custom"
        assert predictor._chat_config is None

    @pytest.mark.parametrize(
        ("literal", "stored"),
        [
            ("claude-agent-sdk", "claude_agents"),
            ("OpenAI-Agents", "openai_agents"),
            # AgentApp runs an unknown name as custom, and the backend refuses it.
            ("crewai", "custom"),
        ],
    )
    def test_a_literal_is_recorded_as_the_backend_spells_it(
        self, ms, mocker, stub_apis, tmp_path, literal, stored
    ):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text(self.AGENT_APP.format(framework=literal))

        # Act
        predictor = self._deploy(ms, mocker, script)

        # Assert
        assert predictor._agent_framework == stored

    def test_an_explicit_alias_is_resolved(self, ms, mocker, stub_apis, tmp_path):
        # Arrange
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")

        # Act
        predictor = self._deploy(ms, mocker, script, framework="Claude-Agents")

        # Assert
        assert predictor._agent_framework == "claude_agents"

    def _package(self, tmp_path, mocker, files):
        (tmp_path / "pyproject.toml").write_text("[project]\nname='p'\n")
        for relpath, framework in files.items():
            path = tmp_path / relpath
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(self.AGENT_APP.format(framework=framework))
        mocker.patch(
            "hsml.model_serving._build_and_install_package", return_value="w.py"
        )

    def test_package_scan_skips_examples_tests_and_venvs(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange: examples/ sorts before src/ and must not decide the framework.
        self._package(
            tmp_path,
            mocker,
            {
                "examples/demo.py": "langgraph",
                "tests/test_app.py": "llamaindex",
                "myenv/lib/site.py": "openai_agents",
                "src/p/app.py": "claude_agents",
            },
        )
        (tmp_path / "myenv" / "pyvenv.cfg").write_text("home = /usr\n")

        # Act
        predictor = self._deploy(ms, mocker, tmp_path)

        # Assert
        assert predictor._agent_framework == "claude_agents"

    def test_package_with_disagreeing_literals_records_none(
        self, ms, mocker, stub_apis, tmp_path
    ):
        # Arrange
        self._package(
            tmp_path,
            mocker,
            {"src/p/a.py": "langgraph", "src/p/b.py": "claude_agents"},
        )

        # Act
        predictor = self._deploy(ms, mocker, tmp_path)

        # Assert
        assert predictor._agent_framework == "custom"
        assert predictor._chat_config == {"protocol": "hopsworks"}


class TestWorkloadLlmClient:
    NO_LLM = "No LLM is configured for this project: ask a Data Owner of the project to set the project default model in Project settings > LLM Gateway, or a cluster admin to set the cluster default model."

    @pytest.fixture
    def workload_env(self, monkeypatch):
        monkeypatch.setenv(
            "HOPSWORKS_LLM_OPENAI_BASE_URL", "http://istio.example.com/v1/ns/v1"
        )
        monkeypatch.setenv("HOPSWORKS_LLM_MODEL", "mymodel")
        monkeypatch.setenv("SERVING_API_KEY", "key.secret")

    def test_builds_the_client_from_the_environment(
        self, ms, mocker, stub_openai, main_client, workload_env
    ):
        get_models = mocker.patch.object(ms._serving_api, "_get_llm_gateway")

        llm_client, model = ms.get_workload_llm_client(timeout=3)

        assert model == "mymodel"
        assert llm_client.kwargs["base_url"] == "http://istio.example.com/v1/ns/v1"
        assert llm_client.kwargs["api_key"] == "key.secret"
        assert llm_client.kwargs["timeout"] == 3
        get_models.assert_not_called()

    @pytest.mark.parametrize(
        "missing", ["HOPSWORKS_LLM_OPENAI_BASE_URL", "HOPSWORKS_LLM_MODEL"]
    )
    def test_refuses_without_the_llm_variables(
        self, ms, monkeypatch, workload_env, missing
    ):
        monkeypatch.delenv(missing)

        with pytest.raises(ModelServingException) as error:
            ms.get_workload_llm_client()

        assert "HOPSWORKS_LLM_OPENAI_BASE_URL or HOPSWORKS_LLM_MODEL" in str(
            error.value
        )

    def test_refuses_without_the_serving_api_key(self, ms, monkeypatch, workload_env):
        monkeypatch.delenv("SERVING_API_KEY")

        with pytest.raises(ModelServingException, match="SERVING_API_KEY"):
            ms.get_workload_llm_client()

    def test_default_model_needs_a_routable_default(
        self, ms, mocker, monkeypatch, workload_env
    ):
        monkeypatch.setenv("HOPSWORKS_LLM_MODEL", "default")
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_gateway",
            return_value={"available": True, "items": [], "defaultRoutable": False},
        )

        with pytest.raises(ModelServingException) as error:
            ms.get_workload_llm_client()

        assert str(error.value).endswith(self.NO_LLM)

    def test_default_model_set_but_not_routable(
        self, ms, mocker, monkeypatch, workload_env
    ):
        monkeypatch.setenv("HOPSWORKS_LLM_MODEL", "default")
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_gateway",
            return_value={
                "defaultModel": {"source": "SHARED", "id": "owner/qwen"},
                "defaultRoutable": False,
            },
        )

        with pytest.raises(ModelServingException) as error:
            ms.get_workload_llm_client()

        assert "The default LLM of this project is unavailable" in str(error.value)

    @pytest.mark.parametrize(
        ("state", "expected"),
        [
            ({"available": False}, "not published on this cluster"),
            ({"enabled": False}, "switched off for this project"),
            ({"reservedDeployment": "v1"}, "while the deployment v1 is started"),
            (
                {"defaultModel": {"source": "EXTERNAL", "id": "openai/gpt-5"}},
                "the external model openai/gpt-5, cannot be called",
            ),
        ],
    )
    def test_default_model_not_routable_names_the_cause(
        self, ms, mocker, monkeypatch, workload_env, state, expected
    ):
        monkeypatch.setenv("HOPSWORKS_LLM_MODEL", "default")
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_gateway",
            return_value={
                "defaultModel": {"source": "PROJECT", "id": "qwen"},
                "defaultRoutable": False,
                **state,
            },
        )

        with pytest.raises(ModelServingException) as error:
            ms.get_workload_llm_client()

        assert expected in str(error.value)
        assert "deployment is not running" not in str(error.value)

    def test_default_model_with_a_routable_default(
        self, ms, mocker, monkeypatch, stub_openai, main_client, workload_env
    ):
        monkeypatch.setenv("HOPSWORKS_LLM_MODEL", "default")
        mocker.patch.object(
            ms._serving_api,
            "_get_llm_gateway",
            return_value={"defaultRoutable": True},
        )

        _, model = ms.get_workload_llm_client()

        assert model == "default"

    def test_refuses_to_override_the_api_key(
        self, ms, stub_openai, main_client, workload_env
    ):
        with pytest.raises(ValueError, match="api_key"):
            ms.get_workload_llm_client(api_key="x")

    def test_deploy_agent_refuses_an_invalid_llm_before_any_write(
        self, ms, mocker, stub_apis, tmp_path
    ):
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")
        requirements = tmp_path / "requirements.txt"
        requirements.write_text("requests\n")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        ds_api, env_api, env = stub_apis

        with pytest.raises(ValueError, match="llm needs an id"):
            ms.deploy_agent(
                entry=str(script),
                name="myagent",
                requirements=str(requirements),
                llm={"source": "PROJECT"},
            )

        env_api.get_environment.assert_not_called()
        env_api.create_environment.assert_not_called()
        ds_api.upload.assert_not_called()
        env.install_requirements.assert_not_called()

    def test_deploy_agent_forwards_llm(self, ms, mocker, stub_apis, tmp_path):
        script = tmp_path / "agent.py"
        script.write_text("print('hi')")
        mocker.patch.object(ms, "get_deployment", return_value=None)
        mock_for_server = mocker.patch("hsml.model_serving.Predictor.for_server")
        pick = {"source": "PROJECT", "id": "mymodel"}

        ms.deploy_agent(entry=str(script), name="myagent", llm=pick)

        assert mock_for_server.call_args.kwargs["llm"] == pick
