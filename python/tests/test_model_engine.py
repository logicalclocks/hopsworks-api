#
#   Copyright 2024 Hopsworks AB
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

import errno
import json
import os
import shutil

import pytest
import requests
from hopsworks_common.client.exceptions import RestAPIError
from hsml import model as model_mod
from hsml.engine import model_engine


def _make_model(mocker, project_name="proj", name="mymodel", version=1, model_id=10):
    m = mocker.MagicMock()
    m.project_name = project_name
    m.name = name
    m.version = version
    m.id = model_id
    return m


def _leaf(base, model_id=10):
    """Cache leaf path for the default model: {base}/proj/mymodel/1/{id}."""
    return os.path.join(base, "proj", "mymodel", "1", str(model_id))


class TestModelCacheBaseDirs:
    def test_order_and_default_locations(self, mocker):
        # Arrange - use os.path so expectations hold on POSIX and Windows alike
        default = os.path.abspath(os.path.join("anytmp", "hopsworks", "models"))
        home = os.path.abspath("anyhome")
        work = os.path.abspath("anywork")
        mocker.patch(
            "hsml.engine.model_engine.constants.MODEL_REGISTRY.MODEL_CACHE_DIR_DEFAULT",
            default,
        )
        mocker.patch("os.path.expanduser", return_value=home)
        mocker.patch("os.getcwd", return_value=work)

        # Act
        bases = model_engine._model_cache_base_dirs()

        # Assert
        assert bases == [
            os.path.abspath(default),
            os.path.abspath(os.path.join(home, ".hopsworks", "cache", "models")),
            os.path.abspath(os.path.join(work, ".hopsworks_cache", "models")),
        ]

    def test_deduplicates_overlapping_locations(self, mocker):
        # Arrange - the temp default points at the same place as the CWD base,
        # so they should collapse to a single entry.
        work = os.path.abspath("anywork")
        dup = os.path.join(work, ".hopsworks_cache", "models")
        mocker.patch(
            "hsml.engine.model_engine.constants.MODEL_REGISTRY.MODEL_CACHE_DIR_DEFAULT",
            dup,
        )
        mocker.patch("os.path.expanduser", return_value=os.path.abspath("anyhome"))
        mocker.patch("os.getcwd", return_value=work)

        # Act
        bases = model_engine._model_cache_base_dirs()

        # Assert - the duplicate path appears only once; home base remains
        assert len(bases) == 2
        assert bases.count(os.path.abspath(dup)) == 1


class TestModelEngineDownload:
    def test_returns_existing_valid_cache_without_downloading(self, mocker, tmp_path):
        # Arrange
        base = str(tmp_path / "tmp")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        cache_path = _leaf(base)
        os.makedirs(cache_path)
        with open(os.path.join(cache_path, "model.pkl"), "w") as f:
            f.write("x")
        with open(os.path.join(cache_path, ".download_complete"), "w") as f:
            f.write("done")
        download_spy = mocker.patch.object(
            model_engine.ModelEngine, "_download_model_files"
        )

        # Act
        result = eng._download(m)

        # Assert
        assert result == cache_path
        download_spy.assert_not_called()

    def test_falls_back_to_next_location_on_disk_full(self, mocker, tmp_path):
        # Arrange
        base1 = str(tmp_path / "tmp")
        base2 = str(tmp_path / "home")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs",
            return_value=[base1, base2],
        )
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)

        def fake_download(model_instance, local_path):
            if local_path.startswith(base1):
                raise OSError(errno.ENOSPC, "No space left on device")
            with open(os.path.join(local_path, "model.pkl"), "w") as f:
                f.write("x")

        mocker.patch.object(
            model_engine.ModelEngine,
            "_download_model_files",
            side_effect=fake_download,
        )

        # Act
        result = eng._download(m)

        # Assert - second location used, first cleaned up, marker written
        assert result == _leaf(base2)
        assert os.path.exists(os.path.join(result, ".download_complete"))
        assert not os.path.exists(_leaf(base1))

    def test_falls_back_on_permission_error(self, mocker, tmp_path):
        # Arrange
        base1 = str(tmp_path / "tmp")
        base2 = str(tmp_path / "home")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs",
            return_value=[base1, base2],
        )
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)

        def fake_download(model_instance, local_path):
            if local_path.startswith(base1):
                raise PermissionError(errno.EACCES, "Permission denied")
            with open(os.path.join(local_path, "model.pkl"), "w") as f:
                f.write("x")

        mocker.patch.object(
            model_engine.ModelEngine,
            "_download_model_files",
            side_effect=fake_download,
        )

        # Act
        result = eng._download(m)

        # Assert
        assert result == _leaf(base2)

    def test_raises_when_all_locations_fail(self, mocker, tmp_path):
        # Arrange
        base1 = str(tmp_path / "tmp")
        base2 = str(tmp_path / "home")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs",
            return_value=[base1, base2],
        )
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        mocker.patch.object(
            model_engine.ModelEngine,
            "_download_model_files",
            side_effect=OSError(errno.ENOSPC, "No space left on device"),
        )

        # Act / Assert
        with pytest.raises(OSError) as exc:
            eng._download(m)
        assert exc.value.errno == errno.ENOSPC

    def test_explicit_local_path_does_not_fall_back(self, mocker, tmp_path):
        # Arrange
        local_path = str(tmp_path / "explicit")
        base_dirs_spy = mocker.patch("hsml.engine.model_engine._model_cache_base_dirs")
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        mocker.patch.object(
            model_engine.ModelEngine,
            "_download_model_files",
            side_effect=PermissionError(errno.EACCES, "Permission denied"),
        )

        # Act / Assert - the user's chosen path is honoured, no cache fallback
        with pytest.raises(PermissionError):
            eng._download(m, local_path=local_path)
        base_dirs_spy.assert_not_called()

    def test_explicit_local_path_success(self, mocker, tmp_path):
        # Arrange
        local_path = str(tmp_path / "explicit")
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        download_spy = mocker.patch.object(
            model_engine.ModelEngine, "_download_model_files"
        )

        # Act
        result = eng._download(m, local_path=local_path)

        # Assert - dir created, files downloaded, no completion marker for explicit paths
        assert result == local_path
        assert os.path.isdir(local_path)
        download_spy.assert_called_once_with(m, local_path)
        assert not os.path.exists(os.path.join(local_path, ".download_complete"))

    def test_explicit_local_path_keeps_existing_files(self, mocker, tmp_path):
        # Arrange - an explicit path may hold unrelated files; they must survive
        local_path = str(tmp_path / "explicit")
        os.makedirs(local_path)
        with open(os.path.join(local_path, "keep.txt"), "w") as f:
            f.write("keep")
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        mocker.patch.object(model_engine.ModelEngine, "_download_model_files")

        # Act
        eng._download(m, local_path=local_path)

        # Assert - the user's pre-existing file is not wiped
        assert os.path.exists(os.path.join(local_path, "keep.txt"))

    def test_cleans_stale_incomplete_cache_before_download(self, mocker, tmp_path):
        # Arrange - a cache dir with stale files but no completion marker
        base = str(tmp_path / "tmp")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        cache_path = _leaf(base)
        os.makedirs(cache_path)
        with open(os.path.join(cache_path, "stale.txt"), "w") as f:
            f.write("old")

        def fake_download(model_instance, local_path):
            with open(os.path.join(local_path, "model.pkl"), "w") as f:
                f.write("x")

        mocker.patch.object(
            model_engine.ModelEngine,
            "_download_model_files",
            side_effect=fake_download,
        )

        # Act
        result = eng._download(m)

        # Assert - stale file removed, fresh download present and marked complete
        assert result == cache_path
        assert not os.path.exists(os.path.join(cache_path, "stale.txt"))
        assert os.path.exists(os.path.join(cache_path, "model.pkl"))
        assert os.path.exists(os.path.join(cache_path, ".download_complete"))

    def test_cache_not_owned_is_neither_reused_nor_overwritten(self, mocker, tmp_path):
        # Arrange - a complete-looking cache dir that belongs to another user
        base = str(tmp_path / "tmp")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        cache_path = _leaf(base)
        os.makedirs(cache_path)
        with open(os.path.join(cache_path, ".download_complete"), "w") as f:
            f.write("done")
        with open(os.path.join(cache_path, "model.pkl"), "w") as f:
            f.write("planted")
        mocker.patch.object(
            model_engine.ModelEngine,
            "_is_path_owned_by_current_user",
            return_value=False,
        )
        download_spy = mocker.patch.object(
            model_engine.ModelEngine, "_download_model_files"
        )

        # Act / Assert - not reused as valid, and not overwritten (we don't own it)
        with pytest.raises(PermissionError):
            eng._download(m)
        download_spy.assert_not_called()
        assert os.path.exists(os.path.join(cache_path, "model.pkl"))

    def test_cache_dir_created_with_owner_only_permissions(self, mocker, tmp_path):
        # Arrange
        base = str(tmp_path / "tmp")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        eng = model_engine.ModelEngine()
        m = _make_model(mocker)
        mocker.patch.object(model_engine.ModelEngine, "_download_model_files")

        # Act
        result = eng._download(m)

        # Assert - owner-only permissions (POSIX only)
        if hasattr(os, "getuid"):
            assert oct(os.stat(result).st_mode & 0o777) == oct(0o700)

    def test_recreated_model_version_invalidates_cache(self, mocker, tmp_path):
        # Arrange - a complete cache for an older id of the same name+version
        base = str(tmp_path / "tmp")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        eng = model_engine.ModelEngine()
        old_cache = _leaf(base, model_id=10)
        os.makedirs(old_cache)
        with open(os.path.join(old_cache, "model.pkl"), "w") as f:
            f.write("old")
        with open(os.path.join(old_cache, ".download_complete"), "w") as f:
            f.write("done")

        def fake_download(model_instance, local_path):
            with open(os.path.join(local_path, "model.pkl"), "w") as f:
                f.write("new")

        download_spy = mocker.patch.object(
            model_engine.ModelEngine,
            "_download_model_files",
            side_effect=fake_download,
        )

        # The model version was recreated: same name/version, new backend id.
        recreated = _make_model(mocker, model_id=11)

        # Act
        result = eng._download(recreated)

        # Assert - fresh dir for the new id, re-downloaded, stale id pruned
        assert result == _leaf(base, model_id=11)
        download_spy.assert_called_once()
        assert not os.path.exists(old_cache)
        with open(os.path.join(result, "model.pkl")) as f:
            assert f.read() == "new"


def _seed_cache(base, layout):
    """Create {base}/{project}/{model}/{version} dirs from a nested layout."""
    for project, models in layout.items():
        for model_name, versions in models.items():
            for version in versions:
                os.makedirs(os.path.join(base, project, model_name, str(version)))


class TestModelClearCache:
    def test_clear_all(self, mocker, tmp_path):
        base = str(tmp_path / "cache")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        _seed_cache(base, {"p1": {"m1": [1, 2], "m2": [1]}, "p2": {"m3": [1]}})

        removed = model_mod.Model.clear_cache()

        assert removed == 4
        assert not os.path.exists(base)

    def test_clear_project_scope(self, mocker, tmp_path):
        base = str(tmp_path / "cache")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        _seed_cache(base, {"p1": {"m1": [1, 2], "m2": [1]}, "p2": {"m3": [1]}})

        removed = model_mod.Model.clear_cache(project_name="p1")

        assert removed == 3
        assert not os.path.exists(os.path.join(base, "p1"))
        assert os.path.exists(os.path.join(base, "p2"))

    def test_clear_model_scope(self, mocker, tmp_path):
        base = str(tmp_path / "cache")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        _seed_cache(base, {"p1": {"m1": [1, 2], "m2": [1]}})

        removed = model_mod.Model.clear_cache(project_name="p1", model_name="m1")

        assert removed == 2
        assert not os.path.exists(os.path.join(base, "p1", "m1"))
        assert os.path.exists(os.path.join(base, "p1", "m2"))

    def test_clear_version_scope(self, mocker, tmp_path):
        base = str(tmp_path / "cache")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        _seed_cache(base, {"p1": {"m1": [1, 2]}})

        removed = model_mod.Model.clear_cache(
            project_name="p1", model_name="m1", version=1
        )

        assert removed == 1
        assert not os.path.exists(os.path.join(base, "p1", "m1", "1"))
        assert os.path.exists(os.path.join(base, "p1", "m1", "2"))

    def test_clear_nonexistent_returns_zero(self, mocker, tmp_path):
        base = str(tmp_path / "cache")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        _seed_cache(base, {"p1": {"m1": [1]}})

        assert model_mod.Model.clear_cache(project_name="missing") == 0

    def test_clear_sums_across_multiple_bases(self, mocker, tmp_path):
        base1 = str(tmp_path / "tmp")
        base2 = str(tmp_path / "home")
        mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs",
            return_value=[base1, base2],
        )
        _seed_cache(base1, {"p1": {"m1": [1]}})
        _seed_cache(base2, {"p1": {"m1": [1, 2]}})

        removed = model_mod.Model.clear_cache(project_name="p1", model_name="m1")

        assert removed == 3

    def test_model_name_without_project_raises(self):
        with pytest.raises(ValueError, match="model_name requires project_name"):
            model_mod.Model.clear_cache(model_name="m1")

    def test_version_without_model_raises(self):
        with pytest.raises(ValueError, match="version requires"):
            model_mod.Model.clear_cache(project_name="p1", version=1)

    def test_invalid_combination_does_not_delete(self, mocker, tmp_path):
        base = str(tmp_path / "cache")
        base_dirs_spy = mocker.patch(
            "hsml.engine.model_engine._model_cache_base_dirs", return_value=[base]
        )
        _seed_cache(base, {"p1": {"m1": [1]}})

        with pytest.raises(ValueError):
            model_mod.Model.clear_cache(model_name="m1")

        # Validation happens before any filesystem access, nothing is removed.
        base_dirs_spy.assert_not_called()
        assert os.path.exists(os.path.join(base, "p1", "m1", "1"))


class TestReadJson:
    def _engine(self, mocker):
        mocker.patch("hsml.engine.model_engine.dataset_api.DatasetApi")
        mocker.patch("hsml.engine.model_engine.model_api.ModelApi")
        mocker.patch("hsml.engine.model_engine.local_engine.LocalEngine")
        return model_engine.ModelEngine()

    def test_reads_over_rest_without_the_local_engine(self, mocker):
        engine = self._engine(mocker)
        engine._dataset_api.path_exists.return_value = True
        engine._dataset_api.read_content.return_value = mocker.Mock(
            content=b'{"input_schema": {}}'
        )
        model = _make_model(mocker)

        assert engine._read_json(model, "model_schema.json") == {"input_schema": {}}
        engine._dataset_api.read_content.assert_called_once_with(
            f"{model.version_path}/model_schema.json"
        )
        engine._engine._download.assert_not_called()

    def test_missing_file_reads_nothing(self, mocker):
        engine = self._engine(mocker)
        engine._dataset_api.path_exists.return_value = False

        assert engine._read_json(_make_model(mocker), "input_example.json") is None
        engine._dataset_api.read_content.assert_not_called()


def refusal(status, code=None):
    """An error answer of Hopsworks, or of a gateway in front of it when it has no code."""
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps({"errorCode": code} if code else {}).encode()
    return RestAPIError("url", response)


class TestSaveKeepsTheUsersFiles:
    """A save moves model files that lie on HopsFS. HopsFS is a folder here, so each test reads where the files are."""

    @pytest.fixture
    def hopsfs(self, tmp_path):
        model = tmp_path / "Projects/demo/Resources/churn/model"
        (model / "weights").mkdir(parents=True)
        (model / "weights/part-0").write_text("w")
        (model / "config.json").write_text("c")
        (tmp_path / "Projects/demo/Models/churn").mkdir(parents=True)
        return tmp_path

    @pytest.fixture
    def engine(self, mocker, hopsfs):
        def at(path):
            path = str(path)
            return hopsfs / (
                path.lstrip("/")
                if path.startswith("/Projects/")
                else f"Projects/demo/{path}"
            )

        def move(source, destination):
            assert at(source).exists() and not at(destination).exists()
            at(source).rename(at(destination))

        client = mocker.patch(
            "hsml.engine.model_engine.client._get_instance"
        ).return_value
        client._project_name = client._project_backing_name = "demo"
        mocker.patch("hsml.engine.model_engine.util._validate_metrics")
        engine = model_engine.ModelEngine()
        files = engine._dataset_api = mocker.Mock()
        files.path_exists.side_effect = lambda path: at(path).exists()

        def get(path):
            if not at(path).exists():
                raise refusal(400, 110018)
            return {
                "attributes": {
                    "path": f"/Projects/demo/{path}",
                    "dir": at(path).is_dir(),
                }
            }

        files.get.side_effect = get
        files._list_dataset_path.side_effect = lambda path, *_, **__: (
            2,
            [
                mocker.Mock(path=f"/Projects/demo/{path}/{p.name}", dir=p.is_dir())
                for p in sorted(at(path).iterdir())
            ],
        )
        files.rm.side_effect = lambda path: shutil.rmtree(at(path))
        engine._engine = mocker.Mock()

        def mkdir(path):
            if at(path).exists():
                raise refusal(400, 110047)
            at(path).mkdir()

        engine._engine._mkdir.side_effect = mkdir
        engine._engine._move.side_effect = move
        engine._model_api = mocker.Mock()
        engine._model_api._get.return_value = None
        engine._model_api._put.side_effect = lambda model, _: model
        mocker.patch.object(
            engine, "_set_model_version", side_effect=lambda model, *_: model
        )
        mocker.patch.object(
            engine, "_upload_additional_resources", side_effect=lambda model: model
        )
        mocker.patch.object(
            engine, "_poll_model_available", side_effect=lambda model, _: model
        )
        return engine

    @pytest.fixture
    def model(self, mocker):
        folder = "/Projects/demo/Models/churn/1"
        return mocker.Mock(
            _name="churn",
            version=1,
            shared_registry_project_name=None,
            version_path=folder,
            model_files_path=f"{folder}/Files",
            get_url=lambda: "https://hopsworks/churn/1",
        )

    @staticmethod
    def files(folder):
        return sorted(
            str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_file()
        )

    ALL = ["config.json", "weights/part-0"]

    @pytest.mark.parametrize("path", ["Resources/churn/model", "/hopsfs"])
    @pytest.mark.parametrize("error", [TypeError("UUID"), KeyboardInterrupt()])
    @pytest.mark.parametrize("step", ["_upload_additional_resources", "_put"])
    def test_a_save_that_fails_moves_them_back(
        self, engine, model, hopsfs, mocker, path, error, step
    ):
        if path == "/hopsfs":
            path = f"{hopsfs}/Projects/demo/Resources/churn/model"
            mocker.patch(
                "hsml.engine.model_engine._normalize_hopsfs_mount_path",
                return_value="Resources/churn/model",
            )
        owner = engine if step == "_upload_additional_resources" else engine._model_api
        getattr(owner, step).side_effect = error

        with pytest.raises(type(error)):
            engine._save(model, path)

        assert self.files(hopsfs / "Projects/demo/Resources/churn/model") == self.ALL
        assert not (hopsfs / "Projects/demo/Models/churn/1").exists()

    def test_a_move_that_stops_half_way_moves_the_first_back(
        self, engine, model, hopsfs
    ):
        move = engine._engine._move.side_effect

        def second_fails(source, destination):
            if source.endswith("/weights"):
                raise OSError("namenode")
            move(source, destination)

        engine._engine._move.side_effect = second_fails

        with pytest.raises(OSError, match="namenode"):
            engine._save(model, "Resources/churn/model")

        assert self.files(hopsfs / "Projects/demo/Resources/churn/model") == self.ALL

    @pytest.mark.parametrize(
        "error", [KeyboardInterrupt(), refusal(504), ConnectionError("reset")]
    )
    @pytest.mark.parametrize("lands", ["before", "after", "never"])
    def test_a_move_without_an_answer_keeps_the_folder(
        self, engine, model, hopsfs, error, lands
    ):
        """Hopsworks may end the move before the save looks, after it is over, or never."""
        move, late = engine._engine._move.side_effect, []

        def unanswered(source, destination):
            if source.endswith("/config.json"):
                if lands == "before":
                    move(source, destination)
                late.append((source, destination))
                raise error
            move(source, destination)

        engine._engine._move.side_effect = unanswered

        with pytest.raises(type(error)):
            engine._save(model, "Resources/churn/model")
        if lands == "after":
            move(*late[0])

        engine._dataset_api.rm.assert_not_called()
        source = self.files(hopsfs / "Projects/demo/Resources/churn/model")
        registry = self.files(hopsfs / "Projects/demo/Models/churn/1/Files")
        assert sorted(source + registry) == self.ALL
        assert registry == (["config.json"] if lands == "after" else [])

    def test_a_refused_move_leaves_no_folder(self, engine, model, hopsfs):
        engine._engine._move.side_effect = refusal(403, 110050)

        with pytest.raises(RestAPIError):
            engine._save(model, "Resources/churn/model")

        assert self.files(hopsfs / "Projects/demo/Resources/churn/model") == self.ALL
        assert not (hopsfs / "Projects/demo/Models/churn/1").exists()

    @pytest.mark.parametrize(
        "answer", [refusal(500, 120000), refusal(401, 200003), refusal(500)]
    )
    def test_an_error_is_no_proof_that_a_file_is_not_there(
        self, engine, model, hopsfs, answer
    ):
        get = engine._dataset_api.get.side_effect
        engine._dataset_api.get.side_effect = lambda path: (
            get(path) if "Models" not in path else (_ for _ in ()).throw(answer)
        )
        engine._model_api._put.side_effect = TypeError("UUID")

        with pytest.raises(RestAPIError):
            engine._save(model, "Resources/churn/model")

        assert self.files(hopsfs / "Projects/demo/Models/churn/1/Files") == self.ALL

    def test_a_folder_that_cannot_be_removed_does_not_hide_the_error(
        self, engine, model, hopsfs, capsys
    ):
        engine._model_api._put.side_effect = TypeError("UUID")
        engine._dataset_api.rm.side_effect = refusal(500)

        with pytest.raises(TypeError, match="UUID"):
            engine._save(model, "Resources/churn/model")

        assert "Could not remove" in capsys.readouterr().out
        assert self.files(hopsfs / "Projects/demo/Resources/churn/model") == self.ALL

    def test_a_version_that_another_save_took_keeps_its_folder(
        self, engine, model, hopsfs
    ):
        theirs = hopsfs / "Projects/demo/Models/churn/1/Files"
        theirs.mkdir(parents=True)
        (theirs / "weights").write_text("theirs")

        with pytest.raises(RestAPIError):
            engine._save(model, "Resources/churn/model")

        assert (theirs / "weights").read_text() == "theirs"
        assert self.files(hopsfs / "Projects/demo/Resources/churn/model") == self.ALL

    @pytest.mark.parametrize("moved_first", [True, False])
    def test_a_move_back_that_is_cut_leaves_each_file_in_one_place(
        self, engine, model, hopsfs, capsys, moved_first
    ):
        engine._upload_additional_resources.side_effect = TypeError("UUID")
        move, calls = engine._engine._move.side_effect, []

        def cut_on_the_way_back(source, destination):
            calls.append(source)
            if len(calls) < 3:
                return move(source, destination)
            if moved_first:
                move(source, destination)
            raise KeyboardInterrupt

        engine._engine._move.side_effect = cut_on_the_way_back

        with pytest.raises(KeyboardInterrupt):
            engine._save(model, "Resources/churn/model")

        source = self.files(hopsfs / "Projects/demo/Resources/churn/model")
        registry = self.files(hopsfs / "Projects/demo/Models/churn/1/Files")
        assert sorted(source + registry) == self.ALL
        assert source == (["weights/part-0"] if moved_first else [])
        assert (
            "not in 'Resources/churn/model' is in '/Projects/demo/Models/churn/1/Files'"
            in capsys.readouterr().out
        )

    def test_files_that_cannot_go_back_stay_in_the_registry(
        self, engine, model, hopsfs
    ):
        def refuse(*_):
            # The user wrote the file again while the save ran.
            (hopsfs / "Projects/demo/Resources/churn/model/config.json").write_text(
                "new"
            )
            raise TypeError("UUID")

        engine._upload_additional_resources.side_effect = refuse

        with pytest.raises(AssertionError):
            engine._save(model, "Resources/churn/model")

        registry = hopsfs / "Projects/demo/Models/churn/1/Files"
        assert (registry / "config.json").read_text() == "c"
        source = hopsfs / "Projects/demo/Resources/churn/model"
        assert (source / "config.json").read_text() == "new"

    def test_a_registered_model_keeps_its_files_when_the_wait_is_interrupted(
        self, engine, model, hopsfs
    ):
        engine._poll_model_available.side_effect = KeyboardInterrupt

        with pytest.raises(KeyboardInterrupt):
            engine._save(model, "Resources/churn/model")

        assert self.files(hopsfs / "Projects/demo/Models/churn/1/Files") == self.ALL

    def test_a_save_that_works_leaves_the_files_in_the_registry(
        self, engine, model, hopsfs
    ):
        engine._save(model, "Resources/churn/model")

        assert self.files(hopsfs / "Projects/demo/Models/churn/1/Files") == self.ALL
        assert self.files(hopsfs / "Projects/demo/Resources/churn/model") == []
