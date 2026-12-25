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
import multiprocessing
import os
import shutil
import sys
import time
from types import SimpleNamespace

import pytest
from hopsworks_common.client.exceptions import ModelRegistryException
from hsml import model as model_mod
from hsml.engine import model_engine, serving_engine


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
        with open(os.path.join(cache_path, model_engine._CACHE_MARKER), "w") as f:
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
        assert os.path.exists(os.path.join(result, model_engine._CACHE_MARKER))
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
        assert not os.path.exists(os.path.join(local_path, model_engine._CACHE_MARKER))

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
        assert os.path.exists(os.path.join(cache_path, model_engine._CACHE_MARKER))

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
        with open(os.path.join(cache_path, model_engine._CACHE_MARKER), "w") as f:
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
        with open(os.path.join(old_cache, model_engine._CACHE_MARKER), "w") as f:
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


class _PagedFolder:
    """A client whose backend holds one folder, and answers a listing as Hopsworks does: at most `limit` entries, and the full count."""

    _project_id = 1
    _project_name = _project_backing_name = "demo"

    def __init__(self, path, files):
        self.path = path
        self.files = [f"{path}/shard-{i:04d}" for i in range(files)]

    def _send_request(self, method, path_params, query_params=None, **_):
        if (query_params or {}).get("action") != "listing":
            return {"attributes": {"path": self.path, "dir": True}}
        offset = query_params["offset"]
        page = self.files[offset : offset + query_params["limit"]]
        return {
            "count": len(self.files),
            "items": [
                {"attributes": {"name": os.path.basename(p), "path": p}} for p in page
            ],
        }


class TestFoldersOfMoreThanOnePage:
    FILES = 1001

    @pytest.fixture
    def folder(self, mocker):
        folder = _PagedFolder("/Projects/demo/Resources/m", self.FILES)
        mocker.patch(
            "hopsworks_common.client._get_instance",
            return_value=folder,
        )
        return folder

    @pytest.mark.parametrize("keep_original_files", [True, False])
    def test_a_save_takes_every_file(self, mocker, folder, keep_original_files):
        engine = model_engine.ModelEngine()
        engine._engine = mocker.Mock()
        # A moved file leaves the folder, so a page read after the first move would skip some.
        engine._engine._move.side_effect = lambda path, _: folder.files.remove(path)
        files = list(folder.files)

        engine._copy_or_move_hopsfs_model(
            from_hdfs_model_path=folder.path,
            to_model_files_path="/Projects/demo/Models/m/1/Files",
            keep_original_files=keep_original_files,
            update_upload_progress=mocker.Mock(),
        )

        took = engine._engine._copy if keep_original_files else engine._engine._move
        assert sorted(call.args[0] for call in took.call_args_list) == files

    @pytest.mark.parametrize(
        "download",
        [
            lambda: (model_engine.ModelEngine(), "_download_model_from_hopsfs"),
            lambda: (serving_engine.ServingEngine(), "_download_files_from_hopsfs"),
        ],
        ids=["model", "deployment"],
    )
    def test_a_download_gets_every_file(self, mocker, folder, download):
        engine, method = download()
        engine._engine = mocker.Mock()

        getattr(engine, method)(folder.path, "/local", mocker.Mock())

        got = [call.args[0] for call in engine._engine._download.call_args_list]
        assert sorted(got) == folder.files

    def test_a_download_of_logs_gets_every_archive(self, mocker, folder, tmp_path):
        engine = serving_engine.ServingEngine()
        download = mocker.patch.object(engine._dataset_api, "download")
        mocker.patch.object(engine._dataset_api, "exists", return_value=True)

        engine._download_logs(SimpleNamespace(name="m"), str(tmp_path))

        assert download.call_count == self.FILES


def _load_model(base, barrier, results, files, downloads):
    """One worker of an app: load the model through the shared cache, and report the files it got."""
    engine = model_engine.ModelEngine.__new__(model_engine.ModelEngine)

    def download(model_instance, path):
        with open(downloads, "a") as f:
            f.write("x")
        for i in range(files):
            time.sleep(0.002)
            with open(os.path.join(path, f"shard-{i}"), "w") as f:
                f.write("x")

    engine._download_model_files = download
    model_engine._model_cache_base_dirs = lambda: [base]
    model = SimpleNamespace(project_name="p", name="m", version=1, id=7)
    barrier.wait()
    path = engine._download(model)
    results.put(len([f for f in os.listdir(path) if f.startswith("shard-")]))


@pytest.mark.skipif(sys.platform == "win32", reason="forks")
@pytest.mark.parametrize("left_by", [None, "killed download", "older client"])
def test_workers_that_load_a_model_at_once_download_it_once(tmp_path, left_by):
    base, downloads = str(tmp_path / "cache"), str(tmp_path / "downloads")
    leaf = os.path.join(base, "p", "m", "1", "7")
    if left_by == "killed download":
        os.makedirs(os.path.join(os.path.dirname(leaf), ".7.partial-killed"))
    elif left_by == "older client":
        os.makedirs(leaf)
        open(os.path.join(leaf, "shard-0"), "w").close()
        open(os.path.join(leaf, ".download_complete"), "w").close()
    context = multiprocessing.get_context("fork")
    barrier, results = context.Barrier(4), context.Queue()
    workers = [
        context.Process(
            target=_load_model, args=(base, barrier, results, 30, downloads)
        )
        for _ in range(4)
    ]
    for worker in workers:
        worker.start()
    got = [results.get(timeout=30) for _ in workers]
    for worker in workers:
        worker.join()

    assert got == [30] * 4
    assert os.path.getsize(downloads) == 1
    assert sorted(os.listdir(os.path.dirname(leaf))) == [".7.lock", "7"]


def test_a_download_waits_a_bounded_time_for_another(tmp_path, monkeypatch):
    monkeypatch.setattr(model_engine, "_DOWNLOAD_WAIT_S", 0.3)
    monkeypatch.setattr(model_engine, "_model_cache_base_dirs", lambda: [str(tmp_path)])
    engine = model_engine.ModelEngine.__new__(model_engine.ModelEngine)
    model = SimpleNamespace(project_name="p", name="m", version=1, id=7)
    leaf = os.path.join(str(tmp_path), "p", "m", "1", "7")

    with (
        engine._download_lock(leaf),
        pytest.raises(ModelRegistryException, match="Another process") as refused,
    ):
        engine._download(model)

    assert os.path.join(os.path.dirname(leaf), ".7.lock") in str(refused.value)


def test_a_lock_whose_file_was_removed_holds_nobody_back(tmp_path, monkeypatch):
    engine = model_engine.ModelEngine.__new__(model_engine.ModelEngine)
    leaf = str(tmp_path / "p/m/1/7")
    lock_path = os.path.join(os.path.dirname(leaf), ".7.lock")
    take, taken = model_engine._try_lock, []

    def take_as_the_cache_is_cleared(lock):
        # The cache is cleared between the open of the lock file and the lock on it, once.
        if not taken:
            shutil.rmtree(tmp_path / "p")
        taken.append(os.fstat(lock.fileno()).st_ino)
        return take(lock)

    monkeypatch.setattr(model_engine, "_try_lock", take_as_the_cache_is_cleared)

    with engine._download_lock(leaf):
        assert len(taken) == 2
        with open(lock_path, "a") as another:
            assert not take(another)


def test_a_download_whose_cache_is_cleared_fails_and_leaves_the_next_one_whole(
    mocker, tmp_path
):
    mocker.patch(
        "hsml.engine.model_engine._model_cache_base_dirs", return_value=[str(tmp_path)]
    )
    model = SimpleNamespace(project_name="p", name="m", version=1, id=7)
    first, second = model_engine.ModelEngine(), model_engine.ModelEngine()

    def write(path, *names):
        for name in names:
            with open(os.path.join(path, name), "w") as f:
                f.write("x")

    def cleared_half_way(_, path):
        write(path, "shard-0")
        shutil.rmtree(tmp_path / "p")
        second._download(model)
        write(path, "shard-1")

    first._download_model_files = cleared_half_way
    second._download_model_files = lambda _, path: write(path, "shard-0", "shard-1")

    with pytest.raises(FileNotFoundError):
        first._download(model)

    leaf = tmp_path / "p/m/1/7"
    assert sorted(os.listdir(leaf)) == [
        model_engine._CACHE_MARKER,
        "shard-0",
        "shard-1",
    ]
