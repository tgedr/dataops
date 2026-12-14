"""Unit tests for HuggingFaceFileStore.

Only the Hugging Face network client is mocked; local file handling runs for real.
"""

from pathlib import Path
import tempfile
from unittest.mock import MagicMock, patch

import datasets
import httpx
import pytest
from huggingface_hub.utils import EntryNotFoundError, RepositoryNotFoundError

from tgedr_dataops_abs.store import NoStoreException
from src.tgedr_dataops.store.hf_file_store import HuggingFaceFileStore


def repo_not_found_error() -> RepositoryNotFoundError:  # noqa: D103
    response = httpx.Response(404, request=httpx.Request("GET", "https://huggingface.co/api/datasets/x"))
    return RepositoryNotFoundError("nope", response=response)


@pytest.fixture
def store() -> HuggingFaceFileStore:  # noqa: D103
    return HuggingFaceFileStore()


@pytest.fixture
def cached_file() -> str:  # noqa: D103
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / "cached.bin"
        path.write_bytes(b"payload")
        yield str(path)


@pytest.fixture
def local_file() -> str:  # noqa: D103
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / "local.bin"
        path.write_bytes(b"payload")
        yield str(path)


# ---------------------------------------------------------------------------
# __init__
# ---------------------------------------------------------------------------


def test_init_default_visibility() -> None:  # noqa: D103
    store = HuggingFaceFileStore()
    assert store._config is None  # noqa: SLF001
    assert store._HuggingFaceFileStore__dataset_visibility == "public"  # noqa: SLF001


def test_init_visibility_from_config() -> None:  # noqa: D103
    store = HuggingFaceFileStore(config={"visibility": "private"})
    assert store._HuggingFaceFileStore__dataset_visibility == "private"  # noqa: SLF001


def test_init_visibility_defaults_when_absent_from_config() -> None:  # noqa: D103
    store = HuggingFaceFileStore(config={"other": "value"})
    assert store._HuggingFaceFileStore__dataset_visibility == "public"  # noqa: SLF001


# ---------------------------------------------------------------------------
# _assert_dataset_existence
# ---------------------------------------------------------------------------


def test_assert_dataset_existence_creates_missing_repo(store) -> None:  # noqa: ANN001, D103
    with (
        patch.object(store._api, "list_datasets", return_value=iter([])),  # noqa: SLF001
        patch.object(store._api, "create_repo") as create_repo,  # noqa: SLF001
    ):
        store._assert_dataset_existence("owner/dataset")  # noqa: SLF001
        create_repo.assert_called_once_with(
            repo_id="owner/dataset", repo_type="dataset", exist_ok=True, visibility="public"
        )


def test_assert_dataset_existence_keeps_existing_repo(store) -> None:  # noqa: ANN001, D103
    with (
        patch.object(store._api, "list_datasets", return_value=iter(["owner/dataset"])),  # noqa: SLF001
        patch.object(store._api, "create_repo") as create_repo,  # noqa: SLF001
    ):
        store._assert_dataset_existence("owner/dataset")  # noqa: SLF001
        create_repo.assert_not_called()


# ---------------------------------------------------------------------------
# list
# ---------------------------------------------------------------------------


def test_list_returns_only_store_folder_files(store) -> None:  # noqa: ANN001, D103
    files = ["README.md", "file/a.bin", "file/b.bin", "other/c.bin"]
    with patch.object(store._api, "list_repo_files", return_value=files):  # noqa: SLF001
        assert store.list("owner/dataset") == ["file/a.bin", "file/b.bin"]


def test_list_missing_dataset_raises_no_store(store) -> None:  # noqa: ANN001, D103
    with (
        patch.object(store._api, "list_repo_files", side_effect=repo_not_found_error()),  # noqa: SLF001
        pytest.raises(NoStoreException),
    ):
        store.list("owner/dataset")


# ---------------------------------------------------------------------------
# _is_empty
# ---------------------------------------------------------------------------


def test_is_empty_true_without_files(store) -> None:  # noqa: ANN001, D103
    with patch.object(store._api, "list_repo_files", return_value=["README.md"]):  # noqa: SLF001
        assert store._is_empty("owner/dataset") is True  # noqa: SLF001


def test_is_empty_false_with_files(store) -> None:  # noqa: ANN001, D103
    with patch.object(store._api, "list_repo_files", return_value=["file/a.bin"]):  # noqa: SLF001
        assert store._is_empty("owner/dataset") is False  # noqa: SLF001


def test_is_empty_true_when_dataset_missing(store) -> None:  # noqa: ANN001, D103
    with patch.object(store._api, "list_repo_files", side_effect=repo_not_found_error()):  # noqa: SLF001
        assert store._is_empty("owner/dataset") is True  # noqa: SLF001


# ---------------------------------------------------------------------------
# save / update
# ---------------------------------------------------------------------------


def test_save_uploads_file_into_store_folder(store, local_file) -> None:  # noqa: ANN001, D103
    with (
        patch.object(store._api, "list_datasets", return_value=iter(["owner/dataset"])),  # noqa: SLF001
        patch.object(store._api, "upload_file") as upload_file,  # noqa: SLF001
    ):
        store.save(filepath=local_file, key="owner/dataset")
        upload_file.assert_called_once_with(
            path_or_fileobj=local_file,
            path_in_repo="file/local.bin",
            repo_id="owner/dataset",
            repo_type="dataset",
        )


def test_save_creates_dataset_when_missing(store, local_file) -> None:  # noqa: ANN001, D103
    with (
        patch.object(store._api, "list_datasets", return_value=iter([])),  # noqa: SLF001
        patch.object(store._api, "create_repo") as create_repo,  # noqa: SLF001
        patch.object(store._api, "upload_file") as upload_file,  # noqa: SLF001
    ):
        store.save(filepath=local_file, key="owner/dataset")
        create_repo.assert_called_once()
        upload_file.assert_called_once()


def test_update_delegates_to_save(store, local_file) -> None:  # noqa: ANN001, D103
    with patch.object(store, "save") as save:
        store.update(filepath=local_file, key="owner/dataset", extra="ignored")
        save.assert_called_once_with(filepath=local_file, key="owner/dataset", extra="ignored")


# ---------------------------------------------------------------------------
# get
# ---------------------------------------------------------------------------


def test_get_copies_to_file_target(store, cached_file) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(store._api, "hf_hub_download", return_value=cached_file),  # noqa: SLF001
    ):
        target = Path(td) / "nested" / "target.bin"
        store.get(key="owner/dataset", filepath="file/target.bin", targetpath=str(target))
        assert target.read_bytes() == b"payload"


def test_get_copies_into_directory_target(store, cached_file) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(store._api, "hf_hub_download", return_value=cached_file),  # noqa: SLF001
    ):
        target = Path(td)
        store.get(key="owner/dataset", filepath="file/target.bin", targetpath=str(target))
        assert (target / "target.bin").read_bytes() == b"payload"


def test_get_requests_file_folder_path(store, cached_file) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(store._api, "hf_hub_download", return_value=cached_file) as download,  # noqa: SLF001
    ):
        store.get(key="owner/dataset", filepath="file/target.bin", targetpath=str(Path(td) / "target.bin"))
        download.assert_called_once_with(repo_id="owner/dataset", filename="file/target.bin", repo_type="dataset")


def test_get_missing_file_raises_no_store(store) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(store._api, "hf_hub_download", side_effect=EntryNotFoundError("missing")),  # noqa: SLF001
        pytest.raises(NoStoreException),
    ):
        store.get(key="owner/dataset", filepath="file/missing.bin", targetpath=str(Path(td) / "x.bin"))


def test_get_missing_dataset_raises_no_store(store) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(store._api, "hf_hub_download", side_effect=repo_not_found_error()),  # noqa: SLF001
        pytest.raises(NoStoreException),
    ):
        store.get(key="owner/dataset", filepath="file/missing.bin", targetpath=str(Path(td) / "x.bin"))


# ---------------------------------------------------------------------------
# delete
# ---------------------------------------------------------------------------


def test_delete_file(store) -> None:  # noqa: ANN001, D103
    with patch.object(store._api, "delete_file") as delete_file:  # noqa: SLF001
        store.delete(key="owner/dataset", filepath="file/target.bin")
        delete_file.assert_called_once_with(
            path_in_repo="file/target.bin", repo_id="owner/dataset", repo_type="dataset"
        )


def test_delete_whole_dataset_removes_cache_and_repo(store) -> None:  # noqa: ANN001, D103
    with tempfile.TemporaryDirectory() as td:
        cache_dir = Path(td) / "owner___dataset"
        cache_dir.mkdir()
        (cache_dir / "stale.bin").write_bytes(b"stale")
        with (
            patch.object(datasets.config, "HF_DATASETS_CACHE", td),
            patch("src.tgedr_dataops.store.hf_file_store.HfApi") as api_cls,
        ):
            api_cls.return_value.delete_repo = MagicMock()
            store.delete(key="owner/dataset", filepath=None, whole=True)
            api_cls.return_value.delete_repo.assert_called_once_with(repo_id="owner/dataset", repo_type="dataset")
        assert not cache_dir.exists()


def test_delete_whole_dataset_without_cache(store) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(datasets.config, "HF_DATASETS_CACHE", td),
        patch("src.tgedr_dataops.store.hf_file_store.HfApi") as api_cls,
    ):
        api_cls.return_value.delete_repo = MagicMock()
        store.delete(key="owner/dataset", filepath=None, whole=True)
        api_cls.return_value.delete_repo.assert_called_once_with(repo_id="owner/dataset", repo_type="dataset")


def test_delete_whole_dataset_missing_repo_is_ignored(store) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(datasets.config, "HF_DATASETS_CACHE", td),
        patch("src.tgedr_dataops.store.hf_file_store.HfApi") as api_cls,
    ):
        api_cls.return_value.delete_repo = MagicMock(side_effect=repo_not_found_error())
        store.delete(key="owner/dataset", filepath=None, whole=True)


def test_delete_whole_dataset_failure_raises_no_store(store) -> None:  # noqa: ANN001, D103
    with (
        tempfile.TemporaryDirectory() as td,
        patch.object(datasets.config, "HF_DATASETS_CACHE", td),
        patch("src.tgedr_dataops.store.hf_file_store.HfApi") as api_cls,
    ):
        api_cls.return_value.delete_repo = MagicMock(side_effect=RuntimeError("boom"))
        with pytest.raises(NoStoreException):
            store.delete(key="owner/dataset", filepath=None, whole=True)
