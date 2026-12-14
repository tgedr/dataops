# Copyright (c) 2023 tgedr contributors
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""Hugging Face Hub backed file store implementation.

This module provides :class:`HuggingFaceFileStore`, a :class:`Store` implementation
that keeps files under a dedicated folder inside a Hugging Face Hub dataset
repository.
"""


from typing import Any, ClassVar
import logging
import re
import shutil
from pathlib import Path
import datasets
from huggingface_hub import HfApi
from huggingface_hub.utils import EntryNotFoundError, RepositoryNotFoundError
from tgedr_dataops_abs.store import Store, NoStoreException


logger = logging.getLogger(__name__)


class HuggingFaceFileStore(Store):
    """Store implementation backed by a Hugging Face Hub dataset repository.

    Files are kept under a dedicated folder inside the dataset repository.
    """

    __DATASET_DEFAULT_VISIBILITY: ClassVar[str] = "public"
    __FILES_FOLDER: ClassVar[str] = "file"

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        """Initialize store with optional configuration.

        Parameters
        ----------
        config : dict[str, Any] | None
            Configuration dictionary for the store.
        """
        super().__init__(config=config)
        self.__dataset_visibility: str = self.__DATASET_DEFAULT_VISIBILITY
        if config is not None:
            self.__dataset_visibility = config.get("visibility", self.__DATASET_DEFAULT_VISIBILITY)

        self.__api = HfApi()

    @property
    def _api(self) -> HfApi:
        return self.__api

    def _assert_dataset_existence(self, key: str) -> None:
        logger.info(f"[_assert_dataset_existence|in] ({key})")
        if 0 == len(list(self.__api.list_datasets(dataset_name=key))):
            self.__api.create_repo(
                repo_id=key, repo_type="dataset", exist_ok=True, visibility=self.__dataset_visibility
            )
        logger.info("[_assert_dataset_existence|out]")

    def list(self, key: str) -> list[str]:  # noqa: D102
        logger.info(f"[list|in] ({key})")
        try:
            pattern = re.compile(rf"^{self.__FILES_FOLDER}/")
            files = self.__api.list_repo_files(key, repo_type="dataset")
            result = [f for f in files if pattern.match(f)]
            logger.info(f"[list|out] => {result}")
            return result  # noqa: TRY300
        except RepositoryNotFoundError as e:
            raise NoStoreException(f"[list] dataset '{key}' not found on Hugging Face Hub.") from e

    def _is_empty(self, key: str) -> bool:
        logger.info(f"[_is_empty|in] ({key})")
        try:
            files = self.list(key=key)
            result = len(files) == 0
        except NoStoreException:
            result = True
        logger.info(f"[_is_empty|out] => {result}")
        return result

    def save(self, filepath: str, key: str, **kwargs) -> Any:  # noqa: ANN003
        """Upload a local file to the dataset repository.

        Parameters
        ----------
        filepath : str
            Path to the local file to upload.
        key : str
            Dataset repository identifier.
        **kwargs
            Additional keyword arguments (unused).
        """
        logger.info(f"[save|in] ({filepath}, {key}, {kwargs})")
        self._assert_dataset_existence(key)
        file_name = Path(filepath).name
        self.__api.upload_file(
            path_or_fileobj=filepath,
            path_in_repo=f"{self.__FILES_FOLDER}/{file_name}",
            repo_id=key,
            repo_type="dataset",
        )
        logger.info("[save|out]")

    def update(self, filepath: str, key: str, **kwargs) -> None:  # noqa: ANN003
        """Update a file in the dataset repository.

        Parameters
        ----------
        filepath : str
            Path to the local file to upload.
        key : str
            Dataset repository identifier.
        **kwargs
            Additional keyword arguments (unused).
        """
        logger.info(f"[update|in] ({filepath}, {key}, {kwargs})")
        self.save(filepath=filepath, key=key, **kwargs)
        logger.info("[update|out]")

    def get(self, key: str, filepath: str, targetpath: str, **kwargs) -> None:  # noqa: ANN003
        """Download a file from the dataset repository.

        Parameters
        ----------
        key : str
            Dataset repository identifier.
        filepath : str
            Path of the file to download; only its name is used to locate it
            inside the store folder.
        targetpath : str
            Destination directory or file path to copy the downloaded file to.
        **kwargs
            Additional keyword arguments (unused).
        """
        logger.info(f"[get|in] ({key}, {filepath}, {targetpath}, {kwargs})")

        file_name = Path(filepath).name
        try:
            cached_path = self.__api.hf_hub_download(
                repo_id=key,
                filename=f"{self.__FILES_FOLDER}/{file_name}",
                repo_type="dataset",
            )
        except (RepositoryNotFoundError, EntryNotFoundError) as e:
            raise NoStoreException(
                f"[get] file '{file_name}' from dataset '{key}' not found on Hugging Face Hub."
            ) from e

        target = Path(targetpath)
        destination = target / file_name if target.is_dir() else target
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(cached_path, destination)

        logger.info(f"[get|out] => downloaded to {destination}")

    def _delete_dataset(self, key: str) -> None:
        logger.info(f"[_delete_dataset|in] (key={key})")
        # Clean local cache without re-downloading
        cache_dir = Path(datasets.config.HF_DATASETS_CACHE) / key.replace("/", "___")
        if cache_dir.exists():
            shutil.rmtree(cache_dir)
        # Delete remote
        api = HfApi()
        try:
            api.delete_repo(repo_id=key, repo_type="dataset")
        except RepositoryNotFoundError as e:
            logger.warning(f"[_delete_dataset] no repository: {e}")
        except Exception as nfe:
            raise NoStoreException(f"[delete] dataset '{key}' deletion failed") from nfe
        logger.info("[_delete_dataset|out]")

    def delete(self, key: str, filepath: str | None, whole: bool = False) -> None:
        """Delete a file or the whole dataset repository.

        Parameters
        ----------
        key : str
            Dataset repository identifier.
        filepath : str | None
            Path of the file to delete; only its name is used to locate it
            inside the store folder. Ignored when ``whole`` is ``True``.
        whole : bool
            When ``True`` the entire dataset repository is deleted; otherwise
            only the given file is removed.
        """
        logger.info(f"[delete|in] ({key}, {filepath}, {whole})")
        if whole:
            self._delete_dataset(key)
        else:
            file_name = Path(filepath).name
            self.__api.delete_file(path_in_repo=f"{self.__FILES_FOLDER}/{file_name}", repo_id=key, repo_type="dataset")

        logger.info("[delete|out]")
