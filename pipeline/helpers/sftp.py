"""
SFTP Helper Functions
"""

import errno
import logging
import os
import shutil
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Iterator, List, Union

import paramiko

from pipeline.helpers import utils

logger = logging.getLogger(__name__)


def get_sftp_credentials(
    config_file: Path, sftp_credentials_name: str = "transcribeme_sftp"
) -> Dict[str, str]:
    """
    Retrieves the database credentials from the configuration file.

    Args:
        config_file (Path): The path to the configuration file.
        db (str, optional): The section of the configuration file to use.
            Defaults to "postgresql".

    Returns:
        Dict[str, str]: A dictionary containing the database credentials.
    """
    db_params = utils.config(path=config_file, section=sftp_credentials_name)

    if "key_file" in db_params:
        key_file = Path(db_params["key_file"])
        credentials = utils.config(path=key_file, section=sftp_credentials_name)
    else:
        credentials = db_params

    return credentials


class LocalSftpStandIn:
    """
    Dev stand-in for the TranscribeMe SFTP server, backed by a local directory.

    Mimics the SFTPClient calls the push and pull runners make. Every upload is
    'delivered' at once as a placeholder .txt in the sibling output/ directory.
    """

    def __init__(self, local_root: Path) -> None:
        self.local_root = local_root
        self.cwd = Path("/")

    def _local(self, remote_path: Union[str, Path]) -> Path:
        return self.local_root / (self.cwd / remote_path).relative_to("/")

    def stat(self, path: Union[str, Path]) -> os.stat_result:
        return os.stat(self._local(path))

    def chdir(self, path: Union[str, Path]) -> None:
        self.cwd = self.cwd / path

    def listdir(self, path: Union[str, Path] = ".") -> List[str]:
        return os.listdir(self._local(path))

    def mkdir(self, path: Union[str, Path]) -> None:
        self._local(path).mkdir()

    def remove(self, path: Union[str, Path]) -> None:
        self._local(path).unlink()

    def rename(self, old_path: Union[str, Path], new_path: Union[str, Path]) -> None:
        # Like SFTP, fail on a missing destination dir so sftp_move_file's recovery runs
        if not self._local(new_path).parent.is_dir():
            raise OSError(errno.ENOENT, "No such file", str(new_path))
        self._local(old_path).rename(self._local(new_path))

    def get(self, remotepath: Union[str, Path], localpath: Union[str, Path]) -> None:
        shutil.copy2(self._local(remotepath), localpath)

    def put(self, localpath: Union[str, Path], remotepath: Union[str, Path]) -> None:
        upload = self._local(remotepath)
        upload.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(localpath, upload)

        # Uploads go to <root>/audio/, deliveries appear in <root>/output/
        delivery = upload.parent.parent / "output" / f"{upload.stem}.txt"
        delivery.parent.mkdir(parents=True, exist_ok=True)
        delivery.write_text(f"DEV STAND-IN TRANSCRIPT for {upload.name}\n")


SftpClient = Union[paramiko.SFTPClient, LocalSftpStandIn]


@contextmanager
def open_sftp_client(
    config_file: Path, sftp_credentials_name: str = "transcribeme_sftp"
) -> Iterator[SftpClient]:
    """
    Opens an SFTP session using the credentials named in the configuration file.
    A section with 'local_root' instead of credentials opens the dev stand-in.

    Args:
        config_file (Path): The path to the configuration file.
        sftp_credentials_name (str): The config section holding the credentials.

    Returns:
        Iterator[SftpClient]: The open client, closed on exit.
    """
    credentials = get_sftp_credentials(
        config_file=config_file, sftp_credentials_name=sftp_credentials_name
    )
    if "local_root" in credentials:
        logger.warning(f"Using local TranscribeMe stand-in at {credentials['local_root']}")
        yield LocalSftpStandIn(local_root=Path(credentials["local_root"]))
        return

    with paramiko.SSHClient() as ssh:
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(
            hostname=credentials["hostname"],
            username=credentials["username"],
            password=credentials["password"],
            port=int(credentials["port"]),
            look_for_keys=False,
            timeout=120,
        )
        with ssh.open_sftp() as sftp_client:
            yield sftp_client


def sftp_upload_file(
    sftp: SftpClient,
    local_path: Path,
    remote_path: Path,
) -> None:
    """
    Uploads a file to a remote SFTP server.

    Args:
        sftp (SftpClient): The SFTP client object.
        local_path (Path): The path to the file on the local machine.
        remote_path (Path): The path where the file will be uploaded on the remote server.
    """
    logger.info(f"Uploading [local] {local_path} to [remote] {remote_path}")
    sftp.put(str(local_path), str(remote_path))


def sftp_download_file(
    sftp: SftpClient,
    remote_path: Path,
    local_path: Path,
) -> None:
    """
    Downloads a file from a remote SFTP server to a local path.

    Args:
        sftp (SftpClient): The SFTP client object.
        remote_path (Path): The path to the file on the remote server.
        local_path (Path): The path where the file will be saved locally.
    """
    logger.info(f"Downloading [remote] {remote_path} to [local] {local_path}")
    sftp.get(str(remote_path), str(local_path))


def sftp_move_file(
    sftp: SftpClient,
    remote_source_path: Path,
    remote_destination_path: Path,
) -> None:
    """
    Moves a file from one location to another on the remote SFTP server.

    Args:
        sftp (SftpClient): The SFTP client object.
        remote_source_path (Path): The source path of the file on the remote server.
        remote_destination_path (Path): The destination path for the file on the remote server.
    """
    logger.info(
        f"Moving [remote] {remote_source_path} to [remote] {remote_destination_path}"
    )
    try:
        sftp.rename(str(remote_source_path), str(remote_destination_path))
    except OSError as e:
        # Create the destination directory if it does not exist
        if e.errno == 2:
            logger.info(
                f"Destination directory does not exist, creating: {remote_destination_path.parent}"
            )
        else:
            # Any other OSError (permissions, disk full, etc.) still falls through
            # to the mkdir+retry below, which is unlikely to be the right recovery
            # for a non-"missing directory" error. Log the real error so a
            # follow-up failure at the retried rename isn't a total mystery.
            logger.warning(
                f"Unexpected error (errno={e.errno}) renaming [remote] "
                f"{remote_source_path} to [remote] {remote_destination_path}: {e}. "
                f"Attempting the missing-directory recovery anyway."
            )
        sftp.mkdir(str(remote_destination_path.parent))
        # Retry the rename operation after creating the directory
        sftp.rename(str(remote_source_path), str(remote_destination_path))


def sftp_delete_file(
    sftp: SftpClient,
    remote_path: Path,
) -> None:
    """
    Deletes a file from the remote SFTP server.

    Args:
        sftp (SftpClient): The SFTP client object.
        remote_path (Path): The path to the file on the remote server.
    """
    logger.info(f"Deleting [remote] {remote_path}")
    try:
        sftp.remove(str(remote_path))
    except IOError:
        # needs no deleting, so only re-raise if it still exists.
        try:
            sftp.stat(str(remote_path))
        except FileNotFoundError:
            logger.warning(
                f"[remote] {remote_path} does not exist; nothing to delete."
            )
            return
        raise
