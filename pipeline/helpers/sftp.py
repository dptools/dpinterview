"""
SFTP Helper Functions
"""

import logging
from contextlib import contextmanager
from pathlib import Path
from typing import Dict, Iterator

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


@contextmanager
def open_sftp_client(
    config_file: Path, sftp_credentials_name: str = "transcribeme_sftp"
) -> Iterator[paramiko.SFTPClient]:
    """
    Opens an SFTP session using the credentials named in the configuration file.

    Args:
        config_file (Path): The path to the configuration file.
        sftp_credentials_name (str): The config section holding the credentials.

    Returns:
        Iterator[paramiko.SFTPClient]: The open client, closed on exit.
    """
    credentials = get_sftp_credentials(
        config_file=config_file, sftp_credentials_name=sftp_credentials_name
    )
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
    sftp: paramiko.SFTPClient,
    local_path: Path,
    remote_path: Path,
) -> None:
    """
    Uploads a file to a remote SFTP server.

    Args:
        sftp (paramiko.SFTPClient): The SFTP client object.
        local_path (Path): The path to the file on the local machine.
        remote_path (Path): The path where the file will be uploaded on the remote server.
    """
    logger.info(f"Uploading [local] {local_path} to [remote] {remote_path}")
    sftp.put(str(local_path), str(remote_path))


def sftp_download_file(
    sftp: paramiko.SFTPClient,
    remote_path: Path,
    local_path: Path,
) -> None:
    """
    Downloads a file from a remote SFTP server to a local path.

    Args:
        sftp (paramiko.SFTPClient): The SFTP client object.
        remote_path (Path): The path to the file on the remote server.
        local_path (Path): The path where the file will be saved locally.
    """
    logger.info(f"Downloading [remote] {remote_path} to [local] {local_path}")
    sftp.get(str(remote_path), str(local_path))


def sftp_move_file(
    sftp: paramiko.SFTPClient,
    remote_source_path: Path,
    remote_destination_path: Path,
) -> None:
    """
    Moves a file from one location to another on the remote SFTP server.

    Args:
        sftp (paramiko.SFTPClient): The SFTP client object.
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
    sftp: paramiko.SFTPClient,
    remote_path: Path,
) -> None:
    """
    Deletes a file from the remote SFTP server.

    Args:
        sftp (paramiko.SFTPClient): The SFTP client object.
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
