"""
Helper functions for interacting with FFmpeg.
"""

import logging
import sys
from pathlib import Path
from typing import List, Optional

from rich.progress import Progress

from pipeline.helpers import cli, utils

logger = logging.getLogger(__name__)


FFMPEG_LIB_BIN_PATH = None
FFMPEG_BIN_PATH = 'ffmpeg'  # default to system ffmpeg


def set_ffmpeg_bin_path(path: str) -> None:
    """
    Set the FFmpeg binary path.

    Args:
        path (str): The path to the FFmpeg binary.
    """
    global FFMPEG_LIB_BIN_PATH  # pylint: disable=global-statement
    global FFMPEG_BIN_PATH  # pylint: disable=global-statement
    FFMPEG_LIB_BIN_PATH = path
    FFMPEG_BIN_PATH = str(Path(FFMPEG_LIB_BIN_PATH) / "ffmpeg")
    logger.info(f"FFmpeg library path set to: {FFMPEG_LIB_BIN_PATH}")


def extract_screenshots_from_video(
    video_file: Path,
    video_duration: float,
    output_dir: Path,
    num_screenshots: int = 10,
) -> List[Path]:
    """
    Extracts screenshots from a video file using ffmpeg.

    WARNING: This function will delete all files in the output_dir.

    Args:
        video_file (Path): The path to the video file.
        video_duration (float): The duration of the video in seconds.
        output_dir (Path): The directory where the screenshots will be saved.
        num_screenshots (int, optional): The number of screenshots to extract. Defaults to 10.

    Returns:
        List[Path]: A list of paths to the extracted screenshots.
    """
    global FFMPEG_BIN_PATH  # pylint: disable=global-variable-not-assigned
    # Extract screenshots from video using ffmpeg
    logger.info("[green]Extracting frames from video...", extra={"markup": True})

    # Check if output_dir exists
    if not output_dir.exists():
        logger.debug("[green]Creating output_dir...", extra={"markup": True})
        output_dir.mkdir(parents=True, exist_ok=True)

    # Check if output_path is empty
    if len(list(output_dir.iterdir())) > 0:
        logger.debug("[red]Clearing output_path...", extra={"markup": True})
        for file in output_dir.iterdir():
            file.unlink()

    # Get interval between screenshots
    interval = video_duration / num_screenshots

    # Extract screenshots
    extension: str = "png"
    command_array = [
        FFMPEG_BIN_PATH,
        "-i",
        str(video_file),
        "-vf",
        f"fps=1/{interval}",
        "-qscale:v",
        "2",
        f"{str(output_dir)}/%06d.{extension}",
        "-y",  # overwrite existing files
    ]

    with utils.get_progress_bar() as progress:
        progress.add_task("[green]Extracting frames from video...", total=None)
        cli.execute_commands(command_array)

    # Get list of screenshots
    screenshots = list(output_dir.glob(f"*.{extension}"))

    return screenshots


def crop_video(
    source: Path,
    target: Path,
    crop_params: str,
    remove_audio: bool = True,
    progress: Optional[Progress] = None,
) -> None:
    """
    Crop a video stream using FFmpeg.

    Args:
        source (str): The path to the input video file.
        target (str): The path to the output video file.
        crop_params (str): The crop parameters in the format "out_w:out_h:x:y".
        config_file (str): The path to the FFmpeg configuration file.

    Returns:
        None
    """
    global FFMPEG_BIN_PATH  # pylint: disable=global-variable-not-assigned
    cli_command_array = [
        FFMPEG_BIN_PATH,
        "-y",  # overwrite output file if it exists
        "-i",
        source,
        "-filter:v",
        f"crop={crop_params}",  # out_w:out_h:x:y
    ]

    if remove_audio:
        cli_command_array += ["-an"]
    else:
        # copy audio stream
        cli_command_array += ["-c:a", "copy"]

    cli_command_array += [target]

    def _on_fail() -> None:
        logger.error(f"Failed to crop video stream from {source}")
        sys.exit(1)

    if progress is None:
        progress = utils.get_progress_bar()

    with progress:
        logger.debug(f"Cropping video stream from {source} to {target}")
        task = progress.add_task("[green]Cropping video stream...", total=None)
        cli.execute_commands(
            command_array=cli_command_array,
            on_fail=_on_fail,
        )

        # end task
        progress.remove_task(task)


def images_to_vid(
    image_dir: Path,
    output_file: Path,
    frame_rate: int = 25,
    images_pattern: str = "frame_det_00_%06d.bmp",
) -> None:
    """
    Convert a sequence of images to a video using FFmpeg.

    Args:
        image_dir (Path): The directory containing the images.
        output_file (Path): The path to the output video file.

    Returns:
        None
    """
    global FFMPEG_BIN_PATH  # pylint: disable=global-variable-not-assigned

    cli_command_array = [
        FFMPEG_BIN_PATH,
        "-y",  # overwrite output file if it exists
        "-framerate",
        str(frame_rate),
        "-i",
        f"{image_dir}/{images_pattern}",
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
        output_file,
    ]

    with utils.get_progress_bar() as progress:
        progress.add_task("[green]Converting images to video...", total=None)
        cli.execute_commands(command_array=cli_command_array)


def convert_audio(
    source: Path,
    target: Path,
) -> None:
    """
    Convert an audio file to a different format using FFmpeg.

    Args:
        source (Path): The path to the input audio file.
        target (Path): The path to the output audio file.

    Returns:
        None
    """
    global FFMPEG_BIN_PATH  # pylint: disable=global-variable-not-assigned

    def on_convert_failed():
        raise RuntimeError("Conversion Failed")

    cli_command_array = [
        FFMPEG_BIN_PATH,
        "-y",  # overwrite output file if it exists
        "-i",
        str(source),
        str(target),
    ]

    source_extension = source.suffix[1:]
    target_extension = target.suffix[1:]

    # Check if the source and target extensions are the same
    if source_extension == target_extension:
        logger.warning(
            f"[yellow]Source and target extensions are the same: {source_extension} -> {target_extension}",
            extra={"markup": True},
        )

    with utils.get_progress_bar() as progress:
        task = progress.add_task(
            f"Converting audio ({source_extension} -> {target_extension})...",
            total=None,
        )
        cli.execute_commands(command_array=cli_command_array, on_fail=on_convert_failed)
        progress.remove_task(task)
        logger.info(
            f"[green]Converted audio ({source_extension} -> {target_extension})",
            extra={"markup": True},
        )

    return None


def mix_audio(sources: List[Path], target: Path) -> None:
    """
    Mixes recordings that start together into one, as long as the longest of them.

    Args:
        sources (List[Path]): The recordings to mix.
        target (Path): The path to the output audio file; only appears once complete.

    Returns:
        None
    """

    def on_mix_failed():
        raise RuntimeError("Mixing Failed")

    partial = target.with_name(f"partial_{target.name}")
    command_array = [FFMPEG_BIN_PATH, "-nostdin", "-y"]
    for source in sources:
        command_array += ["-i", str(source)]
    command_array += [
        "-filter_complex",
        f"amix=inputs={len(sources)}:duration=longest",
        str(partial),
    ]

    cli.execute_commands(command_array=command_array, on_fail=on_mix_failed)
    partial.replace(target)
