#!/usr/bin/env python
"""
Walks through interview directories and imports the interview files into the database.

The interview files are categorized into the following types:
- Combined audio and video
- Participant audio
- Interviewer audio

The files are then inserted into the database.
"""

import sys
from pathlib import Path

file = Path(__file__).resolve()
parent = file.parent
ROOT = None
for parent in file.parents:
    if parent.name == "dpinterview":
        ROOT = parent
sys.path.append(str(ROOT))

# remove current directory from path
try:
    sys.path.remove(str(parent))
except ValueError:
    pass

import argparse
import logging
import multiprocessing
import re
from collections import Counter
from datetime import date, datetime, time
from typing import Dict, List, NamedTuple, Optional, Set, Tuple, Union

from rich.logging import RichHandler
from rich.progress import Progress

from pipeline import core, orchestrator
from pipeline.helpers import cli, db, dpdash, ffprobe, utils
from pipeline.helpers.config import config
from pipeline.helpers.hash import compute_fingerprint
from pipeline.models import datetime_overrides
from pipeline.models.files import File, KnownFingerprint
from pipeline.models.interview_files import InterviewFile
from pipeline.models.interview_parts import DatetimeSource, InterviewParts
from pipeline.models.interviews import Interview, InterviewType

MODULE_NAME = "import_interview_files"
INSTANCE_NAME = MODULE_NAME

# Media that can be an interview's recording, loose in a type folder or in a folder
# (.wav, the recorder format, is crawled separately; one without a timestamp name joins the undated)
MEDIA_SUFFIXES = (".mp4", ".m4a")

# Days a renamed folder's name date may sit from a runsheet entry and still be trusted
RUNSHEET_MATCH_WINDOW_DAYS = 1
# An entry with a part this close is already covered, as dpinterview-web's Missing dashboard counts it
RUNSHEET_CLAIM_WINDOW_DAYS = 10

# Words staff use for recordings they set aside, never matched by the timepoint in their name
SET_ASIDE_MARKERS = ("dummy", "review", "extraneous", "additional")
# Dates and times in a name, removed before reading its timepoint so their digits aren't months;
# never starting mid-token, so 'M2_1.30.24' keeps its 'M2'
NAME_DATE_TIME_PATTERN = re.compile(
    r"(?<![a-z\d])(?:gmt\d{8}-\d{6}|\d{4}[-_.]?\d{2}[-_.]?\d{2}(?:\d{6})?"
    r"|\d{1,2}[-_.]\d{1,2}[-_.]\d{2,4}|\d{1,2}\.\d{2}(?:\.\d{2})?)"
)
# Timepoint words, read from a name lowercased with every other character a space
TIMEPOINT_PATTERNS = {
    "screening": re.compile(r"\bscreen(?:ing|er)?\b|\bscereening\b"),
    "baseline": re.compile(r"\b(?:baseline|bl)\b"),
    "conversion": re.compile(r"\bconversion\b"),
}
# 'M2', 'month 02', 'M2V1' first; '6 month', '9mos' only if no month word leads
MONTH_FIRST_PATTERN = re.compile(r"\bm(?:onths?|os?)? ?0?(\d{1,2})(?=\b|v\d)")
MONTH_LAST_PATTERN = re.compile(r"\b0?(\d{1,2}) ?(?:m|mo|mos|months?)\b")


class UndatedPath(NamedTuple):
    """A raw path with no timestamp in its name and no override, awaiting a metadata date."""

    path: Path
    error_code: str
    reason: str


class MetadataCandidate(NamedTuple):
    """An undated path with the part its metadata date would give it."""

    undated: UndatedPath
    part: InterviewParts
    is_video: bool


class MetadataSession(NamedTuple):
    """The metadata-dated paths standing for one day's session, imported together as its parts."""

    members: List[MetadataCandidate]

    @property
    def interview_day(self) -> int:
        """The session's day, counted from consent."""
        return self.members[0].part.interview_day

    @property
    def metadata_date(self) -> date:
        """The session's metadata date."""
        return self.members[0].part.interview_datetime.date()


class Rejection(NamedTuple):
    """An undated path the metadata tier could not match, with the failure to record."""

    undated: UndatedPath
    error_code: str
    detail: str
    metadata_date: Optional[date] = None


class RunsheetEntry(NamedTuple):
    """A runsheet entry: its day from consent, its event without the arm, and its date."""

    day: int
    event: str
    entry_date: date


class TimepointCandidate(NamedTuple):
    """An unmatched path whose name's timepoint names an unclaimed runsheet entry."""

    rejection: Rejection
    entry: RunsheetEntry
    part_date: date

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    # "format": "%(asctime)s - %(process)d - %(name)s - %(levelname)s - %(message)s",
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)

console = utils.get_console()

# Zoom's per-speaker names: 'audio<Name><digits>', 'GMT<date>-<time>_Recording_separate1'
SPEAKER_TRACK_PATTERN = re.compile(
    r"audio[^\W\d_].*\d{9,}(?: ?\(\d+\))?|GMT\d{8}-\d{6}.*separate.*", re.IGNORECASE
)


def is_speaker_track(audio_file: Path) -> bool:
    """
    Checks whether a recording's name or folder marks it as one speaker's track.

    Args:
        audio_file (Path): The recording, loose or in an interview folder.

    Returns:
        bool: True for Zoom's per-speaker names, an 'Audio Record' folder, or 'interviewer' in the name.
    """
    return (
        "Audio Record" in audio_file.parts
        or SPEAKER_TRACK_PATTERN.fullmatch(audio_file.stem) is not None
        or "interviewer" in audio_file.name.lower()
    )


def categorize_lone_recording(recording: Path, subject_id: str) -> str:
    """
    Chooses the role of a session's only recording: the combined one, unless it is a speaker's track.

    Args:
        recording (Path): The recording.
        subject_id (str): The subject ID.

    Returns:
        str: 'combined', 'participant', 'interviewer' or 'uncategorized'.
    """
    if not is_speaker_track(recording):
        return "combined"
    if subject_id in recording.name:
        return "participant"
    if "interviewer" in recording.name.lower():
        return "interviewer"
    return "uncategorized"


def is_only_recording(recording: Path, interview_path: Path) -> bool:
    """
    Checks that an interview folder holds no other recording, in any subfolder or as a .wav.

    Args:
        recording (Path): The recording.
        interview_path (Path): The raw interview directory.

    Returns:
        bool: True if no other recording is found.
    """
    return not any(
        f != recording
        and not f.name.startswith(".")
        and f.suffix.lower() in MEDIA_SUFFIXES + (".wav",)
        for f in interview_path.rglob("*")
    )


def catogorize_audio_files(
    audio_files: List[Path], subject_id: str
) -> Dict[str, List[Path]]:
    """
    Categorizes the audio files into participant, interviewer, and combined audio files.

    Determines the type of audio file based on the file name and the subject ID.
    - If the file name contains the subject ID, it is categorized as a participant audio file.
    - If the file name contains the interviewer's name, it is categorized as an
        interviewer audio file.
    - If the file name contains "audio_only", it is categorized as a combined audio file.
    - A Zoom cloud recording's GMT<date>-<time>_Recording.m4a is a combined audio file.

    Defaults to uncategorized if the file name does not match any of the above criteria.
    """
    files: Dict[str, List[Path]] = {}

    files["combined"] = []
    files["participant"] = []
    files["interviewer"] = []

    uncategorized_files: List[Path] = []

    for file in audio_files:
        base_name = file.name
        base_name = base_name.split(".")[0]

        if base_name == "audio_only" or re.fullmatch(
            r"GMT\d{8}-\d{6}_Recording", base_name
        ):
            files["combined"].append(file)
            continue

        if subject_id in file.name:
            files["participant"].append(file)
            continue

        if "interviewer" in file.name.lower():
            files["interviewer"].append(file)
            continue

        uncategorized_files.append(file)

    unknown_files: List[Path] = []
    for uncategorized_file in uncategorized_files:
        unassigned = True
        base_name = uncategorized_file.name
        base_name = base_name.split(".")[0]
        last_part = base_name.split("_")[-1]

        if (
            last_part.isdigit()
            and unassigned
            and not is_speaker_track(uncategorized_file)
        ):
            unassigned = False
            files["combined"].append(uncategorized_file)

        if (
            len(base_name.split("_")) == 1
            and unassigned
            and not is_speaker_track(uncategorized_file)
        ):
            pattern = r"audio\d+"

            if re.match(pattern, base_name):
                unassigned = False
                files["combined"].append(uncategorized_file)

        if unassigned:
            unknown_files.append(uncategorized_file)

    files["uncategorized"] = []
    if len(unknown_files) == 1:
        if len(files["participant"]) == 0:
            files["participant"] = unknown_files
        elif len(files["interviewer"]) == 0:
            files["interviewer"] = unknown_files
        elif len(files["combined"]) == 0 and not is_speaker_track(unknown_files[0]):
            files["combined"] = unknown_files
        else:
            files["uncategorized"] = unknown_files
    else:
        files["uncategorized"] = unknown_files

    return files


def fill_missing_combined(
    audio_by_role: Dict[str, List[Path]], video_files: List[Path], ignored_files: Set[Path]
) -> Dict[str, List[Path]]:
    """
    Names a folder's only video as its combined recording when no usable audio file is one,
    as a loose .mp4 part already is: a video's audio is the full mix, while one of several
    renamed .m4a files can be a single speaker's track.

    Args:
        audio_by_role (Dict[str, List[Path]]): Audio files by role, from catogorize_audio_files.
        video_files (List[Path]): The folder's distinct videos that are not marked ignored.
        ignored_files (Set[Path]): Files marked ignored, which do not count as combined audio.

    Returns:
        Dict[str, List[Path]]: The roles, with the video added to 'combined' if it stands in.
    """
    has_combined = any(f not in ignored_files for f in audio_by_role["combined"])
    if has_combined or len(video_files) != 1:
        return audio_by_role
    return {**audio_by_role, "combined": [*audio_by_role["combined"], video_files[0]]}


def drop_video_copies(video_files: List[Path]) -> List[Path]:
    """
    Keeps one of each set of identical videos, by size and sampled fingerprint.

    Args:
        video_files (List[Path]): The videos.

    Returns:
        List[Path]: The distinct videos; of copies, the first by name.
    """
    sizes = {video: video.stat().st_size for video in video_files}
    n_per_size = Counter(sizes.values())

    distinct: Dict[Tuple[int, str], Path] = {}
    # By name, so that every crawl keeps the same copy and never sends a second one
    for video in sorted(video_files):
        size = sizes[video]
        # Only videos sharing a size are read
        fingerprint = compute_fingerprint(video, hash_type="md5") if n_per_size[size] > 1 else ""
        distinct.setdefault((size, fingerprint), video)
    return list(distinct.values())


def list_media_files(directory: Path) -> List[Path]:
    """
    Lists the recordings directly in a directory and in its 'Audio Record' subdirectory.

    Args:
        directory (Path): The directory to list.

    Returns:
        List[Path]: Non-hidden files with a MEDIA_SUFFIXES extension, in any case.
    """
    candidates = [f for f in directory.iterdir() if f.is_file()]
    audio_record_dir = directory / "Audio Record"
    if audio_record_dir.is_dir():
        candidates.extend(f for f in audio_record_dir.iterdir() if f.is_file())

    return [
        f for f in candidates
        if not f.name.startswith(".") and f.suffix.lower() in MEDIA_SUFFIXES
    ]


def find_media_dir(interview_path: Path) -> Union[Path, str]:
    """
    Finds the directory holding an interview folder's recordings: the folder
    itself, or its only subfolder with recordings (e.g. a nested Zoom folder).

    Args:
        interview_path (Path): The raw interview directory.

    Returns:
        Union[Path, str]: The directory, or why none could be chosen.
    """
    if list_media_files(interview_path):
        return interview_path

    media_subdirs = sorted(
        d for d in interview_path.iterdir()
        if d.is_dir()
        and d.name != "Audio Record"
        and not d.name.startswith(".")
        and list_media_files(d)
    )
    if len(media_subdirs) == 1:
        return media_subdirs[0]
    if not media_subdirs:
        return "No .mp4/.m4a files in the folder or any subfolder"
    names = ", ".join(d.name for d in media_subdirs)
    return f"Recordings in {len(media_subdirs)} subfolders, cannot choose one: {names}"


def is_combined_audio(audio_file: Path) -> bool:
    """
    Checks whether an audio file is Zoom's combined recording rather than one speaker's track.

    Args:
        audio_file (Path): The audio file.

    Returns:
        bool: True for 'audio_only' or 'audio<digits>' outside an 'Audio Record' folder.
    """
    if "Audio Record" in audio_file.parts:
        return False
    stem = audio_file.stem
    return stem == "audio_only" or re.fullmatch(r"audio\d+", stem) is not None


def choose_session_recordings(raw_path: Path) -> Union[List[Path], str]:
    """
    Picks the recordings that stand for a raw path's session.

    A loose file stands for itself; a folder, for its videos, else its combined audio.

    Args:
        raw_path (Path): A loose media file or an undated interview folder.

    Returns:
        Union[List[Path], str]: The recordings, or why none can stand for a single session.
    """
    if raw_path.is_file():
        if raw_path.suffix.lower() == ".wav":
            return "A .wav recording carries no creation date"
        return [raw_path]

    # Top-level recordings stand for the folder, as for timestamped folders
    media_dir = find_media_dir(raw_path)
    if not isinstance(media_dir, Path):
        return media_dir
    media = list_media_files(media_dir)

    videos = [f for f in media if f.suffix.lower() == ".mp4"]
    if videos:
        return videos
    combined = [f for f in media if f.suffix.lower() == ".m4a" and is_combined_audio(f)]
    if combined:
        return combined
    return "No video or combined-audio recording to date it by"


def date_by_recordings(config_file: Path, raw_path: Path) -> Union[Tuple[date, bool], str]:
    """
    Dates a raw path by its session recordings' creation_time, which must all share one day.

    Args:
        config_file (Path): The path to the configuration file.
        raw_path (Path): A loose media file or an undated interview folder.

    Returns:
        Union[Tuple[date, bool], str]: The UTC day and whether it is video, or why it cannot be dated.
    """
    recordings = choose_session_recordings(raw_path)
    if isinstance(recordings, str):
        return recordings

    days = set()
    for recording in recordings:
        day = ffprobe.get_creation_date(config_file=config_file, file_path=recording)
        if day is None:
            return f"No metadata creation date on {recording.name}"
        days.add(day)
    if len(days) > 1:
        return f"Recordings span several days: {', '.join(str(d) for d in sorted(days))}"
    return days.pop(), recordings[0].suffix.lower() == ".mp4"


def fetch_ignored_files(config_file: Path, study_id: str) -> Set[Path]:
    """
    Fetches a study's interview files that are marked ignored.

    Args:
        config_file (Path): The path to the configuration file.
        study_id (str): The study ID.

    Returns:
        Set[Path]: Paths of the ignored files.
    """
    query = f"""
    SELECT ifl.interview_file
    FROM public.interview_files ifl
    JOIN public.interview_parts ip ON ip.interview_path = ifl.interview_path
    JOIN public.interviews i ON i.interview_name = ip.interview_name
    WHERE i.study_id = '{study_id}' AND ifl.ignored IS TRUE
    """
    ignored_df = db.execute_sql(config_file=config_file, query=query)

    return {Path(row.interview_file) for row in ignored_df.itertuples()}


def fetch_interview_files(
    interview_part: InterviewParts,
    config_file: Path,
    study_id: str,
    ignored_files: Set[Path],
) -> List[InterviewFile]:
    """
    Fetches the interview files for a given interview.

    Args:
        interview (Interview): The interview object.
        config_file (Path): The path to the configuration file.
        study_id (str): The study ID, for ledger context if parsing fails.
        ignored_files (Set[Path]): Files marked ignored, which cannot stand in as combined audio.

    Returns:
        List[InterviewFile]: A list of InterviewFile objects.
    """

    interview_files: List[InterviewFile] = []

    dp_dash_dict = dpdash.parse_dpdash_name(
        interview_part.interview_name
    )
    subject_id = dp_dash_dict["subject"]
    if not isinstance(subject_id, str):
        error = ValueError(
            f"Could not parse subject ID from {interview_part.interview_name}"
        )
        logger.error(f"Could not parse subject ID from {interview_part.interview_name}")
        logger.error(f"dp_dash_dict: {dp_dash_dict}")
        logger.error(f"subject_id: {subject_id} - {type(subject_id)}")
        db.record_failure(
            config_file=config_file,
            stage=MODULE_NAME,
            error_code="subject_id_parse",
            identifier=interview_part.interview_name,
            error=error,
            identifier_type="interview_name",
            study_id=study_id,
        )
        raise error
    interview_path = interview_part.interview_path

    if interview_path.is_file():
        tags = f"audio,{categorize_lone_recording(interview_path, subject_id)}"
        if is_speaker_track(interview_path):
            tags += ",diarized"
        # An mp4 also carries its video
        if interview_path.suffix.lower() == ".mp4":
            tags += ",video"
        interview_files.append(
            InterviewFile(
                interview_path=interview_path,
                interview_file=interview_path,
                tags=tags,
            )
        )
        return interview_files

    media_dir = find_media_dir(interview_path)
    if not isinstance(media_dir, Path):
        logger.warning(f"{subject_id}: {media_dir} ({interview_path.name})")
        db.record_failure(
            config_file=config_file,
            stage=MODULE_NAME,
            error_code="no_media_files",
            identifier=str(interview_path),
            error=media_dir,
            identifier_type="file_path",
            study_id=study_id,
            subject_id=subject_id,
        )
        return interview_files

    files = list_media_files(media_dir)
    # Some sites save Zoom's combined audio in an mp4 container, as audio<digits>.mp4
    audio_files = [
        f for f in files
        if f.suffix.lower() == ".m4a"
        or (f.suffix.lower() == ".mp4" and is_combined_audio(f))
    ]
    video_files = [f for f in files if f not in audio_files]

    if len(files) == 1 and audio_files and is_only_recording(files[0], interview_path):
        # Same rule as a loose file
        audio_by_role = {categorize_lone_recording(files[0], subject_id): files}
    else:
        audio_by_role = fill_missing_combined(
            audio_by_role=catogorize_audio_files(audio_files=audio_files, subject_id=subject_id),
            video_files=drop_video_copies([f for f in video_files if f not in ignored_files]),
            ignored_files=ignored_files,
        )

    for role, role_files in audio_by_role.items():
        for audio_file in role_files:
            tags = f"audio,{role}"
            if is_speaker_track(audio_file):
                tags += ",diarized"
            if audio_file in video_files:
                tags += ",video"
            interview_file = InterviewFile(
                interview_path=interview_path,
                interview_file=audio_file,
                tags=tags,
            )
            interview_files.append(interview_file)

    tagged_as_audio = {f for role_files in audio_by_role.values() for f in role_files}
    for video_file in video_files:
        if video_file in tagged_as_audio:
            continue
        interview_file = InterviewFile(
            interview_path=interview_path, interview_file=video_file, tags="video"
        )
        interview_files.append(interview_file)

    return interview_files


def handle_multi_part_interviews(
    interview_parts: List[InterviewParts]
) -> List[InterviewParts]:
    """
    Sorts and groups the interviews by day, fixing part numbers chronologically.

    Args:
        interview_parts (List[InterviewParts]): A list of InterviewParts objects, with arbitrary part numbers.

    Returns:
        List[InterviewParts]: A list of InterviewParts objects, with part numbers fixed.
    """
    # sort the interviews by datetime
    interview_parts.sort(key=lambda x: x.interview_datetime)

    for idx, interview in enumerate(interview_parts):
        if idx == 0:
            prev_interview = None
            # interview_name_w_session = f"{interview.interview_name}-part{1:03d}"
            # interview.interview_name = interview_name_w_session
            interview.interview_part = 1
        else:
            prev_interview = interview_parts[idx - 1]

            current_interview_date = interview.interview_datetime.date()
            prev_interview_date = prev_interview.interview_datetime.date()

            if prev_interview_date == current_interview_date:
                prev_interview_session_number = prev_interview.interview_part
                interview.interview_part = prev_interview_session_number + 1
                # interview_name_w_session = f"{interview.interview_name}-part{interview.interview_part:03d}"
                # interview.interview_name = interview_name_w_session
            else:
                prev_interview = None
                interview.interview_part = 1
                # interview_name_w_session = f"{interview.interview_name}-part{1:03d}"
                # interview.interview_name = interview_name_w_session

    return interview_parts


def parse_name_datetime(name: str) -> Tuple[Optional[date], Optional[time]]:
    """
    Parses the 'YYYY-MM-DD HH.MM.SS' prefix of an interview folder name.

    Args:
        name (str): The folder name.

    Returns:
        Tuple[Optional[date], Optional[time]]: The date, and the time if it also parsed.
    """
    parts = name.split(" ")
    try:
        name_date = date.fromisoformat(parts[0])
    except ValueError:
        return None, None

    try:
        # time format: 14.35.34
        name_time = time.fromisoformat(parts[1].replace(".", ":"))
    except (ValueError, IndexError):
        name_time = None
    return name_date, name_time


def is_set_aside(name: str) -> bool:
    """
    Checks whether staff marked a recording as set aside in its name.

    Args:
        name (str): A loose file's or folder's name.

    Returns:
        bool: True if the name holds a set-aside marker, such as 'dummy'.
    """
    return any(marker in name.lower() for marker in SET_ASIDE_MARKERS)


def parse_timepoint(name: str, subject_id: str) -> Optional[str]:
    """
    Reads the runsheet event a recording's name gives, such as 'screening' or 'month_2'.

    Args:
        name (str): A loose file's or undated folder's name.
        subject_id (str): The subject ID, removed so its digits aren't read.

    Returns:
        Optional[str]: The event without its arm, or None if the name gives none, or several.
    """
    text = name.lower()
    if Path(text).suffix in MEDIA_SUFFIXES + (".wav",):
        text = Path(text).stem
    if is_set_aside(text):
        return None
    text = text.replace(subject_id.lower(), " ")
    text = NAME_DATE_TIME_PATTERN.sub(" ", text)
    text = re.sub(r"[^a-z0-9]+", " ", text)

    events = {event for event, pattern in TIMEPOINT_PATTERNS.items() if pattern.search(text)}
    months = MONTH_FIRST_PATTERN.findall(text) or MONTH_LAST_PATTERN.findall(text)
    events |= {f"month_{int(month)}" for month in months}
    return events.pop() if len(events) == 1 else None


def matches_runsheet(interview_day: int, expected_days: List[int]) -> bool:
    """
    Checks whether an interview day falls within the match window of any runsheet entry.

    Args:
        interview_day (int): The interview's day, counted from consent.
        expected_days (List[int]): The runsheet entries' days, counted from consent.

    Returns:
        bool: True if some entry is within RUNSHEET_MATCH_WINDOW_DAYS.
    """
    return any(
        abs(interview_day - expected_day) <= RUNSHEET_MATCH_WINDOW_DAYS
        for expected_day in expected_days
    )


def fetch_runsheet_entries(
    config_file: Path, study_id: str, subject_id: str
) -> Dict[str, List[RunsheetEntry]]:
    """
    Fetches a subject's runsheet entries, by interview type.

    Args:
        config_file (Path): The path to the configuration file.
        study_id (str): The study ID.
        subject_id (str): The subject ID.

    Returns:
        Dict[str, List[RunsheetEntry]]: Runsheet entries keyed by InterviewType value.
    """
    query = f"""
        SELECT expected_interview_type, expected_interview_day, event_name, expected_interview_date
        FROM public.expected_interviews
        WHERE study_id = '{db.santize_string(study_id)}'
            AND subject_id = '{db.santize_string(subject_id)}';
    """
    df = db.execute_sql(config_file=config_file, query=query)

    entries: Dict[str, List[RunsheetEntry]] = {}
    for row in df.itertuples(index=False):
        entries.setdefault(row.expected_interview_type, []).append(RunsheetEntry(
            day=int(row.expected_interview_day),
            # 'month_2_arm_1' -> 'month_2': a subject is in one arm
            event=re.sub(r"_arm_\d+$", "", row.event_name),
            entry_date=row.expected_interview_date.date(),
        ))
    return entries


def lookup_override(
    config_file: Path, raw_path: Path, subject_id: str
) -> Optional[datetime]:
    """
    Returns the staff-confirmed datetime override recorded for a raw path, if any.

    Args:
        config_file (Path): The path to the configuration file.
        raw_path (Path): The raw interview file or directory.
        subject_id (str): The subject ID, for logging.

    Returns:
        Optional[datetime]: The override datetime, or None if none has been recorded.
    """
    override_datetime = datetime_overrides.get_override_datetime(
        config_file=config_file, identifier=str(raw_path)
    )
    if override_datetime is not None:
        logger.info(
            f"{subject_id}: Using staff-confirmed datetime override for {raw_path.name}"
        )
    return override_datetime


def record_undated(
    config_file: Path,
    raw_path: Path,
    error_code: str,
    error: Union[str, Exception],
    study_id: str,
    subject_id: str,
) -> None:
    """
    Records a pipeline failure for a raw path the crawler could not date.

    Args:
        config_file (Path): The path to the configuration file.
        raw_path (Path): The raw interview file or directory.
        error_code (str): The pipeline_failures error code.
        error (Union[str, Exception]): The error to record.
        study_id (str): The study ID.
        subject_id (str): The subject ID.
    """
    logger.error(
        f"{subject_id}: Could not date {raw_path.name} ({error_code}). Skipping..."
    )
    db.record_failure(
        config_file=config_file,
        stage=MODULE_NAME,
        error_code=error_code,
        identifier=str(raw_path),
        error=error,
        identifier_type="file_path",
        study_id=study_id,
        subject_id=subject_id,
    )


def build_interview_part(
    interview_path: Path,
    actual_interview_datetime: datetime,
    datetime_source: DatetimeSource,
    interview_type: InterviewType,
    study_id: str,
    subject_id: str,
    consent_date: datetime,
) -> InterviewParts:
    """
    Builds the InterviewParts for a raw interview path recorded at a given datetime.

    Args:
        interview_path (Path): The raw interview file or directory.
        actual_interview_datetime (datetime): When the interview was recorded.
        datetime_source (DatetimeSource): The step that dated it.
        interview_type (InterviewType): The interview type.
        study_id (str): The study ID.
        subject_id (str): The subject ID.
        consent_date (datetime): The subject's consent date.

    Returns:
        InterviewParts: The part, numbered 1 until handle_multi_part_interviews renumbers it.
    """
    # Ignore time information, to get accurate day
    interview_datetime = actual_interview_datetime.replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    interview_name = dpdash.get_dpdash_name(
        study=study_id,
        subject=subject_id,
        data_type=f"{interview_type.value}Interview",
        consent_date=consent_date,
        event_date=interview_datetime,
    )
    interview_day = dpdash.get_days_between_dates(
        consent_date=consent_date, event_date=interview_datetime
    )

    return InterviewParts(
        interview_name=interview_name,
        interview_path=interview_path,
        interview_day=interview_day,
        interview_part=1,
        interview_datetime=actual_interview_datetime,
        interview_datetime_source=datetime_source,
    )


def match_name_dated_dirs(
    config_file: Path,
    name_dated_dirs: List[Tuple[Path, date]],
    dated_parts: List[InterviewParts],
    expected_days: List[int],
    interview_type: InterviewType,
    study_id: str,
    subject_id: str,
    consent_date: datetime,
) -> List[InterviewParts]:
    """
    Builds parts for renamed folders whose name date lands alone on a day that a runsheet
    entry or the folder's own recording metadata confirms.

    Args:
        config_file (Path): The path to the configuration file.
        name_dated_dirs (List[Tuple[Path, date]]): Folders with a name date but no time or override.
        dated_parts (List[InterviewParts]): This type's parts already dated by name, timestamp or override.
        expected_days (List[int]): This type's runsheet entry days, counted from consent.
        interview_type (InterviewType): The interview type.
        study_id (str): The study ID.
        subject_id (str): The subject ID.
        consent_date (datetime): The subject's consent date.

    Returns:
        List[InterviewParts]: The matched parts; the rest are recorded as day_taken or datetime_parse failures.
    """
    candidates = [
        build_interview_part(
            interview_path=interview_dir,
            actual_interview_datetime=datetime.combine(name_date, time()),
            datetime_source="name_date",
            interview_type=interview_type,
            study_id=study_id,
            subject_id=subject_id,
            consent_date=consent_date,
        )
        for interview_dir, name_date in name_dated_dirs
    ]
    parts_per_day = Counter(p.interview_day for p in dated_parts + candidates)

    matched: List[InterviewParts] = []
    for part in candidates:
        name_date = part.interview_datetime.date()
        # A shared day is usually the leftover original of a folder staff already renamed
        if parts_per_day[part.interview_day] > 1:
            error_code = "day_taken"
            error = f"Name date {name_date} shares its day with another {interview_type.value} part"
        elif not matches_runsheet(part.interview_day, expected_days):
            # Off the runsheet (late or rescheduled), the recordings can still vouch for the name
            dated = date_by_recordings(config_file=config_file, raw_path=part.interview_path)
            if (
                not isinstance(dated, str)
                and abs((dated[0] - name_date).days) <= RUNSHEET_MATCH_WINDOW_DAYS
            ):
                logger.info(
                    f"{subject_id}: Dated {part.interview_path.name} by its name, confirmed by its metadata"
                )
                matched.append(part)
                continue
            metadata = dated if isinstance(dated, str) else f"metadata date {dated[0]}"
            error_code = "datetime_parse"
            error = (
                f"Name date {name_date} has no {interview_type.value} runsheet entry "
                f"within {RUNSHEET_MATCH_WINDOW_DAYS} day(s), and is not confirmed: {metadata}"
            )
        else:
            logger.info(
                f"{subject_id}: Dated {part.interview_path.name} by its name, matched to the runsheet"
            )
            matched.append(part)
            continue

        record_undated(
            config_file=config_file,
            raw_path=part.interview_path,
            error_code=error_code,
            error=error,
            study_id=study_id,
            subject_id=subject_id,
        )
    return matched


def date_undated_paths(
    config_file: Path,
    undated_paths: List[UndatedPath],
    interview_type: InterviewType,
    study_id: str,
    subject_id: str,
    consent_date: datetime,
) -> Tuple[List[MetadataCandidate], List[Rejection]]:
    """
    Dates each undated path by its recordings' metadata.

    Args:
        config_file (Path): The path to the configuration file.
        undated_paths (List[UndatedPath]): Undated folders and loose files.
        interview_type (InterviewType): The interview type.
        study_id (str): The study ID.
        subject_id (str): The subject ID.
        consent_date (datetime): The subject's consent date.

    Returns:
        Tuple[List[MetadataCandidate], List[Rejection]]: The dated paths, and those that could not be dated.
    """
    candidates: List[MetadataCandidate] = []
    rejections: List[Rejection] = []
    for undated in undated_paths:
        dated = date_by_recordings(config_file=config_file, raw_path=undated.path)
        if isinstance(dated, str):
            rejections.append(Rejection(undated, undated.error_code, dated))
            continue
        metadata_date, is_video = dated
        part = build_interview_part(
            interview_path=undated.path,
            actual_interview_datetime=datetime.combine(metadata_date, time()),
            datetime_source="metadata",
            interview_type=interview_type,
            study_id=study_id,
            subject_id=subject_id,
            consent_date=consent_date,
        )
        candidates.append(MetadataCandidate(undated, part, is_video))
    return candidates, rejections


def group_same_day_sessions(
    candidates: List[MetadataCandidate], taken_days: Set[int], subject_id: str
) -> Tuple[List[MetadataSession], List[Rejection]]:
    """
    Groups the metadata-dated paths into one session per day: its videos, else its audio.

    Set-aside names drop out of a session; a day whose names give different timepoints has none.

    Args:
        candidates (List[MetadataCandidate]): The metadata-dated paths.
        taken_days (Set[int]): Days already holding a part dated another way.
        subject_id (str): The subject ID, removed from names before reading their timepoints.

    Returns:
        Tuple[List[MetadataSession], List[Rejection]]: The sessions, and the paths left out of them.
    """
    by_day: Dict[int, List[MetadataCandidate]] = {}
    for candidate in candidates:
        by_day.setdefault(candidate.part.interview_day, []).append(candidate)

    sessions: List[MetadataSession] = []
    rejections: List[Rejection] = []
    for interview_day, same_day in by_day.items():
        metadata_date = same_day[0].part.interview_datetime.date()
        if interview_day in taken_days:
            rejections.extend(
                Rejection(c.undated, "day_taken", f"Metadata date {metadata_date} shares its day with a dated part")
                for c in same_day
            )
            continue

        videos = [c for c in same_day if c.is_video]
        members = videos or same_day
        # Same-day audio beside a video is that session's own audio
        left_out = [c for c in same_day if not c.is_video] if videos else []
        if len(members) > 1:
            left_out += [c for c in members if is_set_aside(c.undated.path.name)]
            members = [c for c in members if not is_set_aside(c.undated.path.name)]
        if not members:
            rejections.extend(
                Rejection(c.undated, c.undated.error_code, (
                    f"{len(same_day)} recordings date to {metadata_date}, all set aside by name"
                ), metadata_date)
                for c in same_day
            )
            continue

        timepoints = sorted({parse_timepoint(c.undated.path.name, subject_id) for c in members} - {None})
        if len(timepoints) > 1:
            rejections.extend(
                Rejection(c.undated, c.undated.error_code, (
                    f"{len(members)} recordings date to {metadata_date} but name different "
                    f"timepoints: {', '.join(timepoints)}"
                ), metadata_date)
                for c in same_day
            )
            continue

        sessions.append(MetadataSession(members))
        rejections.extend(
            Rejection(c.undated, "day_taken", f"Metadata date {metadata_date} is {members[0].undated.path.name}'s session")
            for c in left_out
        )
    return sessions, rejections


def match_to_entries(
    sessions: List[MetadataSession], unclaimed_days: List[int]
) -> Tuple[List[MetadataSession], List[Rejection]]:
    """
    Matches each session to the one unclaimed runsheet entry near its metadata date.

    Args:
        sessions (List[MetadataSession]): One session per metadata day.
        unclaimed_days (List[int]): Runsheet entry days no dated part covers.

    Returns:
        Tuple[List[MetadataSession], List[Rejection]]: Sessions with an entry to themselves, and the rest.
    """
    nearby = [
        [d for d in unclaimed_days if abs(d - s.interview_day) <= RUNSHEET_MATCH_WINDOW_DAYS]
        for s in sessions
    ]
    claims = Counter(days[0] for days in nearby if len(days) == 1)

    matched: List[MetadataSession] = []
    rejections: List[Rejection] = []
    for session, days in zip(sessions, nearby):
        metadata_date = session.metadata_date
        if not days:
            detail = (
                f"Metadata date {metadata_date} has no unmatched runsheet entry "
                f"within {RUNSHEET_MATCH_WINDOW_DAYS} day(s)"
            )
        elif len(days) > 1:
            detail = f"Metadata date {metadata_date} is near {len(days)} runsheet entries"
        elif claims[days[0]] > 1:
            detail = f"Metadata date {metadata_date} shares its runsheet entry with another recording"
        else:
            matched.append(session)
            continue
        rejections.extend(
            Rejection(c.undated, c.undated.error_code, detail, metadata_date) for c in session.members
        )
    return matched, rejections


def choose_timepoint_entries(
    rejections: List[Rejection], unclaimed_entries: List[RunsheetEntry], subject_id: str
) -> Tuple[List[TimepointCandidate], List[Rejection]]:
    """
    Pairs each importable rejected path with the unclaimed runsheet entry its name's timepoint gives.

    A metadata date must lie within the claim window of that entry and dates the part; without
    one, the entry's date stands in. Two paths naming the same entry are both left unmatched.

    Args:
        rejections (List[Rejection]): Paths the metadata tier could not match.
        unclaimed_entries (List[RunsheetEntry]): Entries no part covers, this pass's matches included.
        subject_id (str): The subject ID.

    Returns:
        Tuple[List[TimepointCandidate], List[Rejection]]: The paired paths, and the rest.
    """
    entries_by_event = {e.event: e for e in unclaimed_entries}
    candidates: List[TimepointCandidate] = []
    unmatched: List[Rejection] = []
    for rejection in rejections:
        path = rejection.undated.path
        # Copies of a dated session, and folders with no single recording set, stay unmatched
        importable = path.is_file() or isinstance(find_media_dir(path), Path)
        event = parse_timepoint(path.name, subject_id)
        if rejection.error_code == "day_taken" or not importable or event is None:
            unmatched.append(rejection)
            continue

        entry = entries_by_event.get(event)
        if entry is None:
            note = f"timepoint '{event}' has no unclaimed runsheet entry"
        elif (
            rejection.metadata_date is not None
            and abs((rejection.metadata_date - entry.entry_date).days) > RUNSHEET_CLAIM_WINDOW_DAYS
        ):
            note = f"timepoint '{event}' runsheet entry is dated {entry.entry_date}"
        else:
            candidates.append(TimepointCandidate(
                rejection, entry, rejection.metadata_date or entry.entry_date
            ))
            continue
        unmatched.append(rejection._replace(detail=f"{rejection.detail}; {note}"))

    claims = Counter(c.entry for c in candidates)
    shared = [c for c in candidates if claims[c.entry] > 1]
    unmatched.extend(
        c.rejection._replace(
            detail=f"{c.rejection.detail}; timepoint '{c.entry.event}' is named by another recording too"
        )
        for c in shared
    )
    return [c for c in candidates if claims[c.entry] == 1], unmatched


def match_undated_paths(
    config_file: Path,
    undated_paths: List[UndatedPath],
    dated_parts: List[InterviewParts],
    runsheet_entries: List[RunsheetEntry],
    interview_type: InterviewType,
    study_id: str,
    subject_id: str,
    consent_date: datetime,
) -> List[InterviewParts]:
    """
    Builds parts for undated folders and loose files that land on a runsheet entry no other part
    covers: as one day's session by metadata date, else alone by the timepoint in their name.

    Args:
        config_file (Path): The path to the configuration file.
        undated_paths (List[UndatedPath]): Undated folders and loose files of this type.
        dated_parts (List[InterviewParts]): This type's parts dated another way this pass.
        runsheet_entries (List[RunsheetEntry]): This type's runsheet entries.
        interview_type (InterviewType): The interview type.
        study_id (str): The study ID.
        subject_id (str): The subject ID.
        consent_date (datetime): The subject's consent date.

    Returns:
        List[InterviewParts]: The matched parts; the rest are recorded as failures.
    """
    # Claims come from this pass only: a part matched on an earlier pass is undated again now
    unclaimed_entries = [
        e for e in runsheet_entries
        if not any(abs(e.day - p.interview_day) <= RUNSHEET_CLAIM_WINDOW_DAYS for p in dated_parts)
    ]

    matched: List[MetadataSession] = []
    timepoint_matched: List[TimepointCandidate] = []
    if not unclaimed_entries:
        # Nothing to fill, so skip probing entirely
        rejections = [
            Rejection(u, u.error_code, f"No unmatched {interview_type.value} runsheet entry to fill")
            for u in undated_paths
        ]
    else:
        started = datetime.now()
        candidates, rejections = date_undated_paths(
            config_file=config_file,
            undated_paths=undated_paths,
            interview_type=interview_type,
            study_id=study_id,
            subject_id=subject_id,
            consent_date=consent_date,
        )
        logger.info(
            f"{subject_id}: Read metadata for {len(undated_paths)} undated "
            f"{interview_type.value} path(s) in {(datetime.now() - started).total_seconds():.1f}s"
        )
        sessions, same_day_rejections = group_same_day_sessions(
            candidates=candidates,
            taken_days={p.interview_day for p in dated_parts},
            subject_id=subject_id,
        )
        matched, entry_rejections = match_to_entries(
            sessions=sessions, unclaimed_days=[e.day for e in unclaimed_entries]
        )
        rejections += same_day_rejections + entry_rejections

        # The timepoint tier fills only what the metadata tier left unclaimed
        still_unclaimed = [
            e for e in unclaimed_entries
            if not any(
                abs(e.day - s.interview_day) <= RUNSHEET_CLAIM_WINDOW_DAYS for s in matched
            )
        ]
        timepoint_matched, rejections = choose_timepoint_entries(
            rejections=rejections, unclaimed_entries=still_unclaimed, subject_id=subject_id
        )

    for session in matched:
        names = ", ".join(c.undated.path.name for c in session.members)
        logger.info(f"{subject_id}: Dated {names} by metadata as one session, matched to the runsheet")
    timepoint_parts: List[InterviewParts] = []
    for candidate in timepoint_matched:
        logger.info(
            f"{subject_id}: Matched {candidate.rejection.undated.path.name} to the "
            f"'{candidate.entry.event}' runsheet entry by the timepoint in its name"
        )
        timepoint_parts.append(build_interview_part(
            interview_path=candidate.rejection.undated.path,
            actual_interview_datetime=datetime.combine(candidate.part_date, time()),
            datetime_source="timepoint_label",
            interview_type=interview_type,
            study_id=study_id,
            subject_id=subject_id,
            consent_date=consent_date,
        ))
    for rejection in rejections:
        record_undated(
            config_file=config_file,
            raw_path=rejection.undated.path,
            error_code=rejection.error_code,
            error=f"{rejection.undated.reason}; {rejection.detail}",
            study_id=study_id,
            subject_id=subject_id,
        )
    return [c.part for s in matched for c in s.members] + timepoint_parts


def fetch_interviews(
    config_file: Path, subject_id: str, study_id: str, is_active: Optional[bool]
) -> List[InterviewParts]:
    """
    Fetches the interviews for a given subject ID.

    Args:
        config_file (Path): The path to the config file.
        subject_id (str): The subject ID.
        is_active (Optional[bool]): Whether the subject is active, from
            core.get_subject_active_status() - fetched once per study by the
            caller rather than queried per subject here.

    Returns:
        List[Interview]: A list of Interview objects.
    """
    if is_active is not None and not is_active:
        logger.debug(f"{subject_id}: subject is not active, skipping interview fetch.")
        return []

    # Fetched once per subject rather than once per interview file - it's the
    # same value for every file below, and each call previously opened its own
    # fresh DB connection (db.get_db_connection() creates a new SQLAlchemy
    # engine per call), which was the dominant cost for subjects with many
    # interview files.
    consent_date_s = core.get_consent_date_from_subject_id(
        config_file=config_file, subject_id=subject_id, study_id=study_id
    )
    if consent_date_s is None:
        error = ValueError(f"Could not find consent date for {subject_id}")
        logger.error(str(error))
        db.record_failure(
            config_file=config_file,
            stage=MODULE_NAME,
            error_code="consent_date_missing",
            identifier=subject_id,
            error=error,
            identifier_type="subject",
            study_id=study_id,
        )
        return []
    consent_date = datetime.strptime(consent_date_s, "%Y-%m-%d")

    config_params = config(path=config_file, section="general")
    data_root = Path(config_params["data_root"])

    study_path: Path = data_root / "PROTECTED" / study_id
    interview_types: List[InterviewType] = [InterviewType.OPEN, InterviewType.PSYCHS]

    interview_parts: List[InterviewParts] = []
    # Fetched only once a renamed folder needs it, so most subjects make no extra query
    runsheet_entries: Optional[Dict[str, List[RunsheetEntry]]] = None
    for interview_type in interview_types:
        interview_type_path = (
            study_path / "raw" / subject_id / "interviews" / interview_type.value
        )

        if not interview_type_path.exists():
            # Routine: an active subject just hasn't had this interview type
            # yet. Not warning-worthy - the genuinely actionable version of
            # this ("runsheet says it happened, we don't have it") is already
            # surfaced by dpinterview-web's Missing issues dashboard, which
            # compares expected_interviews against what actually got imported.
            logger.debug(
                f"{subject_id}: Could not find {interview_type.value} interviews: \
{interview_type_path} does not exist."
            )
            continue
        type_dir_entries = list(interview_type_path.iterdir())
        interview_dirs = [d for d in type_dir_entries if d.is_dir()]

        interview_type_parts: List[InterviewParts] = []
        name_dated_dirs: List[Tuple[Path, date]] = []
        undated_paths: List[UndatedPath] = []
        for interview_dir in interview_dirs:
            name_date, name_time = parse_name_datetime(interview_dir.name)

            datetime_source: DatetimeSource = "name"
            if name_date is not None and name_time is not None:
                actual_interview_datetime = datetime.combine(name_date, name_time)
            else:
                override_datetime = lookup_override(
                    config_file=config_file, raw_path=interview_dir, subject_id=subject_id
                )
                if override_datetime is not None:
                    actual_interview_datetime = override_datetime
                    datetime_source = "staff_override"
                elif name_date is not None:
                    # A dropped time marks a hand-renamed folder: matched to the runsheet below
                    name_dated_dirs.append((interview_dir, name_date))
                    continue
                else:
                    undated_paths.append(UndatedPath(
                        interview_dir,
                        "datetime_parse",
                        f"No 'YYYY-MM-DD HH.MM.SS' prefix: {interview_dir.name}",
                    ))
                    continue

            interview_type_parts.append(
                build_interview_part(
                    interview_path=interview_dir,
                    actual_interview_datetime=actual_interview_datetime,
                    datetime_source=datetime_source,
                    interview_type=interview_type,
                    study_id=study_id,
                    subject_id=subject_id,
                    consent_date=consent_date,
                )
            )

        wav_files = [
            f for f in type_dir_entries
            if f.is_file()
            and f.suffix.lower() == ".wav"
            and not f.name.startswith(".check_sum_")
        ]

        for wav_file in wav_files:
            interview_datetime_str = wav_file.stem  # YYYYMMDDHHMMSS
            datetime_source = "name"
            try:
                actual_interview_datetime = datetime.strptime(
                    interview_datetime_str, "%Y%m%d%H%M%S"
                )
            except ValueError:
                override_datetime = lookup_override(
                    config_file=config_file, raw_path=wav_file, subject_id=subject_id
                )
                if override_datetime is None:
                    undated_paths.append(UndatedPath(
                        wav_file,
                        "datetime_parse",
                        f"No 'YYYYMMDDHHMMSS' name: {wav_file.name}",
                    ))
                    continue
                actual_interview_datetime = override_datetime
                datetime_source = "staff_override"

            interview_type_parts.append(
                build_interview_part(
                    interview_path=wav_file,
                    actual_interview_datetime=actual_interview_datetime,
                    datetime_source=datetime_source,
                    interview_type=interview_type,
                    study_id=study_id,
                    subject_id=subject_id,
                    consent_date=consent_date,
                )
            )

        # Loose media is imported on a staff override, else dated by its metadata below
        loose_files = [
            f for f in type_dir_entries
            if f.is_file()
            and not f.name.startswith(".")
            and f.suffix.lower() in MEDIA_SUFFIXES
        ]
        for loose_file in loose_files:
            override_datetime = lookup_override(
                config_file=config_file, raw_path=loose_file, subject_id=subject_id
            )
            if override_datetime is None:
                undated_paths.append(UndatedPath(
                    loose_file,
                    "loose_file",
                    f"Not in a dated interview folder: {loose_file.name}",
                ))
                continue

            interview_type_parts.append(
                build_interview_part(
                    interview_path=loose_file,
                    actual_interview_datetime=override_datetime,
                    datetime_source="staff_override",
                    interview_type=interview_type,
                    study_id=study_id,
                    subject_id=subject_id,
                    consent_date=consent_date,
                )
            )

        # Runs after every other part of this type is dated, to see which days are taken
        if name_dated_dirs or undated_paths:
            if runsheet_entries is None:
                runsheet_entries = fetch_runsheet_entries(
                    config_file=config_file, study_id=study_id, subject_id=subject_id
                )
            type_entries = runsheet_entries.get(interview_type.value, [])
        if name_dated_dirs:
            interview_type_parts.extend(
                match_name_dated_dirs(
                    config_file=config_file,
                    name_dated_dirs=name_dated_dirs,
                    dated_parts=interview_type_parts,
                    expected_days=[e.day for e in type_entries],
                    interview_type=interview_type,
                    study_id=study_id,
                    subject_id=subject_id,
                    consent_date=consent_date,
                )
            )
        # After name-dated folders, so their parts claim runsheet entries first
        if undated_paths:
            interview_type_parts.extend(
                match_undated_paths(
                    config_file=config_file,
                    undated_paths=undated_paths,
                    dated_parts=interview_type_parts,
                    runsheet_entries=type_entries,
                    interview_type=interview_type,
                    study_id=study_id,
                    subject_id=subject_id,
                    consent_date=consent_date,
                )
            )

        interview_type_parts = handle_multi_part_interviews(interview_type_parts)
        interview_parts.extend(interview_type_parts)

    return interview_parts


def fetch_known_fingerprints(
    config_file: Path, study_id: str
) -> Dict[str, KnownFingerprint]:
    """
    Fetches the fingerprints recorded for a study's interview files by earlier crawls.

    Args:
        config_file (Path): The path to the configuration file.
        study_id (str): The study ID.

    Returns:
        Dict[str, KnownFingerprint]: Recorded size, mtime and fingerprint by file path.
    """
    query = f"""
    SELECT f.file_path, f.file_size_mb, f.m_time, f.md5
    FROM public.files f
    JOIN public.interview_files ifl ON ifl.interview_file = f.file_path
    JOIN public.interview_parts ip ON ip.interview_path = ifl.interview_path
    JOIN public.interviews i ON i.interview_name = ip.interview_name
    WHERE i.study_id = '{study_id}' AND f.md5 IS NOT NULL
    """
    known_df = db.execute_sql(config_file=config_file, query=query)

    return {
        row.file_path: KnownFingerprint(
            file_size_mb=float(row.file_size_mb),
            m_time=row.m_time.to_pydatetime(),
            md5=row.md5,
        )
        for row in known_df.itertuples()
    }


def hash_file_worker(
    params: Tuple[InterviewFile, Path, Optional[KnownFingerprint]]
) -> File:
    """
    Hashes the file and returns a File object.

    Args:
        params (Tuple[InterviewFile, Path, Optional[KnownFingerprint]]): The InterviewFile,
            the config file, and the file's fingerprint from an earlier crawl, if any.
    """
    interview_file, config_file, known = params
    with_hash = orchestrator.is_crawler_hashing_required(config_file=config_file)

    file = File(
        file_path=interview_file.interview_file, with_hash=with_hash, known=known
    )
    return file


def generate_queries(
    interview_parts: List[InterviewParts],
    interview_files: List[InterviewFile],
    config_file: Path,
    progress: Progress,
    known_fingerprints: Dict[str, KnownFingerprint],
) -> List[str]:
    """
    Generates the SQL queries to insert the interview files into the database.

    Args:
        interviews (List[Interview]): A list of Interview objects.
        interview_files (List[InterviewFile]): A list of InterviewFile objects.
        config_file (Path): The path to the configuration file.
        progress (Progress): The progress bar.
        known_fingerprints (Dict[str, KnownFingerprint]): Earlier fingerprints by file path.
    """

    files: List[File] = []

    if orchestrator.is_crawler_hashing_required(config_file=config_file):
        logger.info(
            f"Hashing files ({len(known_fingerprints)} have a fingerprint from an earlier crawl)..."
        )
    else:
        logger.info("Skipping hashing files...")

    params = [
        (
            interview_file,
            config_file,
            known_fingerprints.get(str(interview_file.interview_file)),
        )
        for interview_file in interview_files
    ]

    num_processes = multiprocessing.cpu_count() / 2
    logger.info(f"Using {num_processes} processes")
    with multiprocessing.Pool(processes=int(num_processes)) as pool:
        task = progress.add_task("Hashing files...", total=len(interview_files))
        for result in pool.imap_unordered(hash_file_worker, params):
            files.append(result)
            progress.update(task, advance=1)
        progress.remove_task(task)

    sql_queries = []
    logger.info("Generating SQL queries...")
    # Insert the files
    for file in files:
        sql_queries.append(file.to_sql())

    # Create Interview Object from InterviewParts
    for interview_part in interview_parts:
        dp_dash_dict = dpdash.parse_dpdash_name(interview_part.interview_name)
        subject_id = dp_dash_dict["subject"]
        study_id = dp_dash_dict["study"]
        data_type = dp_dash_dict["data_type"]

        interview_type = InterviewType(utils.camel_case_split(data_type)[0])  # type: ignore
        interview = Interview(
            interview_name=interview_part.interview_name,
            interview_type=interview_type,
            subject_id=subject_id,  # type: ignore
            study_id=study_id,  # type: ignore
        )

        sql_queries.append(interview.to_sql())

    # Insert the interviews parts
    for interview_part in interview_parts:
        sql_queries.append(interview_part.to_sql())

    # Insert the interview files
    for interview_file in interview_files:
        sql_queries.append(interview_file.to_sql())

    return sql_queries


def import_interviews(config_file: Path, study_id: str, progress: Progress) -> None:
    """
    Imports the interviews into the database.

    Args:
        config_file (Path): The path to the configuration file.
    """

    # Get the subjects
    subjects = core.get_subject_ids(config_file=config_file, study_id=study_id)
    subject_active_status = core.get_subject_active_status(
        config_file=config_file, study_id=study_id
    )

    # Get the interviews
    logger.info(f"Fetching interviews for {study_id}")
    interview_parts: List[InterviewParts] = []

    task = progress.add_task("Fetching interviews for subjects", total=len(subjects))
    for subject_id in subjects:
        progress.update(
            task, advance=1, description=f"Fetching {subject_id}'s interviews..."
        )
        interview_parts.extend(
            fetch_interviews(
                config_file=config_file,
                subject_id=subject_id,
                study_id=study_id,
                is_active=subject_active_status.get(subject_id),
            )
        )
    progress.remove_task(task)

    # Get the interview files
    logger.info("Fetching interview files...")
    interview_files: List[InterviewFile] = []
    ignored_files = fetch_ignored_files(config_file=config_file, study_id=study_id)

    interview_counter = 0
    task = progress.add_task("Fetching interview files...", total=len(interview_parts))
    for interview_part in interview_parts:
        interview_counter += 1
        progress.update(task, advance=1)
        interview_files.extend(
            fetch_interview_files(
                interview_part=interview_part,
                config_file=config_file,
                study_id=study_id,
                ignored_files=ignored_files,
            )
        )
    progress.remove_task(task)

    # Generate the SQL queries to import the interview files
    sql_queries = generate_queries(
        interview_parts=interview_parts,
        interview_files=interview_files,
        config_file=config_file,
        progress=progress,
        known_fingerprints=fetch_known_fingerprints(
            config_file=config_file, study_id=study_id
        ),
    )

    # Execute the SQL queries
    db.execute_queries(
        config_file=config_file,
        queries=sql_queries,
        show_commands=False,
        failure_stage="import_interview_files:ampscz",
        failure_identifier=study_id,
        failure_identifier_type="study",
    )

    # Successfully-imported parts may have previously failed to date-parse
    # (recorded in pipeline_failures, then matched to a runsheet entry via a
    # staff-confirmed datetime_overrides row) - close the loop on both now
    # that the import actually succeeded. No-ops for normally-parsed files:
    # there's no matching pipeline_failures/datetime_overrides row to update.
    paths_with_files = {f.interview_path for f in interview_files}
    for interview_part in interview_parts:
        identifier = str(interview_part.interview_path)
        # A part without files keeps the no_media_files row just recorded for it
        if interview_part.interview_path in paths_with_files:
            db.resolve_failure(
                config_file=config_file, stage=MODULE_NAME, identifier=identifier
            )
        datetime_overrides.mark_consumed(config_file=config_file, identifier=identifier)


def mark_unique_interviews_as_primary(config_file: Path, study_id: str) -> None:
    """
    Marks an interview's only usable part as primary, if it has no primary yet. Parts marked
    duplicate, or with every file ignored, are not usable; several usable parts are left to staff.

    Args:
        config_file (Path): The path to the configuration file.
        study_id (str): The study ID.

    Returns:
        None
    """
    # An existing primary may already be at TranscribeMe, so a second is never added beside it
    query = f"""
    WITH parts AS (
        SELECT
            ip.interview_path, ip.interview_name, ip.interview_day, ip.is_primary,
            ip.is_duplicate IS NOT TRUE
                AND (COUNT(ifl.interview_file) = 0 OR BOOL_OR(ifl.ignored IS NOT TRUE)) AS usable
        FROM public.interview_parts ip
        JOIN public.interviews i ON ip.interview_name = i.interview_name
        LEFT JOIN public.interview_files ifl ON ifl.interview_path = ip.interview_path
        WHERE i.study_id = '{study_id}'
        GROUP BY ip.interview_path
    ),
    resolvable AS (
        SELECT interview_name, interview_day
        FROM parts
        GROUP BY interview_name, interview_day
        HAVING COUNT(*) FILTER (WHERE usable) = 1
            AND COUNT(*) FILTER (WHERE is_primary) = 0
    )
    UPDATE public.interview_parts ip
    SET is_primary = true
    FROM parts
    JOIN resolvable USING (interview_name, interview_day)
    WHERE ip.interview_path = parts.interview_path AND parts.usable;
    """

    db.execute_queries(config_file=config_file, queries=[query])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog=MODULE_NAME, description="Gather metadata for files."
    )
    parser.add_argument(
        "-c", "--config", type=str, help="Path to the config file.", required=False
    )

    args = parser.parse_args()

    # Check if parseer has config file
    if args.config:
        config_file = Path(args.config).resolve()
        if not config_file.exists():
            logger.error(f"Error: Config file '{config_file}' does not exist.")
            sys.exit(1)
    else:
        if cli.confirm_action("Using default config file."):
            config_file = utils.get_config_file_path()
        else:
            sys.exit(1)
    utils.configure_logging(
        config_file=config_file, module_name=MODULE_NAME, logger=logger
    )

    console.rule(f"[bold red]{MODULE_NAME}")
    logger.info(f"Using config file: {config_file}")

    # Without an [ffmpeg] binary path, ffprobe runs through singularity as in 02_metadata
    try:
        ffmpeg_bin_path = config(path=config_file, section="ffmpeg").get("ffmpeg_bin_path")
    except ValueError:
        ffmpeg_bin_path = None
    if ffmpeg_bin_path:
        ffprobe.set_ffmpeg_bin_path(ffmpeg_bin_path)
    if not ffprobe.can_probe(config_file):
        logger.warning("ffprobe is unavailable: undated folders and loose files will not be dated by metadata")

    study_ids = orchestrator.get_studies(config_file=config_file)
    with utils.get_progress_bar() as progress:
        study_task = progress.add_task("Importing interviews...", total=len(study_ids))
        for study_id in study_ids:
            progress.update(
                study_task,
                advance=1,
                description=f"Importing interviews for {study_id}...",
            )
            import_interviews(
                config_file=config_file, study_id=study_id, progress=progress
            )
            logger.info(f"Marking unique interviews as primary for {study_id}")
            mark_unique_interviews_as_primary(
                config_file=config_file, study_id=study_id
            )

    logger.info("[bold green]Done!", extra={"markup": True})
