#!/usr/bin/env python
"""
Gives an interview that only has separate m4a files one combined recording, before audio QC:
two speakers' tracks of one meeting are mixed, and extra copies of one recording are ignored.
Anything else is left to staff. Source files are never changed.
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
from typing import List, NamedTuple, Optional, Union

from rich.logging import RichHandler

from pipeline import orchestrator
from pipeline.helpers import cli, db, ffmpeg, ffprobe, utils
from pipeline.helpers.speaker_tracks import SpeakerTrack, SpeechMatch, have_same_contents
from pipeline.models.files import File
from pipeline.models.interview_files import InterviewFile

MODULE_NAME = "pipeline.runners.ampscz.combine_speaker_tracks"

# One meeting's tracks have equal lengths: all prod pairs that matched were within 0.05 s (2026-12-23)
MAX_LENGTH_GAP_S = 0.1

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)

console = utils.get_console()


class Recording(NamedTuple):
    """One of an interview's m4a files."""

    path: Path
    part_path: Path
    tags: str
    in_primary: bool

    @property
    def is_combined(self) -> bool:
        """Whether the crawler tagged it as the combined recording."""
        return "combined" in self.tags


class Candidate(NamedTuple):
    """An interview whose only recordings are several m4a files."""

    interview_name: str
    interview_type: str
    subject_id: str
    study_id: str
    recordings: List[Recording]


class Resolution(NamedTuple):
    """What to do with a candidate: mix the two tracks, or keep the one recording there is."""

    recordings: List[Recording]  # one of each set of copies
    copies: List[Recording]
    match: Optional[SpeechMatch]  # None when there is a single recording


def fetch_candidates(config_file: Path, study_ids: List[str]) -> List[Candidate]:
    """
    Fetches interviews with several m4a files, no other recording, and nothing yet for audio QC to take.

    Args:
        config_file (Path): Path to the config file.
        study_ids (List[str]): The studies to look in.

    Returns:
        List[Candidate]: The interviews, by name.
    """
    studies = ", ".join(f"'{db.santize_string(study_id)}'" for study_id in study_ids)
    query = f"""
    WITH recordings AS (
        SELECT
            i.interview_name, i.interview_type, i.subject_id, i.study_id,
            ip.interview_path, COALESCE(ip.is_primary, FALSE) AS is_primary,
            ifl.interview_file, ifl.interview_file_tags, f.md5, f.file_size_mb
        FROM public.interviews i
        JOIN public.interview_parts ip ON ip.interview_name = i.interview_name
        -- A part without files stays as a row, since it may be a recording the crawler cannot read
        LEFT JOIN public.interview_files ifl
            ON ifl.interview_path = ip.interview_path AND ifl.ignored IS NOT TRUE
        LEFT JOIN public.files f ON f.file_path = ifl.interview_file
        WHERE i.study_id IN ({studies}) AND ip.is_duplicate IS NOT TRUE
    ),
    candidates AS (
        SELECT interview_name
        FROM recordings r
        GROUP BY interview_name
        HAVING COUNT(interview_file) > 1
            AND BOOL_AND(COALESCE(LOWER(RIGHT(interview_file, 4)) = '.m4a', FALSE))
            -- Exactly one combined file in the primary part is already on its way
            AND COUNT(*) FILTER (
                WHERE is_primary AND POSITION('combined' IN interview_file_tags) > 0
            ) <> 1
            AND NOT EXISTS (
                SELECT 1 FROM public.transcript_files t
                WHERE t.identifier_type = 'interview' AND t.identifier_name = r.interview_name
            )
            AND NOT EXISTS (
                SELECT 1
                FROM public.interview_parts ip
                JOIN public.interview_files ifl ON ifl.interview_path = ip.interview_path
                LEFT JOIN transcribeme.wav_conversion wc ON wc.wc_source_path = ifl.interview_file
                WHERE ip.interview_name = r.interview_name
                    -- Converted before, or mixed before and since ignored by staff
                    AND (wc.wc_source_path IS NOT NULL
                        OR POSITION('mixed' IN ifl.interview_file_tags) > 0)
            )
    )
    SELECT r.*
    FROM recordings r
    JOIN candidates USING (interview_name)
    -- The push guard cannot recognise a mix, so a source also filed under another interview goes to staff
    WHERE NOT EXISTS (
        SELECT 1
        FROM recordings own
        JOIN public.files copy
            ON copy.md5 = own.md5 AND copy.file_size_mb = own.file_size_mb
        JOIN public.interview_files ifl ON ifl.interview_file = copy.file_path
        JOIN public.interview_parts ip ON ip.interview_path = ifl.interview_path
        WHERE own.interview_name = r.interview_name AND ip.interview_name <> r.interview_name
    )
    ORDER BY r.interview_name, r.interview_file
    """
    rows = db.execute_sql(config_file=config_file, query=query)

    return [
        Candidate(
            interview_name=str(interview_name),
            interview_type=group["interview_type"].iloc[0],
            subject_id=group["subject_id"].iloc[0],
            study_id=group["study_id"].iloc[0],
            recordings=[
                Recording(
                    path=Path(row.interview_file),
                    part_path=Path(row.interview_path),
                    tags=row.interview_file_tags,
                    in_primary=bool(row.is_primary),
                )
                for row in group.itertuples()
            ],
        )
        for interview_name, group in rows.groupby("interview_name", sort=True)
    ]


def resolve(candidate: Candidate) -> Union[Resolution, str]:
    """
    Decides whether a candidate's files are copies of one recording or two speakers of one meeting.

    Args:
        candidate (Candidate): The interview.

    Returns:
        Union[Resolution, str]: What to do, or why it is left to staff.
    """
    # Kept first among copies: the primary part's file, then one tagged combined
    ordered = sorted(candidate.recordings, key=lambda r: (not r.in_primary, not r.is_combined))
    distinct: List[Recording] = []
    copies: List[Recording] = []
    for recording in ordered:
        is_copy = any(have_same_contents(recording.path, kept.path) for kept in distinct)
        (copies if is_copy else distinct).append(recording)

    if len(distinct) == 1:
        if not distinct[0].is_combined:
            return "copies of one file that is not tagged as the combined recording"
        return Resolution(distinct, copies, match=None)
    if len(distinct) > 2:
        return f"{len(distinct)} different recordings"

    lengths = [ffprobe.get_duration(recording.path) for recording in distinct]
    if None in lengths:
        return "a recording has no readable length"
    gap_s = abs(lengths[0] - lengths[1])  # type: ignore
    if gap_s > MAX_LENGTH_GAP_S:
        return f"lengths differ by {gap_s:.1f} s"

    match = SpeakerTrack(distinct[0].path).compare(SpeakerTrack(distinct[1].path))
    if not match.takes_turns:
        return (
            f"equal lengths, but the speakers do not clearly take turns "
            f"(score {match.score:.1f}, offset {match.offset_s:.1f} s)"
        )
    return Resolution(distinct, copies, match)


def construct_mix_path(config_file: Path, candidate: Candidate) -> Path:
    """
    Constructs the path of an interview's mixed recording, beside its other processed audio.

    Args:
        config_file (Path): Path to the config file.
        candidate (Candidate): The interview.

    Returns:
        Path: The path, whose directory exists.
    """
    data_root = orchestrator.get_data_root(config_file=config_file, enforce_real=True)
    subject_root = data_root / "PROTECTED" / candidate.study_id / "processed" / candidate.subject_id
    mix_dir = subject_root / "interviews" / candidate.interview_type / "mixed_audio"
    mix_dir.mkdir(parents=True, exist_ok=True)
    return mix_dir / f"{candidate.interview_name}.m4a"


def apply_resolution(config_file: Path, candidate: Candidate, resolution: Resolution) -> None:
    """
    Leaves the interview with one combined file in its primary part, and logs what was done.

    Args:
        config_file (Path): Path to the config file.
        candidate (Candidate): The interview.
        resolution (Resolution): What to do.
    """
    part_path = resolution.recordings[0].part_path
    ignored = list(resolution.copies)
    queries: List[str] = []

    if resolution.match is None:
        action = f"Kept {resolution.recordings[0].path}"
    else:
        mix_path = construct_mix_path(config_file=config_file, candidate=candidate)
        ffmpeg.mix_audio(sources=[r.path for r in resolution.recordings], target=mix_path)
        queries.append(File(file_path=mix_path).to_sql())
        queries.append(
            InterviewFile(
                interview_path=part_path, interview_file=mix_path, tags="audio,combined,mixed"
            ).to_sql()
        )
        # A track also tagged combined would leave audio QC with several to choose from
        ignored += [r for r in resolution.recordings if r.is_combined]
        sources = " and ".join(str(r.path) for r in resolution.recordings)
        action = (
            f"Mixed {sources} into {mix_path} "
            f"(score {resolution.match.score:.1f}, offset {resolution.match.offset_s:.1f} s)"
        )

    queries += [InterviewFile.ignore_file(r.path) for r in ignored]
    if not any(r.in_primary for r in candidate.recordings):
        queries.append(
            f"""
            UPDATE public.interview_parts SET is_primary = TRUE
            WHERE interview_path = '{db.santize_string(part_path)}';
            """
        )

    def on_write_failed() -> None:
        raise RuntimeError("Could not record the combined recording")

    db.execute_queries(
        config_file=config_file, queries=queries, show_commands=False, on_failure=on_write_failed
    )
    if ignored:
        action += f"; ignored {', '.join(str(r.path) for r in ignored)}"
    orchestrator.log(
        config_file=config_file,
        module_name=MODULE_NAME,
        message=f"{candidate.interview_name}: {action}",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog=MODULE_NAME, description="Combine separate speaker tracks before audio QC."
    )
    parser.add_argument(
        "-c", "--config", type=str, help="Path to the config file.", required=False
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Report each decision without writing anything."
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

    ffmpeg_bin_path = utils.config(config_file, section="ffmpeg").get("ffmpeg_bin_path")
    if ffmpeg_bin_path:
        ffmpeg.set_ffmpeg_bin_path(ffmpeg_bin_path)
        ffprobe.set_ffmpeg_bin_path(ffmpeg_bin_path)

    candidates = fetch_candidates(
        config_file=config_file, study_ids=orchestrator.get_studies(config_file=config_file)
    )
    logger.info(f"Found {len(candidates)} interviews with several m4a files only")

    n_mixed = n_copies = n_failed = 0
    for candidate in candidates:
        try:
            resolution = resolve(candidate)
            if isinstance(resolution, str):
                logger.info(f"{candidate.interview_name}: left to staff, {resolution}")
                continue
            if args.dry_run:
                kind = "copies" if resolution.match is None else f"would mix, {resolution.match}"
                logger.info(f"{candidate.interview_name}: {kind}")
            else:
                apply_resolution(
                    config_file=config_file, candidate=candidate, resolution=resolution
                )
            n_copies += resolution.match is None
            n_mixed += resolution.match is not None
        except Exception as e:  # pylint: disable=broad-except
            n_failed += 1
            logger.error(f"{candidate.interview_name}: {e}")
            if not args.dry_run:
                db.record_failure(
                    config_file=config_file,
                    stage=MODULE_NAME,
                    error_code="track_combine_failed",
                    identifier=candidate.interview_name,
                    error=e,
                    identifier_type="interview_name",
                    study_id=candidate.study_id,
                    subject_id=candidate.subject_id,
                )

    logger.info(
        f"{'Dry run: ' if args.dry_run else ''}{n_mixed} mixed, {n_copies} reduced to one copy, "
        f"{n_failed} failed, {len(candidates) - n_mixed - n_copies - n_failed} left to staff"
    )
