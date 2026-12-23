#!/usr/bin/env python
"""
Convert Interview Audio to a standardized (WAV) format.
QC the audio files to pass basic checks.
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
import json
import logging
from datetime import datetime
from typing import Any, Dict, Optional, Tuple, List

import librosa
import numpy as np
import soundfile as sf
import webrtcvad
from rich.logging import RichHandler

from pipeline import orchestrator
from pipeline.helpers import cli, db, ffmpeg, ffprobe, utils
from pipeline.helpers.timer import Timer
from pipeline.models.files import File
from pipeline.models.transcribeme.audio_qc import AudioQC
from pipeline.models.transcribeme.wav_conversion import WavConversion

MODULE_NAME = "pipeline.runners.ampscz.qc_interview_audio"

# Frames per block in frame_rms; bounds its working memory to ~70 MB at the default frame length
RMS_BLOCK_FRAMES = 8192

# Longer recordings go to staff review instead of QC
MAX_DURATION_SECONDS = 5 * 60 * 60

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    # "format": "%(asctime)s - %(process)d - %(name)s - %(levelname)s - %(message)s",
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)

console = utils.get_console()

noisy_modules: List[str] = ["numba.core.byteflow", "numba.core.interpreter"]
utils.silence_logs(noisy_modules=noisy_modules)


def frame_rms(y: np.ndarray, frame_length: int, hop_length: int) -> np.ndarray:
    """
    Computes librosa.feature.rms(y=y)[0] block by block, with identical output.

    librosa holds every overlapping frame at once, frame_length / hop_length times the signal.

    Args:
        y (np.ndarray): Mono signal.
        frame_length (int): Samples per frame.
        hop_length (int): Samples between frame starts.

    Returns:
        np.ndarray: RMS of each centered frame.
    """
    # librosa's centering: zero-pad half a frame at each end
    y_padded = np.pad(y, frame_length // 2)
    n_frames = 1 + (len(y_padded) - frame_length) // hop_length

    blocks = []
    for start in range(0, n_frames, RMS_BLOCK_FRAMES):
        stop = min(start + RMS_BLOCK_FRAMES, n_frames)
        segment = y_padded[start * hop_length: (stop - 1) * hop_length + frame_length]
        blocks.append(
            librosa.feature.rms(
                y=segment, frame_length=frame_length, hop_length=hop_length, center=False
            )[0]
        )
    return np.concatenate(blocks)


def probe_duration(source_path: Path) -> Optional[float]:
    """
    Reads a recording's duration from its container header, without decoding. Never raises.

    Args:
        source_path (Path): The source recording.

    Returns:
        Optional[float]: Duration in seconds, or None if ffprobe fails or reports none.
    """
    # System ffprobe, matching the system ffmpeg that convert_audio uses here
    try:
        result = ffprobe.ffprobe(file_path=source_path)
        duration = json.loads(result.json).get("format", {}).get("duration")
        return float(duration) if result.return_code == 0 and duration else None
    except (ValueError, OSError) as e:
        logger.warning(f"Could not probe the duration of {source_path}: {e}")
        return None


def qc_audio_file(
    file_path: Path,
    ref_rms: float = 2e-5,  # reference RMS for dB SPL (20 μPa) - threshold for human hearing
    # basic checks
    min_duration_seconds: float = 1.0,
    max_duration_seconds: float = MAX_DURATION_SECONDS,
    min_spl_db: float = 50.0,  # minimum SPL in dB
    # silence detection
    silence_rms_thresh: float = 0.001,
    max_silence_proportion: float = 0.5,
    # clipping
    clipping_amplitude_thresh: float = 0.99,
    max_clipping_proportion: float = 0.01,
    # DC offset
    max_dc_offset: float = 0.01,
    # Voice activity
    vad_mode: int = 2,  # 0–3 more aggressive
    min_voice_proportion: float = 0.1,
) -> Tuple[bool, Dict[str, Any], Dict[str, bool]]:
    """
    Minimal QC for wav/flac audio:
    - Level checks (RMS, peak, DC offset)
    - Silence proportion
    - Clipping proportion
    - Rough SNR estimate
    - Voice activity proportion via WebRTC VAD

    Returns
    -------
    passed : bool
        True if all checks pass
    metrics : dict
        Computed metrics for logging/threshold tuning
    fails : dict
        Which rule(s) failed
    """

    if not file_path.exists():
        raise FileNotFoundError(f"Audio file not found: {file_path}")

    # 0) Backstop for sources ffprobe could not time: check the header before loading
    # A WAV past 4 GB reports only 4 GB of frames: still > 5 h up to 48 kHz stereo
    info = sf.info(str(file_path))
    header_duration = info.frames / info.samplerate
    if header_duration > max_duration_seconds:
        return (
            False,
            {
                "sample_rate": info.samplerate,
                "channels": info.channels,
                "duration_seconds": header_duration,
            },
            {"too_long": True},
        )

    # 1) Read (always_2d to get channels); float32 holds 16-bit PCM exactly
    y, sr = sf.read(str(file_path), always_2d=True, dtype="float32")
    n_channels = y.shape[1]
    # collapse to mono
    y_mono = np.mean(y, axis=1)
    del y
    n_samples = len(y_mono)
    duration = n_samples / sr

    # Guard against empty/invalid audio payloads (e.g., a converted WAV with no samples).
    if sr <= 0 or n_samples == 0:
        metrics: Dict[str, Any] = {
            "sample_rate": sr,
            "channels": n_channels,
            "duration_seconds": duration,
            "n_samples": n_samples,
        }
        fails: Dict[str, bool] = {"empty_audio": True}
        return False, metrics, fails

    # 2) Level metrics
    overall_rms = float(np.sqrt(np.mean(y_mono**2)))
    peak_amplitude = float(np.max(np.abs(y_mono)))
    dc_offset = float(np.abs(np.mean(y_mono)))

    spl_db = 20 * np.log10(overall_rms / ref_rms)
    dbfs = 20 * np.log10(overall_rms)  # dBFS (0dBFS = max digital level)

    # 3) Frame‐level RMS -> silence proportion
    frame_length = 2048
    hop_length = 512
    rms_frames = frame_rms(y_mono, frame_length=frame_length, hop_length=hop_length)
    silence_proportion = float(np.mean(rms_frames < silence_rms_thresh))

    # 4) Clipping
    clipping_proportion = float(np.mean(np.abs(y_mono) >= clipping_amplitude_thresh))

    # 5) Rough SNR (signal vs. quiet‐frame RMS)
    sorted_rms = np.sort(rms_frames)
    floor_count = max(1, int(0.2 * len(sorted_rms)))
    noise_floor = float(np.median(sorted_rms[:floor_count]))
    noise_floor = max(noise_floor, 1e-9)  # avoid divide‐by‐zero
    # snr_db = 20.0 * np.log10(overall_rms / noise_floor)

    # 6) Voice Activity via WebRTC VAD
    # pick a VAD‐friendly sampling rate
    # https://github.com/wiseman/py-webrtcvad/issues/3
    VAD_RATES = (8000, 16000, 32000)
    if sr in VAD_RATES:
        y_vad = y_mono
        vad_sr = sr
    else:
        # choose the closest supported rate (or just hard‐code 16000)
        vad_sr = min(VAD_RATES, key=lambda r: abs(r - sr))
        # resample float32 -> float32
        y_vad = librosa.resample(y_mono, orig_sr=sr, target_sr=vad_sr)

    # now pack into 16‐bit PCM
    pcm16 = (y_vad * 32767).astype(np.int16)

    # run VAD on y_vad @ vad_sr
    vad = webrtcvad.Vad(vad_mode)
    frame_ms = 30
    frame_samples = int(vad_sr * frame_ms / 1000)
    voiced, total = 0, 0
    for offset in range(0, len(pcm16) - frame_samples + 1, frame_samples):
        is_speech = vad.is_speech(
            pcm16[offset: offset + frame_samples].tobytes(), sample_rate=vad_sr
        )
        voiced += 1 if is_speech else 0
        total += 1

    voice_proportion = voiced / max(1, total)

    # 7) Compile metrics & fails
    metrics: Dict[str, Any] = {
        "sample_rate": sr,
        "channels": n_channels,
        "spl_db": spl_db,
        "dbfs": dbfs,
        "duration_seconds": duration,
        "overall_rms": overall_rms,
        "peak_amplitude": peak_amplitude,
        "dc_offset": dc_offset,
        "silence_proportion": silence_proportion,
        "clipping_proportion": clipping_proportion,
        "voice_proportion": voice_proportion,
    }

    fails: Dict[str, bool] = {
        "too_short": duration < min_duration_seconds,
        "low_spl": spl_db < min_spl_db,
        "too_much_silence": silence_proportion >= max_silence_proportion,
        "all_zero_peak": peak_amplitude <= 0.0,
        "too_much_clipping": clipping_proportion > max_clipping_proportion,
        "high_dc_offset": dc_offset > max_dc_offset,
        "low_voice_activity": voice_proportion < min_voice_proportion,
    }

    # Drop fails that are not true
    fails = {k: v for k, v in fails.items() if v}

    passed = not any(fails.values())
    return passed, metrics, fails


def get_file_to_process(
    config_file: Path, study_id: str, skipped_files: List[Path]
) -> Optional[Tuple[Path, str, str, str, str]]:
    """
    Get the next file to process from the database.

    This function queries the database for interviews that have not been
    transcribed yet.

    Args:
        config_file (Path): Path to the config file.
        study_id (str): Study ID to filter the interviews.
        skipped_files (List[Path]): List of files to skip.

    Returns:
        Optional[Tuple[Path, str, str, str, str]]: A tuple containing the audio path,
            interview type, interview name, subject ID, and study ID.
            Returns None if no files are found.
    """
    query = f"""
    WITH interview_file_counts AS (
        SELECT
            interview_name,
            COUNT(*) as file_count
        FROM public.interview_files
        LEFT JOIN public.interview_parts USING (interview_path)
        LEFT JOIN public.interviews USING (interview_name)
        WHERE public.interview_files.ignored IS FALSE AND
            public.interview_parts.is_duplicate IS FALSE AND
            public.interview_parts.is_primary IS TRUE AND
            public.interview_files.interview_file_tags LIKE '%%audio%%' AND
            public.interview_files.interview_file_tags LIKE '%%combined%%'
        GROUP BY interview_name
    ),
    available_audio_files AS (
        SELECT
            interview_file AS audio_file,
            i.interview_name,
            public.interviews.interview_type,
            public.interviews.subject_id,
            public.interviews.study_id
        FROM public.interview_files
        LEFT JOIN public.interview_parts USING (interview_path)
        LEFT JOIN public.interviews USING (interview_name)
        JOIN interview_file_counts i ON i.interview_name = public.interviews.interview_name
        WHERE public.interview_files.ignored IS FALSE AND
            public.interview_parts.is_duplicate IS FALSE AND
            public.interview_parts.is_primary IS TRUE AND
            public.interview_files.interview_file_tags LIKE '%%audio%%' AND
            public.interview_files.interview_file_tags LIKE '%%combined%%' AND
            i.file_count = 1  -- Only include interviews with exactly one audio file
    ), available_transcript_files AS (
        SELECT public.transcript_files.transcript_file, public.transcript_files.identifier_name AS interview_name
        FROM public.transcript_files
        WHERE public.transcript_files.identifier_type = 'interview'
    )
    SELECT audio_file, interview_name, interview_type, subject_id, study_id
    FROM available_audio_files
    LEFT JOIN available_transcript_files USING (interview_name)
    WHERE available_transcript_files.transcript_file IS NULL AND  -- not yet transcribed
        study_id = '{study_id}' AND
        available_audio_files.audio_file NOT IN (  -- exclude files already in QC or conversion
            SELECT wc_source_path
            FROM transcribeme.audio_qc
            LEFT JOIN transcribeme.wav_conversion
                ON transcribeme.wav_conversion.wc_destination_path =
                    transcribeme.audio_qc.aqc_source_path
        ) AND
        available_audio_files.audio_file NOT IN (
            SELECT wc_source_path
            FROM transcribeme.wav_conversion
        ) AND
        NOT EXISTS (  -- exclude interviews already sent with another recording
            SELECT 1
            FROM transcribeme.transcribeme_push
            JOIN transcribeme.wav_conversion
                ON transcribeme.wav_conversion.wc_destination_path =
                    transcribeme.transcribeme_push.transcription_source_path
            JOIN public.interview_files sent_files
                ON sent_files.interview_file = transcribeme.wav_conversion.wc_source_path
            JOIN public.interview_parts sent_parts
                ON sent_parts.interview_path = sent_files.interview_path
            WHERE sent_parts.interview_name = available_audio_files.interview_name
        ) AND
        available_audio_files.audio_file NOT IN (
            -- exclude skipped files
            {",".join([f"'{db.santize_string(str(f))}'" for f in skipped_files]) if skipped_files else "''"}
        )
    ORDER BY available_audio_files.interview_name
    LIMIT 1
    """

    result_df = db.execute_sql(
        config_file=config_file,
        query=query,
    )

    if result_df.empty:
        return None

    audio_path = Path(result_df.iloc[0]["audio_file"])
    interview_name = result_df.iloc[0]["interview_name"]
    interview_type = result_df.iloc[0]["interview_type"]
    subject_id = result_df.iloc[0]["subject_id"]
    study_id = result_df.iloc[0]["study_id"]

    return audio_path, interview_name, interview_type, subject_id, study_id


def get_subject_interviews_root(
    config_file: Path, subject_id: str, study_id: str
) -> Path:
    """
    Get the root directory for the subject's interviews.

    Args:
        config_file (Path): Path to the config file.
        subject_id (str): Subject ID.
        study_id (str): Study ID.

    Returns:
        Path: Path to the subject's interviews root directory.
    """
    data_root = orchestrator.get_data_root(config_file=config_file, enforce_real=True)
    subject_root = data_root / "PROTECTED" / study_id / "processed" / subject_id
    subject_interviews_root = subject_root / "interviews"

    return subject_interviews_root


def construct_temp_wav_file_path(
    subject_interviews_root: Path, interview_name: str, interview_type: str
) -> Path:
    """
    Construct the path for the pending WAV file.

    Files are held here, while waiting for QC results

    Args:
        subject_journals_root (Path): Path to the subject's journals root directory.
        journal_name (str): Name of the journal.

    Returns:
        Path: Path to the pending WAV file.
    """
    interview_type_root = subject_interviews_root / interview_type
    wav_file_path = interview_type_root / "temp_audio" / f"{interview_name}.wav"
    if not wav_file_path.parent.exists():
        wav_file_path.parent.mkdir(parents=True, exist_ok=True)
    return wav_file_path


def log_qc_results(
    source_path: Path,
    passed: bool,
    metrics: Dict[str, Any],
    fails: Dict[str, bool],
    qc_duration_s: float,
    wav_conversion: WavConversion,
    config_file: Path,
) -> None:
    """
    Log the results of the audio QC.

    Args:
        source_path (Path): Path to the audio file.
        passed (bool): Whether the QC passed.
        metrics (Dict[str, Any]): Metrics collected during the QC.
        fails (Dict[str, bool]): Reasons for failure if the QC did not pass.
        config_file (Path): Path to the config file.
    """
    qc = AudioQC(
        aqc_source_path=source_path,
        aqc_passed=passed,
        aqc_metrics=metrics,
        aqc_fail_reasons=fails,
        aqc_duration_s=qc_duration_s,
        aqc_timestamp=datetime.now(),
    )

    wav_file = File(file_path=wav_conversion.wc_destination_path)

    db.execute_queries(
        config_file=config_file,
        queries=[
            wav_file.to_sql(),
            # A recording staff replaced left its rows on this same WAV path
            *wav_conversion.clear_replaced_queries(),
            wav_conversion.to_sql(),
            qc.to_sql(),
        ],
    )


def handle_post_qc(wav_conversion: WavConversion, qc_pass: bool) -> WavConversion:
    """
    Handle QC results:
    fail - moving the file to a failed directory.
    pass - moving the file to the pending path.

    Args:
        wav_conversion (WavConversion): The WavConversion object containing the file paths.
    """
    dest_dir = None
    if qc_pass:
        passed_dir = wav_conversion.wc_destination_path.parent.parent / "pending_audio"
        if not passed_dir.exists():
            passed_dir.mkdir(parents=True, exist_ok=True)
        dest_dir = passed_dir
    else:
        failed_dir = wav_conversion.wc_destination_path.parent.parent / "rejected_audio"
        if not failed_dir.exists():
            failed_dir.mkdir(parents=True, exist_ok=True)
        dest_dir = failed_dir

    # Move the file to the appropriate directory
    new_path = dest_dir / wav_conversion.wc_destination_path.name
    wav_conversion.wc_destination_path.rename(new_path)

    logger.info(
        f"Moved {wav_conversion.wc_destination_path} to {new_path}",
        extra={"markup": True},
    )

    # Update the WavConversion object with the new path
    wav_conversion.wc_destination_path = new_path
    return wav_conversion


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog=MODULE_NAME, description="Run Quick QC on video files."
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

    config_params = utils.config(config_file, section="general")

    # studies = orchestrator.get_studies(config_file=config_file)
    studies = [
        "PronetBI",
        "PronetCA",
        "PronetCM",
        "PronetGA",
        "PronetHA",
        "PronetIR",
        "PronetKC",
        "PronetLA",
        "PronetMA",
        "PronetMT",
        "PronetMU",
        "PronetNC",
        "PronetNL",
        "PronetNN",
        "PronetOH",
        "PronetOR",
        "PronetPA",
        "PronetPI",
        "PronetPV",
        "PronetSD",
        "PronetSF",
        "PronetSH",
        "PronetSI",
        "PronetSL",
        "PronetTE",
        "PronetUR",
        "PronetWU",
        "PronetYA",
    ]

    ffmpeg_params = utils.config(config_file, section="ffmpeg")
    ffmpeg_bin_path = ffmpeg_params.get("ffmpeg_bin_path", None)
    if ffmpeg_bin_path:
        ffmpeg.set_ffmpeg_bin_path(ffmpeg_bin_path)

    COUNTER = 0

    logger.info("Starting audio_qc loop...", extra={"markup": True})
    study_id = studies[0]
    logger.info(f"Using study: {study_id}")

    skipped_files: List[Path] = []

    while True:
        file_to_process = get_file_to_process(
            config_file=config_file, study_id=study_id, skipped_files=skipped_files
        )

        if file_to_process is None:
            if study_id == studies[-1]:
                # Log if any files were processed
                if COUNTER > 0:
                    orchestrator.log(
                        config_file=config_file,
                        module_name=MODULE_NAME,
                        message=f"QC'd {COUNTER} interview audio files across all studies.",
                    )
                    COUNTER = 0

                # Exit if all studies are done
                logger.info(
                    "No more audio journals to process. Exiting.",
                    extra={"markup": True},
                )
                sys.exit(0)
            else:
                study_id = studies[studies.index(study_id) + 1]
                logger.info(f"Switching to study: {study_id}", extra={"markup": True})
                continue

        COUNTER += 1
        audio_path, interview_name, interview_type, subject_id, study_id = (
            file_to_process
        )

        if not audio_path.exists():
            skipped_files.append(audio_path)
            logger.warning(f"Skipped missing audio file: {audio_path}")
            continue

        logger.info(
            f"Handling Audio: {audio_path}",
            extra={"markup": True},
        )

        # Flag overlong recordings for staff before spending a conversion on them
        source_duration = probe_duration(audio_path)
        if source_duration is not None and source_duration > MAX_DURATION_SECONDS:
            skipped_files.append(audio_path)
            logger.warning(
                f"Skipped {audio_path}: {source_duration / 3600:.1f} h exceeds the QC limit"
            )
            db.record_failure(
                config_file=config_file,
                stage=MODULE_NAME,
                error_code="recording_too_long",
                identifier=str(audio_path),
                error=(
                    f"Recording is {source_duration / 3600:.1f} h, over the "
                    f"{MAX_DURATION_SECONDS / 3600:.0f} h audio QC limit"
                ),
                identifier_type="file_path",
                study_id=study_id,
                subject_id=subject_id,
            )
            continue

        subject_interviews_root = get_subject_interviews_root(
            config_file=config_file, subject_id=subject_id, study_id=study_id
        )

        # Convert audio to wav before uploading
        pending_wav_file_path = construct_temp_wav_file_path(
            subject_interviews_root=subject_interviews_root,
            interview_name=interview_name,
            interview_type=interview_type,
        )

        try:
            logger.info(
                f"Converting {audio_path} to {pending_wav_file_path}",
            )
            with Timer() as timer:
                ffmpeg.convert_audio(source=audio_path, target=pending_wav_file_path)

            wav_conversion = WavConversion(
                wc_source_path=audio_path,
                wc_destination_path=pending_wav_file_path,
                wc_duration_s=timer.duration,  # type: ignore
            )

            # QC the audio file
            logger.info(f"Starting QC for {interview_name}")
            with Timer() as timer:
                passed, metrics, fails = qc_audio_file(file_path=pending_wav_file_path)
            if passed:
                logger.info(
                    f"Audio QC passed for {interview_name}",
                    extra={"markup": True},
                )
            else:
                logger.warning(
                    f"Audio QC failed for {interview_name}: {fails}",
                    extra={"markup": True},
                )

            wav_conversion = handle_post_qc(wav_conversion=wav_conversion, qc_pass=passed)

            # Log the QC results
            log_qc_results(
                source_path=wav_conversion.wc_destination_path,
                passed=passed,
                metrics=metrics,
                fails=fails,
                wav_conversion=wav_conversion,
                config_file=config_file,
                qc_duration_s=int(timer.duration),  # type: ignore
            )
            logger.info(
                f"Logged QC results for {interview_name}",
                extra={"markup": True},
            )

        except Exception as e:
            logger.info(f"Failed processing {audio_path}: {e}")
            skipped_files.append(audio_path)

