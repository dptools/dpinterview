"""
Helper functions for telling one meeting's separate speaker tracks from copies and unrelated recordings.
"""

import subprocess
from pathlib import Path
from typing import List, NamedTuple

import numpy as np

from pipeline.helpers import ffmpeg

SAMPLE_RATE = 8000
FRAMES_PER_SECOND = 10  # coarse enough to follow turns between speakers rather than syllables
FRAME_SAMPLES = SAMPLE_RATE // FRAMES_PER_SECOND

# Only these windows are read, past the opening minutes and spread over the session
WINDOW_STARTS_S = (300, 900, 1500)
WINDOW_S = 240
MIN_COMPARED_S = 120

# A frame counts as speech within this distance of the track's own loud speech, above the audio QC's silence level
SPEECH_BELOW_PEAK_DB = 25
SILENCE_RMS = 0.001

# On prod (69 pairs, 2026-12-23) unrelated recordings scored at most 4.3 and turn-taking pairs sat within 0.6 s
MIN_SCORE = 5
MIN_CORRELATION = 0.2
MAX_OFFSET_S = 1.0
SEARCHED_OFFSET_S = 60


class SpeechMatch(NamedTuple):
    """How speech in two tracks relates, at the shift where the relation is strongest."""

    correlation: float  # negative when one track is quiet while the other speaks
    score: float  # how far the correlation stands out from other shifts, in standard deviations
    offset_s: float

    @property
    def takes_turns(self) -> bool:
        """Whether the tracks are different speakers of one meeting, starting together."""
        return (
            self.score <= -MIN_SCORE
            and self.correlation <= -MIN_CORRELATION
            and abs(self.offset_s) <= MAX_OFFSET_S
        )


class SpeakerTrack:
    """
    When a recording has speech, over a few sampled windows.

    Attributes:
        path (Path): The recording.
        speech (List[np.ndarray]): For each window, whether each frame has speech.
    """

    def __init__(self, path: Path):
        self.path = path
        loudness = [self._read_loudness(start_s) for start_s in WINDOW_STARTS_S]
        frames = np.concatenate(loudness)
        # The 98th percentile stands for loud speech without following a single bang
        peak = float(np.percentile(frames, 98)) if len(frames) else 0.0
        threshold = max(SILENCE_RMS, peak * 10 ** (-SPEECH_BELOW_PEAK_DB / 20))
        self.speech: List[np.ndarray] = [window > threshold for window in loudness]

    def _read_loudness(self, start_s: int) -> np.ndarray:
        """Returns the RMS of each frame in one window; empty past the end of the recording."""
        # -ss before -i seeks, so only the window is read over the mount
        command = [
            ffmpeg.FFMPEG_BIN_PATH, "-nostdin", "-v", "error",
            "-ss", str(start_s), "-t", str(WINDOW_S), "-i", str(self.path),
            "-map", "0:a:0", "-ac", "1", "-ar", str(SAMPLE_RATE), "-f", "f32le", "-",
        ]
        raw = subprocess.run(command, capture_output=True, check=True).stdout
        samples = np.frombuffer(raw, dtype=np.float32)
        n_frames = len(samples) // FRAME_SAMPLES
        frames = samples[: n_frames * FRAME_SAMPLES].reshape(n_frames, FRAME_SAMPLES)
        return np.sqrt(np.mean(frames**2, axis=1))

    def _correlate(self, other: "SpeakerTrack", shift: int) -> float:
        """Correlates speech with another track's, shifted by a number of frames."""
        own, others = [], []
        for a, b in zip(self.speech, other.speech):
            n = min(len(a), len(b))
            # A recording that ends early leaves a window too short for this shift
            if n <= abs(shift):
                continue
            own.append(a[max(0, shift): n + min(0, shift)])
            others.append(b[max(0, -shift): n - max(0, shift)])
        if not own:
            return 0.0
        x, y = np.concatenate(own).astype(float), np.concatenate(others).astype(float)
        if x.std() == 0 or y.std() == 0:
            return 0.0
        return float(np.corrcoef(x, y)[0, 1])

    def compare(self, other: "SpeakerTrack") -> SpeechMatch:
        """
        Finds the shift at which speech in the two tracks most alternates or coincides.

        Args:
            other (SpeakerTrack): The other track.

        Returns:
            SpeechMatch: The relation at that shift; all zero if too little overlaps to judge.
        """
        overlap = sum(min(len(a), len(b)) for a, b in zip(self.speech, other.speech))
        if overlap < MIN_COMPARED_S * FRAMES_PER_SECOND:
            return SpeechMatch(0.0, 0.0, 0.0)

        reach = SEARCHED_OFFSET_S * FRAMES_PER_SECOND
        shifts = np.arange(-reach, reach + 1, 2)
        correlations = np.array([self._correlate(other, int(shift)) for shift in shifts])
        best = int(np.argmax(np.abs(correlations)))
        # Shifts over 15 s from the best show how much correlation chance alone gives
        chance = correlations[np.abs(shifts - shifts[best]) > 15 * FRAMES_PER_SECOND]
        score = (correlations[best] - chance.mean()) / max(chance.std(), 0.01)
        return SpeechMatch(
            correlation=float(correlations[best]),
            score=float(score),
            offset_s=float(shifts[best]) / FRAMES_PER_SECOND,
        )


def have_same_contents(a: Path, b: Path) -> bool:
    """
    Compares two files in full, stopping at the first difference.

    Args:
        a (Path): The first file.
        b (Path): The second file.

    Returns:
        bool: True if every byte matches.
    """
    # Not the sampled fingerprint: a speaker track can match the full mix wherever only that person talks
    if a.stat().st_size != b.stat().st_size:
        return False
    with a.open("rb") as file_a, b.open("rb") as file_b:
        while True:
            block_a, block_b = file_a.read(1 << 20), file_b.read(1 << 20)
            if block_a != block_b:
                return False
            if not block_a:
                return True
