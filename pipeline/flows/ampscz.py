"""
AMPSCZ flows: the scripts each network runs, in order.

ProNET and Prescient share every step except the form-data crawler, which each network
implements separately.
"""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CRAWLERS_DIR = REPO_ROOT / "pipeline" / "crawlers" / "study_specific" / "ampscz"
TRANSCRIPTION_DIR = (
    REPO_ROOT / "pipeline" / "runners" / "study_specific" / "ampscz" / "transcription"
)

# Dependency order: subjects, then files, then form data, then the expected
# interviews built from it
_CRAWLERS_BEFORE_FORM_DATA = [
    CRAWLERS_DIR / "1_import_study_metadata.py",
    CRAWLERS_DIR / "2_import_interview_files.py",
    CRAWLERS_DIR / "3_import_transcripts.py",
    CRAWLERS_DIR / "4_import_audio_journals.py",
    CRAWLERS_DIR / "5_import_journal_transcripts.py",
    CRAWLERS_DIR / "6_import_data_dictionary.py",
]
PRONET_CRAWLERS = [
    *_CRAWLERS_BEFORE_FORM_DATA,
    CRAWLERS_DIR / "pronet" / "7_import_form_data.py",
    CRAWLERS_DIR / "8_import_expected_interviews.py",
]
PRESCIENT_CRAWLERS = [
    *_CRAWLERS_BEFORE_FORM_DATA,
    CRAWLERS_DIR / "prescient" / "7_import_form_data.py",
    CRAWLERS_DIR / "8_import_expected_interviews.py",
]

# Speaker-track mixing, audio QC, TranscribeMe push and pull, redaction, then re-import
# whatever was delivered
_TRANSCRIPTION = [
    TRANSCRIPTION_DIR / "interviews" / "20_combine_speaker_tracks.py",
    TRANSCRIPTION_DIR / "interviews" / "21_qc_interview_audio.py",
    TRANSCRIPTION_DIR / "journals" / "21_qc_audio_journal.py",
    TRANSCRIPTION_DIR / "interviews" / "22_transcribeme_push_interview_audio.py",
    TRANSCRIPTION_DIR / "journals" / "22_transcribeme_push_journals.py",
    TRANSCRIPTION_DIR / "25_transcribeme_pull.py",
    TRANSCRIPTION_DIR / "26_redact_transcripts.py",
    CRAWLERS_DIR / "3_import_transcripts.py",
    CRAWLERS_DIR / "5_import_journal_transcripts.py",
]

PRONET = [*PRONET_CRAWLERS, *_TRANSCRIPTION]
# Not yet checked against Prescient's live crontab
PRESCIENT = [*PRESCIENT_CRAWLERS, *_TRANSCRIPTION]
