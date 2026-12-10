#!/usr/bin/env python
"""
Syncs the dev stub data root: a linked sample of subjects from the real PHOENIX tree.

Samples a stable fraction (default 10%) of rostered subjects, labelling those with an unmatched
runsheet or interview, and links their raw/ folders from a read-only mount of the real tree;
dev's own outputs are kept. Raising the fraction adds subjects to the existing sample.
Also copies from prod the lookup tables, the sampled subjects' form data (runsheets), and
staff-entered resolutions.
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
import hashlib
import io
import json
import logging
import os
import shutil
from contextlib import contextmanager
from datetime import datetime
from typing import Dict, Iterator, List, Set, Tuple, TypedDict

import pandas as pd
import psycopg2
from rich.logging import RichHandler

from pipeline import orchestrator
from pipeline.helpers import db, utils

MODULE_NAME = "build_dev_root"

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)

console = utils.get_console()

SAMPLE_FRACTION = 0.10
MANIFEST_NAME = "dev_root_manifest.json"
PROD_READONLY_DB = "postgresql_prod_readonly"

# Lookup tables init_db fills when it creates them; a schema-only copy leaves them empty.
LOOKUP_TABLES = [
    ("public.interview_types", ["interview_type"]),
    ("public.interview_roles", ["ir_role"]),
]

# Sampled subjects' rows copied from prod, parents first, as (table, primary key columns).
# Runsheet JSONs are in the real tree only some nights, so a daytime build rarely sees them.
SAMPLE_TABLES = [
    ("public.study", ["study_id"]),
    ("public.subjects", ["study_id", "subject_id"]),
    ("public.form_data", ["subject_id", "study_id", "form_name", "event_name"]),
]

# Staff-entered resolutions the pipeline can't regenerate, as
# (table, serial id column, column holding prod raw paths the dev crawlers look up).
RESOLUTION_TABLES = [
    ("public.manual_qc", None, None),
    ("public.dashboard_actions", "da_id", None),
    ("pipeline_ledger.datetime_overrides", "do_id", "do_identifier"),
]

# Adapted from dpinterview-web's missing-runsheet/missing issue routes, without the manual_qc
# exclusion (dev has no manual_qc rows) and with expected interviews bounded to past dates.
PROBLEM_SUBJECTS_QUERY = """
SELECT DISTINCT i.study_id, i.subject_id
FROM public.interviews i
    INNER JOIN public.interview_parts ip ON i.interview_name = ip.interview_name
WHERE NOT EXISTS (
    SELECT 1 FROM public.expected_interviews e
    WHERE e.subject_id = i.subject_id
        AND e.study_id = i.study_id
        AND e.expected_interview_type = i.interview_type
        AND ABS(e.expected_interview_day - ip.interview_day) <= 10
)
UNION
SELECT DISTINCT e.study_id, e.subject_id
FROM public.expected_interviews e
WHERE e.expected_interview_date <= CURRENT_DATE
    AND NOT EXISTS (
        SELECT 1 FROM public.interview_parts ip
            INNER JOIN public.interviews i ON ip.interview_name = i.interview_name
        WHERE i.subject_id = e.subject_id
            AND i.study_id = e.study_id
            AND i.interview_type = e.expected_interview_type
            AND ABS(e.expected_interview_day - ip.interview_day) <= 10
    )
UNION
SELECT DISTINCT pf_study_id, pf_subject_id
FROM pipeline_ledger.pipeline_failures
WHERE pf_resolved IS FALSE
    AND pf_subject_id IS NOT NULL
    AND pf_error_code IN ('datetime_parse', 'loose_file')
"""


class SampledSubject(TypedDict):
    """One sampled subject and why it was chosen ('problem' or 'sample')."""

    study_id: str
    subject_id: str
    reason: str


def check_source_is_read_only(source_root: Path) -> None:
    """
    Refuses to link a source that is writable, so dev can never change the real tree.

    Args:
        source_root (Path): The real PHOENIX root ([dev_root] source_root).

    Raises:
        RuntimeError: If source_root is not on a read-only mount.
    """
    if not os.statvfs(source_root).f_flag & os.ST_RDONLY:
        raise RuntimeError(
            f"{source_root} is writable; [dev_root] source_root must be on a read-only mount."
        )


def check_roots_are_separate(source_root: Path, stub_root: Path) -> None:
    """
    Refuses to continue if the stub root could overlap the real source tree.

    Args:
        source_root (Path): The real PHOENIX root ([dev_root] source_root).
        stub_root (Path): The dev data root ([general] data_root).

    Raises:
        RuntimeError: If either root is the other or lies inside it.
    """
    source_root = source_root.resolve()
    stub_root = stub_root.resolve()
    if (
        source_root == stub_root
        or source_root in stub_root.parents
        or stub_root in source_root.parents
    ):
        raise RuntimeError(f"Stub root {stub_root} overlaps source root {source_root}.")


def check_stub_is_ours(stub_root: Path) -> None:
    """
    Refuses to modify a non-empty stub root that this script did not create.

    Args:
        stub_root (Path): The dev data root.

    Raises:
        RuntimeError: If the directory has contents but no manifest from this script.
    """
    if not stub_root.exists() or not any(stub_root.iterdir()):
        return
    if not (stub_root / MANIFEST_NAME).is_file():
        raise RuntimeError(
            f"{stub_root} exists but has no {MANIFEST_NAME}; refusing to modify it."
        )


def remove_raw_entry(path: Path) -> None:
    """
    Removes a subject's raw/ entry from the stub: a link, or a copy left by an earlier build.

    Args:
        path (Path): The stub's PROTECTED/<study>/raw/<subject> path.
    """
    if path.is_symlink():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def prune_departed_subjects(stub_root: Path, subjects: List[SampledSubject]) -> None:
    """
    Removes the raw/ links of subjects no longer in the sample, keeping dev outputs.

    Args:
        stub_root (Path): The dev data root.
        subjects (List[SampledSubject]): The current sample.
    """
    sampled = {(s["study_id"], s["subject_id"]) for s in subjects}
    for subject_dir in stub_root.glob("PROTECTED/*/raw/*"):
        study_id = subject_dir.parent.parent.name
        if (study_id, subject_dir.name) not in sampled:
            logger.info(f"Removing departed subject: {subject_dir}")
            remove_raw_entry(path=subject_dir)


def read_study_roster(source_root: Path, study_id: str) -> pd.DataFrame:
    """
    Reads a study's subject metadata CSV from the real tree.

    Args:
        source_root (Path): The real PHOENIX root.
        study_id (str): The study to read.

    Returns:
        pd.DataFrame: The study's metadata rows, one per subject.
    """
    metadata_path = source_root / "PROTECTED" / study_id / f"{study_id}_metadata.csv"
    return pd.read_csv(metadata_path)


def is_in_stable_sample(subject_id: str, fraction: float) -> bool:
    """
    Decides sample membership from a hash of the subject ID, so it holds across runs.

    Args:
        subject_id (str): The subject to test.
        fraction (float): The share of subjects to keep, from 0 to 1.

    Returns:
        bool: True if the subject falls in the sample.
    """
    digest = hashlib.sha256(subject_id.encode("utf-8")).hexdigest()
    return int(digest[:8], 16) / 0xFFFFFFFF < fraction


def select_subjects(
    config_file: Path, rosters: Dict[str, pd.DataFrame], fraction: float
) -> List[SampledSubject]:
    """
    Selects the stable sample of rostered subjects, labelling those with problems in prod.

    Args:
        config_file (Path): The dev config file (for the read-only prod connection).
        rosters (Dict[str, pd.DataFrame]): Each study's metadata, keyed by study ID.
        fraction (float): The share of subjects to keep, from 0 to 1.

    Returns:
        List[SampledSubject]: The chosen subjects, sorted by study then subject.
    """
    problems_df = db.execute_sql(
        config_file=config_file, query=PROBLEM_SUBJECTS_QUERY, db=PROD_READONLY_DB
    )
    problem_keys: Set[Tuple[str, str]] = {
        (row["study_id"], row["subject_id"])
        for _, row in problems_df.iterrows()
        if row["study_id"] in rosters
    }

    sampled: List[SampledSubject] = [
        {
            "study_id": study_id,
            "subject_id": subject_id,
            "reason": "problem" if (study_id, subject_id) in problem_keys else "sample",
        }
        for study_id, roster in rosters.items()
        for subject_id in roster["Subject ID"].astype(str)
        if is_in_stable_sample(subject_id=subject_id, fraction=fraction)
    ]

    return sorted(sampled, key=lambda s: (s["study_id"], s["subject_id"]))


def link_sample(
    source_root: Path,
    stub_root: Path,
    rosters: Dict[str, pd.DataFrame],
    subjects: List[SampledSubject],
) -> None:
    """
    Links each sampled subject's raw/ folder into the stub; writes rosters filtered to the sample.

    Args:
        source_root (Path): The real PHOENIX root, on a read-only mount.
        stub_root (Path): The dev data root to populate.
        rosters (Dict[str, pd.DataFrame]): Each study's metadata, keyed by study ID.
        subjects (List[SampledSubject]): The subjects to link.
    """
    for study_id, roster in rosters.items():
        study_subjects = {s["subject_id"] for s in subjects if s["study_id"] == study_id}
        # Unfiltered, unsampled subjects would all surface as 'missing' in dev.
        filtered = roster[roster["Subject ID"].astype(str).isin(study_subjects)]
        study_dir = stub_root / "PROTECTED" / study_id
        study_dir.mkdir(parents=True, exist_ok=True)
        filtered.to_csv(study_dir / f"{study_id}_metadata.csv", index=False)

    for subject in subjects:
        relative = Path("PROTECTED", subject["study_id"], "raw", subject["subject_id"])
        source, link = source_root / relative, stub_root / relative
        if link.is_symlink() and link.readlink() == source:
            continue
        remove_raw_entry(path=link)
        if source.is_dir():
            link.parent.mkdir(parents=True, exist_ok=True)
            link.symlink_to(source, target_is_directory=True)
        else:
            logger.warning(f"No raw directory for {relative}; skipping.")

    # Data dictionary read by 6_import_data_dictionary.py
    data_dictionary = Path("GENERAL", "redcap_metadata.csv")
    (stub_root / data_dictionary).parent.mkdir(parents=True, exist_ok=True)
    # copyfile, not copy2: the mount's read-only mode would block the next build's overwrite
    (stub_root / data_dictionary).unlink(missing_ok=True)
    shutil.copyfile(source_root / data_dictionary, stub_root / data_dictionary)


@contextmanager
def prod_and_dev_cursors(
    config_file: Path,
) -> Iterator[Tuple[psycopg2.extensions.cursor, psycopg2.extensions.cursor]]:
    """
    Opens the read-only prod and the dev connections, committing dev on success.

    Args:
        config_file (Path): The dev config file (read-only prod and dev connections).

    Yields:
        Tuple[cursor, cursor]: The prod and dev cursors.
    """
    db.assert_safe_to_drop_tables(config_file=config_file)
    prod_conn = psycopg2.connect(**db.get_db_credentials(config_file, db=PROD_READONLY_DB))
    dev_conn = psycopg2.connect(**db.get_db_credentials(config_file))
    try:
        with prod_conn.cursor() as prod_cur, dev_conn.cursor() as dev_cur:
            yield prod_cur, dev_cur
        dev_conn.commit()
    finally:
        prod_conn.close()
        dev_conn.close()


def table_columns(cursor: psycopg2.extensions.cursor, table: str) -> List[str]:
    """
    Lists a table's columns in order.

    Args:
        cursor (cursor): A cursor on the database holding the table.
        table (str): The schema-qualified table name.

    Returns:
        List[str]: The column names.
    """
    schema, name = table.split(".")
    cursor.execute(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (schema, name),
    )
    return [row[0] for row in cursor.fetchall()]


def upsert_from_prod(
    prod_cur: psycopg2.extensions.cursor,
    dev_cur: psycopg2.extensions.cursor,
    table: str,
    key_columns: List[str],
    where: str,
) -> int:
    """
    Copies prod's rows of a table matching `where` into dev, updating rows dev already has.

    Args:
        prod_cur (cursor): A cursor on the read-only prod connection.
        dev_cur (cursor): A cursor on the dev connection.
        table (str): The schema-qualified table name.
        key_columns (List[str]): The table's primary key or unique columns.
        where (str): A SQL condition selecting prod's rows.

    Returns:
        int: The number of rows inserted or updated in dev.
    """
    columns = table_columns(cursor=dev_cur, table=table)
    column_list = ", ".join(columns)

    buffer = io.StringIO()
    prod_cur.copy_expert(
        f"COPY (SELECT {column_list} FROM {table} WHERE {where}) TO STDOUT", buffer
    )
    buffer.seek(0)

    updates = [c for c in columns if c not in key_columns]
    on_conflict = (
        "DO UPDATE SET " + ", ".join(f"{c} = EXCLUDED.{c}" for c in updates)
        if updates
        else "DO NOTHING"
    )
    dev_cur.execute(f"CREATE TEMP TABLE incoming (LIKE {table})")
    dev_cur.copy_expert(f"COPY incoming ({column_list}) FROM STDIN", buffer)
    dev_cur.execute(
        f"INSERT INTO {table} ({column_list}) SELECT {column_list} FROM incoming"
        f" ON CONFLICT ({', '.join(key_columns)}) {on_conflict}"
    )
    upserted = dev_cur.rowcount
    dev_cur.execute("DROP TABLE incoming")
    return upserted


def copy_lookup_tables(config_file: Path) -> None:
    """
    Upserts all of prod's LOOKUP_TABLES rows into dev.

    Args:
        config_file (Path): The dev config file (read-only prod and dev connections).
    """
    with prod_and_dev_cursors(config_file=config_file) as (prod_cur, dev_cur):
        for table, key_columns in LOOKUP_TABLES:
            upserted = upsert_from_prod(
                prod_cur=prod_cur,
                dev_cur=dev_cur,
                table=table,
                key_columns=key_columns,
                where="TRUE",
            )
            logger.info(f"Copied {table} from prod ({upserted} rows).")


def copy_sample_records(config_file: Path, subjects: List[SampledSubject]) -> None:
    """
    Upserts prod's SAMPLE_TABLES rows for the sampled subjects into dev.

    Args:
        config_file (Path): The dev config file (read-only prod and dev connections).
        subjects (List[SampledSubject]): The sampled subjects.
    """
    pairs = tuple(sorted({(s["study_id"], s["subject_id"]) for s in subjects}))
    if not pairs:
        return
    studies = tuple(sorted({study_id for study_id, _ in pairs}))

    with prod_and_dev_cursors(config_file=config_file) as (prod_cur, dev_cur):
        for table, key_columns in SAMPLE_TABLES:
            if "subject_id" in table_columns(cursor=dev_cur, table=table):
                where = prod_cur.mogrify("(study_id, subject_id) IN %s", (pairs,))
            else:
                where = prod_cur.mogrify("study_id IN %s", (studies,))
            upserted = upsert_from_prod(
                prod_cur=prod_cur,
                dev_cur=dev_cur,
                table=table,
                key_columns=key_columns,
                where=where.decode(),
            )
            logger.info(f"Copied {table} for the sample from prod ({upserted} rows).")


def copy_resolution_tables(config_file: Path, prod_data_root: Path, stub_root: Path) -> None:
    """
    Replaces the dev copies of RESOLUTION_TABLES with prod's rows, with prod paths made stub paths.

    Args:
        config_file (Path): The dev config file (read-only prod and dev connections).
        prod_data_root (Path): The data root as prod sees it ([dev_root] prod_data_root).
        stub_root (Path): The dev data root.
    """
    with prod_and_dev_cursors(config_file=config_file) as (prod_cur, dev_cur):
        for table, id_column, path_column in RESOLUTION_TABLES:
            buffer = io.StringIO()
            prod_cur.copy_expert(f"COPY {table} TO STDOUT", buffer)
            buffer.seek(0)
            dev_cur.execute(f"TRUNCATE {table}")
            dev_cur.copy_expert(f"COPY {table} FROM STDIN", buffer)
            copied = dev_cur.rowcount
            if id_column:
                # Copied ids bypass the sequence; advance it so dev inserts don't collide
                dev_cur.execute(
                    f"SELECT setval(pg_get_serial_sequence('{table}', '{id_column}'), "
                    f"COALESCE(MAX({id_column}), 0) + 1, false) FROM {table}"
                )
            if path_column:
                dev_cur.execute(
                    f"UPDATE {table} SET {path_column} = %(stub)s || substr({path_column}, %(cut)s)"
                    f" WHERE left({path_column}, %(length)s) = %(prod)s",
                    {
                        "stub": f"{stub_root}/",
                        "prod": f"{prod_data_root}/",
                        "length": len(f"{prod_data_root}/"),
                        "cut": len(f"{prod_data_root}/") + 1,
                    },
                )
            logger.info(f"Copied {table} from prod ({copied} rows).")


def write_manifest(
    stub_root: Path, subjects: List[SampledSubject], fraction: float, complete: bool
) -> None:
    """
    Records what the stub root holds; its presence also authorizes the next sync.

    Args:
        stub_root (Path): The dev data root.
        subjects (List[SampledSubject]): The subjects copied into it.
        fraction (float): The share of subjects sampled.
        complete (bool): False while syncing, so an interrupted run is visible.
    """
    stub_root.mkdir(parents=True, exist_ok=True)
    manifest = {
        "complete": complete,
        "synced_at": datetime.now().isoformat(timespec="seconds"),
        "sample_fraction": fraction,
        "subjects": subjects,
    }
    with open(stub_root / MANIFEST_NAME, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog=MODULE_NAME, description="Sync the dev stub data root."
    )
    parser.add_argument(
        "-c", "--config", type=str, help="Path to the config file.", required=False
    )
    parser.add_argument(
        "--fraction",
        type=float,
        default=SAMPLE_FRACTION,
        help=f"Share of subjects to sample (default {SAMPLE_FRACTION}).",
    )
    args = parser.parse_args()

    if args.config:
        config_file = Path(args.config).resolve()
    else:
        config_file = utils.get_config_file_path()

    utils.configure_logging(
        config_file=config_file, module_name=MODULE_NAME, logger=logger
    )
    console.rule(f"[bold red]{MODULE_NAME}")
    logger.info(f"Using config file: {config_file}")

    dev_root_params = utils.config(config_file, section="dev_root")
    source_root = Path(dev_root_params["source_root"])
    prod_data_root = Path(dev_root_params["prod_data_root"])
    stub_root = orchestrator.get_data_root(config_file=config_file)
    check_roots_are_separate(source_root=source_root, stub_root=stub_root)
    check_source_is_read_only(source_root=source_root)

    studies = orchestrator.get_studies(config_file=config_file)
    rosters = {
        study_id: read_study_roster(source_root=source_root, study_id=study_id)
        for study_id in studies
    }
    subjects = select_subjects(
        config_file=config_file, rosters=rosters, fraction=args.fraction
    )
    n_problem = sum(s["reason"] == "problem" for s in subjects)
    logger.info(f"Selected {len(subjects)} subjects ({n_problem} with problems).")

    check_stub_is_ours(stub_root=stub_root)
    write_manifest(
        stub_root=stub_root,
        subjects=subjects,
        fraction=args.fraction,
        complete=False,
    )
    prune_departed_subjects(stub_root=stub_root, subjects=subjects)
    link_sample(
        source_root=source_root,
        stub_root=stub_root,
        rosters=rosters,
        subjects=subjects,
    )
    copy_lookup_tables(config_file=config_file)
    copy_sample_records(config_file=config_file, subjects=subjects)
    copy_resolution_tables(
        config_file=config_file, prod_data_root=prod_data_root, stub_root=stub_root
    )
    write_manifest(
        stub_root=stub_root,
        subjects=subjects,
        fraction=args.fraction,
        complete=True,
    )
    logger.info(f"Synced stub root at {stub_root}")
