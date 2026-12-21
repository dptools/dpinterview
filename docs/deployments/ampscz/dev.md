# AMPSCZ dev environment

A dev clone on the `ampscz-dev` branch runs against a linked sample of subjects and its own
database, so pipeline changes can be dry-run without touching the scheduled prod runs.

## What keeps dev off prod

- **No real paths in the dev config.** `enforce_real=True` returns `[general] data_root`, which
  in dev is the stub. The real tree appears only as `[dev_root] source_root`, read only by
  `pipeline/scripts/build_dev_root.py`.
- **A read-only mount of the real tree.** The stub's `raw/` folders link into it, so any write
  there fails, even as root; `build_dev_root.py` refuses a `source_root` that is not read-only.
- **A dev Postgres role** that owns the `_dev` databases and can only read prod.
- **Drop guard.** `init_db`, `init_dist_table` and `build_dev_root.py` refuse to run unless the
  connected database name ends in `_dev` or it has no tables yet (`db.assert_safe_to_drop_tables`).
- **Separate clone, separate config.** The default config is `<clone>/config.ini`, resolved from
  the script's location rather than the working directory.

Dev differs from prod in code only in `build_dev_root.py` and the TranscribeMe stand-in
(`[transcribeme_sftp] local_root`, see `sftp.LocalSftpStandIn`). It does not exercise the
vendor side, the acoustic pipeline, or full-corpus scale.

## Setup

1. **Databases.** A Postgres admin creates one dev role that can read everything (prod included)
   and create databases (Postgres 14+):

   ```sql
   CREATE ROLE pipeline_dev LOGIN CREATEDB PASSWORD '<temporary>';
   GRANT pg_read_all_data TO pipeline_dev;
   GRANT CONNECT ON DATABASE <prod_db> TO pipeline_dev;
   ```

   As `pipeline_dev` (change the password with `\password` first), create a `_dev` twin of the
   main and OpenFace databases and copy each one's schema from prod. `init_db` is not used: it
   does not create the `transcribeme` tables.

   ```bash
   for db in <prod_db> openface_db; do
     psql -U pipeline_dev -d postgres -c "CREATE DATABASE ${db}_dev;"
     pg_dump -U pipeline_dev -d "$db" --schema-only --no-owner --no-privileges -f "$db.sql"
     sed -i '/transaction_timeout/d' "$db.sql"   # set by pg_dump 17+, unknown to older servers
     psql -U pipeline_dev -d "${db}_dev" -v ON_ERROR_STOP=1 -f "$db.sql"
   done
   ```

2. **Key file.** `~/.keys/db_creds_dev.ini`, laid out like prod's, with `[postgresql]` pointing at
   `<prod_db>_dev`, `[openface_db]` at `openface_db_dev`, and `[postgresql_prod_readonly]` at
   `<prod_db>`, all as `pipeline_dev`. Each section has `host`, `port`, `database`, `user`, `password`.

3. **Clone.** The directory must be named `dpinterview`: every script locates its imports by
   walking up to a parent of that name.

   ```bash
   git clone -b ampscz-dev <remote> ~/dev/dpinterview
   cd ~/dev/dpinterview
   cp dev.config.ini config.ini   # then replace every <user>
   mkdir -p ~/dev/tmp ~/dev/audio_processing_input ~/dev/audio_processing_output data/logs
   ```

   For OpenFace, install Apptainer into `~/apptainer` with its `tools/install-unprivileged.sh`
   (no conda needed), and copy prod's image to `~/feature-extraction.sif` with `sudo`.

4. **Read-only mount** (as root, once). A second mount of the CIFS share, beside prod's
   `/mnt/ProNET`, read-only and owned by the dev user; `nofail` keeps a failed mount from
   blocking boot. Append it to `/etc/fstab` with `tee -a`, never `>`.

   ```
   //<server>/<share> /mnt/ProNET-dev-ro cifs ro,nofail,uid=<user>,gid=<user>,forceuid,forcegid,mfsymlinks,file_mode=0400,dir_mode=0500,vers=3.0,credentials=/root/.smbcredentials 0 0
   ```

   After `sudo mkdir -p /mnt/ProNET-dev-ro && sudo mount /mnt/ProNET-dev-ro`, both
   `touch /mnt/ProNET-dev-ro/x` and `sudo touch /mnt/ProNET-dev-ro/x` must fail with
   "Read-only file system".

5. **Stub root.** `--fraction` sets the share of subjects sampled (default 0.10). Membership
   comes from a hash of the subject ID, so raising it only adds subjects. Each sampled subject's
   `raw/` folder is a link into the read-only mount, so the stub takes almost no disk and shows
   the real tree live; dev's own outputs are real folders beside it. Rerun to refresh the
   sample: subjects that left it lose their link, and their dev outputs are kept. For a full
   reset, delete the stub directory first. It refuses to touch a stub it did not create. Each
   run also copies prod's lookup tables (`interview_types`, `interview_roles`, which `init_db`
   fills and a schema-only copy leaves empty) and the sampled subjects' `study`, `subjects` and
   `form_data` rows from prod (the runsheet JSONs are in the real tree only some nights, so a
   daytime build rarely sees them), and replaces dev's `manual_qc`, `dashboard_actions` and
   `datetime_overrides` with prod's current rows, so entries made through the dev dashboard do
   not survive a rerun. Override paths are rewritten from `[dev_root] prod_data_root` to the
   stub, since the crawlers look overrides up by raw path. The audio QC override is not copied:
   it lives on `transcribeme.audio_qc` rows the dev pipeline creates itself.

   ```bash
   uv run python pipeline/scripts/build_dev_root.py
   ```

6. **Run** from the clone without `-c`; each script logs the config it used. One cycle, from
   crawling to imported transcripts, is `uv run python
   pipeline/runners/study_specific/ampscz/run_pronet_cycle.py`; it stops at the first failing
   script. The video and OpenFace runners are not in it.

7. **Dashboard.** Run a second `dpinterview-web` from its dev branch with
   `PG_database=<prod_db>_dev`, on its own port (`npx next start -p 3001`).
