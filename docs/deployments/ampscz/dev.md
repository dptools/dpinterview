# AMPSCZ dev environment

A dev clone on the `ampscz-dev` branch runs against a copied sample of subjects and its own
database, so pipeline changes can be dry-run without touching the scheduled prod runs.

## What keeps dev off prod

- **No real paths in the dev config.** `enforce_real=True` returns `[general] data_root`, which
  in dev is the stub. The real tree appears only as `[dev_root] source_root`, read only by
  `pipeline/scripts/build_dev_root.py`.
- **A dev Postgres role** that owns the `_dev` databases and can only read prod.
- **Drop guard.** `init_db` and `init_dist_table` refuse to run unless the connected database
  name ends in `_dev` (`db.assert_dev_database`).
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

4. **Stub root.** `--fraction` sets the share of subjects sampled (default 0.10). Membership
   comes from a hash of the subject ID, so raising it only adds subjects. Only the pipeline's
   inputs under `raw/` are copied (`interviews/`, runsheet surveys, audio journals; see
   `RAW_INPUT_FILTERS`). Rerun to refresh the sample: only new or changed files are copied,
   subjects that left the sample lose their `raw/` copy, and dev's own outputs are kept. For a
   full reset, delete the stub directory first. It refuses to touch a stub it did not create.
   Each run also copies the sampled subjects' `study`, `subjects` and `form_data` rows from prod
   (the runsheet JSONs are in the real tree only some nights, so a daytime build rarely sees
   them), and replaces dev's `manual_qc`, `dashboard_actions` and `datetime_overrides` with
   prod's current rows, so entries made through the dev dashboard do not survive a rerun. The
   audio QC override is not copied: it lives on `transcribeme.audio_qc` rows the dev pipeline
   creates itself.

   The real tree is readable only by root, so the script reruns itself under `sudo` and gives
   the stub back to the owner of `config.ini` when it finishes.

   ```bash
   python pipeline/scripts/build_dev_root.py
   ```

5. **Run** crawlers and runners from the clone without `-c`; each logs the config it used.

6. **Dashboard.** Run a second `dpinterview-web` from its dev branch with
   `PG_database=<prod_db>_dev`, on its own port (`npx next start -p 3001`).
