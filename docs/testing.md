# Development and offline tests

The offline GitHub Actions job tests Python 3.12 on Ubuntu. Other Python
versions have not been validated by this workflow.

```sh
python3.12 -m venv venv
venv/bin/python -m pip install -r requirements-dev.txt
venv/bin/python -m pytest
```

The shell tests use a synthetic interpreter, a temporary home directory and no
credentials. They cover successful ordering, explicit exit-code propagation,
missing working directories and paths containing spaces.

`run_bot.sh` stops when the importer returns nonzero. It cannot detect an
incomplete refresh if an older importer catches errors and exits successfully.
Do not interpret shell success as validation of the CSV or the database;
atomic-refresh and fail-closed importer behavior are separate runtime changes.
