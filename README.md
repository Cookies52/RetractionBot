# RetractionBot

RetractionBot is a Wikipedia bot designed to identify citations to scholarly
publications that have been retracted, corrected, or made the subject of an
expression of concern. It uses Retraction Watch data, distributed by Crossref,
to flag affected citations with Wikipedia templates for editor review.

The bot helps editors assess the reliability of sources. A flag is a prompt for
human review, not a determination that a citation or an article must be removed.

## Wikipedia links

- [Bot user page](https://en.wikipedia.org/wiki/User:RetractionBot) — information about RetractionBot.
- [Bot talk page](https://en.wikipedia.org/wiki/User_talk:RetractionBot) — questions, feedback, and reports of incorrect or missed edits.
- [Bot contributions](https://en.wikipedia.org/wiki/Special:Contributions/RetractionBot) — the bot's editing history on English Wikipedia.
- [English Wikipedia run switch](https://en.wikipedia.org/wiki/User:RetractionBot/run) — on-wiki control for enabling or disabling edits on that wiki.
- [Wikipedia bot policy](https://en.wikipedia.org/wiki/Wikipedia:Bot_policy) — requirements for operating bots on English Wikipedia.

The project originated in discussions at WikiCite 2018 and
[on-wiki discussions about medical article retractions](https://en.wikipedia.org/wiki/Wikipedia_talk:WikiProject_Medicine/Archive_118#Med_article_retractions).

## How it works

1. Download the [Retraction Watch dataset distributed by Crossref](https://gitlab.com/crossref/retraction-watch-data).
2. Import publication identifiers, notice identifiers, notice types, and URLs
   into a local database.
3. Search Wikipedia articles for the original publication's digital object
   identifier (DOI) or PubMed identifier (PMID).
4. Parse article wikitext using `mwparserfromhell` and check recognized citation
   and identifier templates against the database.
5. Attempt to add or update citation flags, including links or identifiers for
   the notice when available, and save changes using Pywikibot.

### Notice types and template selection

The `process_item()` function recognizes the following exact, case-sensitive
notice values and uses the indicated configuration keys and English defaults:

| Notice value | Configuration key used by the code | Default English template |
| --- | --- | --- |
| `Retraction` | `retracted` | [`{{Retracted}}`](https://en.wikipedia.org/wiki/Template:Retracted) |
| `Expression of concern` | `expression of concern` | [`{{Expression of Concern}}`](https://en.wikipedia.org/wiki/Template:Expression_of_Concern) |
| `Correction` | `erratum` | [`{{Erratum}}`](https://en.wikipedia.org/wiki/Template:Erratum) |

The current `bot_settings.yml` uses `Retracted`, `retraction`, `eoc`, and
`erratum` as mapping keys. The first two notice types therefore fall back to
their default English template names rather than using the intended localized
mapping. Only `erratum` matches a lookup key as configured.

Notice-type comparisons elsewhere in the bot also use inconsistent
capitalization. When processing existing flags, the code attempts to prefer
a retraction over an expression of concern or a correction, and attempts
to remove an existing flag when it encounters a `Reinstatement` record
(the removal condition also checks for `None`).
However, the different citation-processing paths use different selection
logic, and database lookups do not specify an ordering for matching notices.
Results may depend on record order; correct handling of competing notices
and reinstatements is not guaranteed.

When replacing existing flags, the code attempts to carry over nonempty values
for the configured intentional-citation field (`intentional` or
`intentionnel`), `pmc`, `checked`, and `doi-access`. Other existing
parameters are not generally preserved.

### Language coverage

The configuration includes English (`en`) and French (`fr`) Wikipedia.
English has 18 configured citation-template names; French has only three:
`Article`, `Ouvrage`, and `Lien web`. Both lists are subject to the
case-sensitive citation-template matching described below. In addition,
the template-mapping inconsistencies can cause English fallback templates
to be generated on French Wikipedia. The French configuration should not be
regarded as complete localization or evidence of community approval or
active deployment.

## Repository structure

| File | Purpose |
| --- | --- |
| [`bot_settings.yml`](bot_settings.yml) | Database settings, languages, template mappings, citation templates, and edit summaries |
| [`requirements.txt`](requirements.txt) | Python dependencies |
| [`schema.sql`](schema.sql) | MariaDB tables for notice records and edit logging |
| [`src/RetractionBot/find_retractions.py`](src/RetractionBot/find_retractions.py) | Downloads and imports the Retraction Watch CSV dataset |
| [`src/RetractionBot/retraction_bot.py`](src/RetractionBot/retraction_bot.py) | Searches articles, processes citations, and saves edits |
| [`src/RetractionBot/db.py`](src/RetractionBot/db.py) | Database access and DOI normalization |
| [`find_retractions.sh`](find_retractions.sh) | Convenience script for refreshing the database |
| [`run_bot.sh`](run_bot.sh) | Convenience script for refreshing the database and running the bot |

## Installation

### Prerequisites

- Python 3 compatible with the versions in `requirements.txt`, with pip and
  virtual environment support.
- MariaDB (the supplied schema uses the Aria storage engine).
- Any system build dependencies required by the Python packages, including
  the database client libraries.
- A properly configured [Pywikibot](https://www.mediawiki.org/wiki/Manual:Pywikibot)
  account for the intended Wikipedia language editions.

### Set up a Python environment

Copy the Git clone URL from the repository or fork you intend to use, and
choose the appropriate branch. For the upstream project, use the
[RetractionBot repository](https://github.com/Cookies52/RetractionBot) and
its `main` branch; to test a pull request, use its source fork and branch.

Replace `REPOSITORY_URL` and `BRANCH` in the following commands:

```sh
git clone --branch BRANCH REPOSITORY_URL RetractionBot
cd RetractionBot
python3 -m venv venv
. venv/bin/activate
python -m pip install -r requirements.txt
```

### Configure the database

Create a dedicated MariaDB database and initialize it using
[`schema.sql`](schema.sql). For example, after creating a database named
`retractionbot` and configuring your database client credentials:

```sh
mariadb retractionbot < schema.sql
```

Set `db.host` and `db.name` in `bot_settings.yml` to the appropriate database
host and name. The Python database client reads connection credentials from
`~/replica.my.cnf`. The database account must have permission to read and write
the bot's tables and truncate the retractions table during refreshes.

Use a separate test database for development. Do not commit database credentials,
Pywikibot passwords, or other secrets to the repository.

### Configure Wikipedia access

Set up Pywikibot's local `user-config.py` and, if required, its
`user-password.py` according to the [Pywikibot documentation](https://www.mediawiki.org/wiki/Manual:Pywikibot).

Review the language-specific settings in `bot_settings.yml` before running the
bot: template names, field names, supported citation templates, and edit
summaries must match the intended wiki. The bot iterates over the languages
listed in `template_name_map`; remove entries for wikis that should not
be processed. Enable only languages for which the operator has the necessary
account, permissions, and community approval.

## Running the bot

Run the following commands from the repository root with the virtual
environment activated.

### Refresh retraction data

```sh
python -m src.RetractionBot.find_retractions
```

**Warning:** The current importer truncates the `retractions` table before
downloading and importing the CSV file. A failed download can leave the
table empty, and a failed or interrupted import can leave it only partially
populated. The previous dataset is not retained or restored automatically.
Individual record errors can be logged without stopping the import, so a
successful process exit alone does not establish that the data is complete.
Verify the import, inspect the logs, and check the resulting database
before starting the editing stage.

### Process Wikipedia citations

```sh
python -m src.RetractionBot.retraction_bot
```

**Warning:** This command can make live Wikipedia edits. Do not run it against
production wikis until configuration and bot approval have been verified.

The bot checks `User:RetractionBot/run` on each configured wiki before processing
that wiki. The page must contain exactly `yes` to permit saving edits.
The switch is checked once per wiki during a run; changing it does not
necessarily stop a run already in progress.

The supplied shell scripts assume that the checkout is located at
`$HOME/RetractionBot` and uses a virtual environment named `venv`.
The two stages can be scheduled, for example with cron or a job scheduler.
The current `run_bot.sh` does not stop automatically if the importer fails.
Schedule and monitor the stages separately, or use a wrapper that verifies
the import before starting the editing stage. Prevent overlapping runs.

### Logs

- `src/RetractionBot/retractionbot.log` — messages from both the importer
  and the bot during normal command-line operation. The importer imports
  `retraction_bot` before configuring its own logging; the bot's root
  logging configuration takes effect first, so the intended separate
  `findretraction.log` is not normally created.

The database also contains an `edit_log` table intended to record edits.
However, the current insertion code places the supplied original PMID in
the retraction DOI column, hard-codes the remaining identifier columns to
zero, and the caller passes the page object rather than its title string.
It also passes identifiers from a shared change list as DOIs, including
identifiers that may actually be PMIDs. Existing-flag updates and removals
are not consistently recorded. Do not rely on this table as a complete or
accurate audit trail; consult the bot's contribution history and logs.

## Scope and limitations

- The bot relies on the availability, completeness, and accuracy of the
  upstream Retraction Watch data and Wikipedia's search index.
- It matches identifiers in supported templates; it is not a full-text or
  title-based citation matching service.
- For new flags on citation templates, the template name must match a name
  listed in `citation_templates` after trimming whitespace. The comparison
  is case-sensitive: `{{Cite journal|...}}` matches the current English
  configuration, but `{{cite journal|...}}` does not. This can cause otherwise
  eligible citations to be missed.
- The current implementation skips articles without a `<ref>` containing a
  DOI recognized by its regular expression, so PMID-only citations may be
  missed. Within supported citation templates, the bot uses a nonempty DOI
  before attempting a PMID lookup; it does not fall back to the PMID if
  that DOI lookup returns no records.
- Original DOIs are normalized to lowercase ASCII letters (A–Z only) when
  saved and when retrieved with `retrieve_retracted_identifier()`, following
  the case-insensitivity rule in the DOI Handbook. Other characters and
  PMIDs are not folded. Not every comparison or lookup in the code applies
  this normalization.
- Notice selection and handling of existing flags have the limitations
  described above. When adding new flags, the code skips templates containing
  the substring `cochrane` (case-insensitively); this is not a comprehensive
  policy for such sources.
- Updates depend on the import and editing schedules, search coverage, and
  successful execution. There is no guaranteed time by which every affected
  citation will be flagged.
- The bot does not independently determine whether a publication is valid
  or whether a citation should be retained. Those decisions remain with
  Wikipedia editors.

## Reporting problems and contributing

For incorrect or missing flags, or questions about the bot's Wikipedia edits,
please use the [RetractionBot talk page](https://en.wikipedia.org/wiki/User_talk:RetractionBot).
Include the article title, DOI or PMID if available, and a link to the edit
or relevant revision.

For software defects or feature requests, discuss the problem on the bot's
talk page. Submit proposed code changes through
[GitHub pull requests](https://github.com/Cookies52/RetractionBot/pulls).

Contributors should test changes with representative citation wikitext and
notice data without making unintended live Wikipedia edits, including
previously flagged citations and records with multiple notice types.

## Data and acknowledgements

- [Retraction Watch](https://retractionwatch.com/) — retraction and related
  publication notice data.
- [Crossref](https://www.crossref.org/) — distribution of the Retraction Watch
  dataset and DOI infrastructure.
- [Pywikibot](https://www.mediawiki.org/wiki/Manual:Pywikibot) — framework for
  working with Wikipedia and other MediaWiki sites.
- [mwparserfromhell](https://github.com/earwig/mwparserfromhell) — wikitext parsing.
