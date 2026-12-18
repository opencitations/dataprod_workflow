# dataprod_workflow

A [Luigi](https://github.com/spotify/luigi) pipeline that builds the OpenCitations **Meta** and **Index** datasets from scratch, and a separate pipeline for patches that enrich the finished datasets.

The software runs two workflows:

1. **The main workflow** (`workflow.py`) downloads source data (e.g. Crossref, DataCite, JaLC), converts it to the OpenCitations format with [oc_ds_converter](https://github.com/opencitations/oc_ds_converter), validates it with [oc_validator](https://github.com/opencitations/oc_validator), and then runs the scripts of [Meta](https://github.com/opencitations/oc_meta) and [Index](https://github.com/opencitations/index).
2. **The patches workflow** (`workflow_patches.py`) enriches the created datasets with additional information. It currently covers only [oc_alignoa](https://github.com/opencitations/oc_alignoa), which aligns OpenCitations identifiers with OpenAlex.

This repository doesn't reimplement any of those tools. It downloads the data, generates each tool's configuration from a single central config file, starts the databases each step needs in Docker, and runs the tools in the right order.

---

## Contents

- [Requirements](#requirements)
- [Layout](#layout)
- [Setup](#setup)
- [Configuration](#configuration)
- [Running the main workflow](#running-the-main-workflow)
- [Running the patches workflow](#running-the-patches-workflow)
- [Directory structure](#directory-structure)
- [Re-running and resuming](#re-running-and-resuming)
- [Platform notes](#platform-notes)

---

## Requirements

### Python packages

Python 3.10 or newer is required. Install the third-party packages with:

```
pip install luigi pandas PyYAML ruamel.yaml selenium oc_validator
```

### External tools

The workflow calls these through the command line, so they must be installed and on your `PATH`:

| Tool | Used for |
|---|---|
| [Docker](https://www.docker.com/) | Redis, Apache Jena Fuseki and QLever containers. The Docker daemon must be running. |
| [uv](https://docs.astral.sh/uv/) | Running the oc_ds_converter, Meta and Index scripts, each in its own environment |
| [Poetry](https://python-poetry.org/) | Running oc_alignoa (patches workflow only) |
| `wget` | Downloading the source dumps |
| Google Chrome | Requesting the DataCite dump (driven headlessly by Selenium) |

### Other OpenCitations repositories

The workflow relies on the other OpenCitations repositories, which must be cloned next to this one. See [Layout](#layout).

### Tokens

Crossref necessitates using a token for accessing their dumps. You need to provide your own token for accessing Crossref in tokens/crossref.txt.
Datacite provides their dump in form of a link sent by e-mail. This workflow automates generating and opening it via Selenium. You need to provide your own e-mail address, password, and the IMAP of your e-mail provider respectively on separate lines in tokens/email.txt.

---

## Layout

```
opencitations/
├── dataprod_workflow/  # this repository
├── oc_ds_converter/
├── oc_meta/
├── index/
└── oc_alignoa/
```

The workflow finds the other repositories through relative paths (for example `../oc_meta`), so by default all five must sit side by side in the same parent folder. The parent folder's name doesn't matter. To use a different layout, change the repository paths in the configuration file.

To clone everything:

```
mkdir opencitations && cd opencitations
git clone https://github.com/opencitations/dataprod_workflow.git
git clone https://github.com/opencitations/oc_ds_converter.git
git clone https://github.com/opencitations/oc_meta.git
git clone https://github.com/opencitations/index.git
git clone https://github.com/opencitations/oc_alignoa.git
```

---

## Setup

### 1. Install the dependencies of the other repositories

oc_ds_converter, Meta and Index are run with `uv run --project`, which creates and syncs each repository's environment from its own `pyproject.toml` on first use. No manual step is needed.

oc_alignoa uses Poetry, so install its environment once:

```
cd ../oc_alignoa/oc_alignoa
poetry config virtualenvs.in-project true
poetry install
```

### 2. Add your credentials

Some sources need credentials, read from a `tokens/` folder in the repository root. This folder holds secrets, so it must never be committed. Make sure it's listed in `.gitignore`.

```
dataprod_workflow/
└── tokens/
    ├── crossref.txt
    └── email.txt
```

**`tokens/crossref.txt`** holds a single line containing the **complete HTTP header** sent with the Crossref snapshot request (not just the bare token), for example:

```
Crossref-Plus-API-Token: Bearer <your-token>
```

**`tokens/email.txt`** holds the mailbox used to receive the DataCite download link, as three lines:

```
<email address>
<password>
<IMAP server, e.g. mail.gandi.net>
```

The DataCite dump isn't publicly downloadable. The workflow submits the request form on the DataCite website, waits for the email containing the download link, reads it over IMAP, and then downloads the dump. It retries this up to three times.

---

## Configuration

The [config.yaml](https://github.com/opencitations/dataprod_workflow/blob/main/config.yaml) file contains every configurable variable for both workflows and for the tools they call. Variables are grouped per tool and commented to explain what they control.

The called tools each expect their own config format. At runtime, the workflow generates these from `config.yaml`:

| Tool | Generated file |
|---|---|
| oc_ds_converter | `config.ini` (inside the oc_ds_converter repository, where the tool expects it) |
| Meta | `meta_config.yaml` |
| Index | `config.ini` |
| oc_alignoa | `oc_alignoa_config.yaml` |

Don't edit the generated files by hand, because they're overwritten on every run. Change `config.yaml` instead.

The workflow validates some values when it starts and stops with a list of errors if any are missing or invalid. The most important ones are:

| Key | Values | Meaning |
|---|---|---|
| `validation_type` | `0`, `1`, `2` | `0`: default validation. `1`: also check identifiers against the Meta endpoint. `2`: skip checking whether identifiers exist. |
| `validation_elimination` | `file`, `line`, `workflow` | What to do with data that fails validation (see below). |

`validation_elimination` modes:

- **`file`** drops every CSV file that contains at least one invalid row.
- **`line`** removes only the invalid rows and keeps the rest of each file.
- **`workflow`** stops the whole workflow with an error if any file contains invalid rows.

---

## Running the main workflow

Run from the repository root. The config file and several working folders are looked up relative to the current directory.

```
python workflow.py --local-scheduler
```

`--local-scheduler` is optional. It runs Luigi's scheduler inside the same process. To follow progress in Luigi's web interface instead, start the central scheduler in a separate terminal and leave out the flag:

```
luigid
python workflow.py
```

The web interface is then at `http://localhost:8082`.

### Optional input

The zipped JSON files of a previous Meta dump can be placed in `dir/input/meta-import`. They are loaded into Meta's database before processing, so the new run builds on the existing data rather than starting empty.

### Steps

The tasks run in the order below. Each one starts only after the tasks it depends on have finished.

**1. Download and convert the source data**

| Task | Description |
|---|---|
| `PrepareDoiOrcidIndex` | Downloads the DOI–ORCID index used by oc_ds_converter. |
| `PrepareOC_DS_Converter_Config` | Generates oc_ds_converter's config file. |
| `PrepareCrossref` | Downloads the Crossref snapshot from two months before the current month and converts it. |
| `PrepareDatacite` | Requests, downloads and converts the DataCite dump. |
| `PrepareJalc` | Downloads and converts the JaLC dump. |

Each source is converted into two kinds of CSV: metadata for Meta (`dir/input/meta`) and citations for Index (`dir/input/index`). The original downloads are deleted after conversion to save disk space.

PubMed, OpenAIRE and Zotero tasks exist in the code but are currently disabled.

**2. Validate**

| Task | Description |
|---|---|
| `Validation` | Validates all converted Meta and Index CSVs with oc_validator and handles invalid data according to `validation_elimination`. |

**3. Build Meta**

| Task | Description |
|---|---|
| `DatabaseSwitchOn` | Loads the optional previous Meta dump (`dir/input/meta-import`) into a QLever index. |
| `OCMetaPreprocessing` | Generates Meta's config file and preprocesses the validated input. |
| `OCMetaProcessing` | Runs the main Meta process against two Fuseki triplestores (data and provenance) and Redis. |
| `OCMetaVerification` | Runs Meta's verification script and writes a report. |
| `OCMetaCsv` | Exports Meta's output as CSV. |
| `OCMetaConvertCitations` | Converts the validated citations to use Meta's identifiers (OMIDs). |

**4. Build Index**

| Task | Description |
|---|---|
| `Meta2Redis` | Generates Index's config file and loads Meta's RDF output into Redis. |
| `OCIndexCNC` | Creates the citation data from the converted citations. |
| `OCIndexCits2Redis` | Loads the citations into Redis. |
| `OCIndexDump` | Produces the Index dump. |

The Docker containers each step needs are started and removed automatically, and the workflow waits for each service to become ready before continuing.

---

## Running the patches workflow

The patches workflow runs **after** the main workflow, since it works on Meta's CSV output.

```
python workflow_patches.py --local-scheduler
```

The `--local-scheduler` flag works the same way as in the main workflow.

### oc_alignoa

`Patch_OC_Align_OA` aligns Meta's identifiers with OpenAlex. It:

1. generates `oc_alignoa_config.yaml` from `config.yaml`,
2. zips Meta's CSV output (`ocmetacsv_output`) into the file oc_alignoa reads,
3. runs oc_alignoa through Poetry.

oc_alignoa needs a local copy of the **OpenAlex snapshot** (works and sources, as JSONL) in the folders set in `config.yaml`. The workflow doesn't download it, because the full snapshot is several terabytes. To download it yourself:

```
aws s3 sync s3://openalex/data/jsonl <target directory> --no-sign-request
```

This needs the [AWS CLI](https://aws.amazon.com/cli/), but no AWS account. You can sync only the subfolders you need (`works` and `sources`).

oc_alignoa runs from inside its own repository folder, so any relative paths you set for it in `config.yaml` are resolved from there. Use paths that lead back into this repository (e.g. `../../dataprod_workflow/dir/...`) or absolute paths.

---

## Directory structure

The workflow creates and uses a `dir/` folder in the repository root:

```
dir/
├── input/
│   ├── downloaded/     # raw source dumps (deleted after conversion)
│   ├── meta/           # converted metadata CSVs
│   ├── index/          # converted citation CSVs
│   └── meta-import/    # optional: previous Meta dump to import
├── temp/               # intermediate files, validation reports, generated configs
└── output/
    └── meta/           # Meta output (RDF, CSV)
```

---

## Re-running and resuming

Each task writes a marker file (usually `success.txt`) when it finishes. On the next run, Luigi skips every task whose marker exists, so an interrupted run resumes from the first unfinished task.

To re-run a task, delete its marker file. Luigi then reruns that task and everything that depends on it.

---

## Platform notes

The workflow is primarily run on Debian Linux, but it also runs on Windows:

- On Linux, the QLever container runs as the current user, so the index files it writes aren't owned by root. Windows has no equivalent, so this is skipped there.
- After installing a tool such as `wget` or Poetry on Windows, restart your terminal or editor so the updated `PATH` is picked up.
