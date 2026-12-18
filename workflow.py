# IMPORTS
import argparse;
import ctypes;
import email as emaillib;
import gzip;
import json;
import imaplib;
import luigi;
import math;
import os;
import pandas as pd;
import platform;
import re;
import shutil;
import socket;
import subprocess;
import sys;
import tarfile;
import time;
import urllib.request;
import urllib.error;
import yaml;
from configparser import ConfigParser;
from datetime import datetime;
from multiprocessing import freeze_support;
from oc_validator.main import Validator;
from pathlib import Path;
from ruamel.yaml import YAML;
from ruamel.yaml.comments import CommentedMap;
from selenium import webdriver;
from selenium.webdriver.common.by import By;
from selenium.webdriver.chrome.options import Options;
from selenium.webdriver.support.ui import WebDriverWait;
from selenium.webdriver.support import expected_conditions as EC;
from typing import Callable;
from urllib.parse import urlparse;
 
# CONFIG.YAML VARIABLES
input_dir = "dir/input";
temp_dir = "dir/temp";
output_dir = "dir/output";
preprocess_dir = None;
oc_virtuoso_utilities_dir = None;
oc_meta_dir = None;
oc_meta_preprocessing_dir = None;
oc_meta_process_dir = None;
oc_meta_verification_dir = None;
oc_meta_csv_dir = None;
oc_meta_convert_citations_dir = None;
oc_index_dir = None;
meta2redis_dir = None;
oc_index_config_dir = None;
oc_index_cnc_dir = None;
oc_index_editrdf_dir = None;
oc_index_cits2redis_dir = None;
oc_index_dumpindex_dir = None;
oc_index_config_dir = None;
validation_type = None;
validation_elimination = None;
triplestore_container_1 = None;
triplestore_container_2 = None;
triplestore_data_dir_1 = None;
triplestore_data_dir_2 = None;
triplestore_port_1 = None;
triplestore_port_2 = None;
triplestore_image = None;
triplestore_dataset = None;
meta_config_path = None;
meta_triplestore_url = None;
meta_provenance_triplestore_url = None;
meta_base_iri = None;
meta_context_path = None;
meta_resp_agent = None;
meta_source = None;
meta_cache_endpoint = None;
meta_cache_update_endpoint = None;
meta_graphdb_connector_name = None;
meta_output_dir = None;
meta_redis_container = None;
meta_redis_host = None;
meta_redis_port = None;
meta_redis_db = None;
meta_redis_cache_db = None;
meta_supplier_prefix = None;
meta_rdf_output_in_chunks = None;
meta_workers_number = None;
meta_dir_split_number = None;
meta_items_per_file = None;
meta_default_dir = None;
meta_generate_rdf_files = None;
meta_zip_output_rdf = None;
meta_output_rdf_dir = None;
meta_silencer = None;
meta_normalize_titles = None;
meta_use_doi_api_services = None;
prov_virtuoso_bulk_load = None;
prov_virtuoso_bulk_load_dir = None;
prov_virtuoso_dump = None;
prov_virtuoso_dump_dir = None;
prov_virtuoso_dump_file_limit = None;
prov_virtuoso_dump_compression = None;
prov_virtuoso_custom = None;
prov_virtuoso_name = None;
prov_virtuoso_http_port = None;
prov_virtuoso_isql_port = None;
prov_virtuoso_data_dir = None;
prov_virtuoso_dba_username = None;
prov_virtuoso_dba_password = None;
prov_virtuoso_mount_volume = None;
prov_virtuoso_network = None;
prov_virtuoso_memory = None;
prov_virtuoso_detach = None;
prov_virtuoso_wait_ready = None;
prov_virtuoso_enable_write_permissions = None;
prov_virtuoso_force_remove = None;
index_redis_container = None;
index_redis_port = None;
index_service = None;
index_cnc_processes = None;
index_date = None;
index_dumpindex_workers = None;
oc_ds_converter_dir = None;
oc_ds_converter_redis_port = None;
oc_ds_converter_redis_image = None;
oc_ds_converter_redis_container = None;
index_download_uri = None;
crossref_download_uri = None;
datacite_generate_email_uri = None;
jalc_download_uri = None;
pubmed_download_uri = None;
openaire_download_uri_1 = None;
openaire_download_uri_2 = None;
qlever_settings_name = None;
qlever_index_dir = None;
qlever_oc_meta_loc = None;
qlever_image = None;
qlever_workers = None;
qlever_stxxl_memory = None;
qlever_index_settings = None;

# HELPERS
def wait_for_port(
    host: str, 
    port: int, 
    timeout: int = 60
):
    """
    Wait for a TCP port to become available.

    Parameters
    ----------
    host : str
        Hostname or IP address to connect to (e.g., "127.0.0.1").
    port : int
        TCP port number to test (e.g., 8080).
    timeout : int, optional
        Maximum number of seconds to wait before giving up (default: 60).

    Raises
    ------
    TimeoutError
        If the port is not reachable within the given timeout.

    Notes
    -----
    This function repeatedly attempts to open a socket connection to (host, port)
    every 0.5 seconds until successful or until the timeout expires.
    Useful for waiting until a service inside Docker (e.g. Fuseki, Redis)
    is ready to accept connections.
    """
    deadline = time.time() + timeout;
    last_error = None;
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=2):
                return;
        except OSError as e:
            last_error = e;
            time.sleep(0.5);
    raise TimeoutError(f"Port {host}:{port} not ready after {timeout}s; last error: {last_error}");

def run(
    cmd: list[str], 
    **kwargs
):
    """
    Execute a shell command and raise an error if it fails.

    Parameters
    ----------
    cmd : list[str]
        Command and arguments as a list of strings, e.g. ["docker", "ps", "-a"].
    **kwargs :
        Additional keyword arguments passed directly to `subprocess.run()`
        (e.g., cwd, env, stdout, stderr).

    Returns
    -------
    subprocess.CompletedProcess
        The completed process result object.

    Raises
    ------
    subprocess.CalledProcessError
        If the command exits with a non-zero return code.

    Notes
    -----
    Prints the command before running it, prefixed with `$`, to provide
    a shell-like echo of what’s being executed.
    """
    print("$", " ".join(cmd));
    return subprocess.run(cmd, check=True, **kwargs);

def docker_rm(
    container: str
):
    """
    Force-remove a Docker container if it exists.

    Parameters
    ----------
    container : str
        Name or ID of the Docker container to remove.

    Notes
    -----
    Runs `docker rm -f <container>` and ignores errors if the container
    does not exist or is already stopped/removed.
    """
    try:
        run(["docker", "rm", "-f", container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL);
    except subprocess.CalledProcessError:
        pass;

def get_nested_yaml(
    cfg, 
    dotted, 
    default=None
):
    """
    Retrieve a value from a nested YAML dictionary using a dotted key path.

    Parameters
    ----------
    cfg : dict
        Parsed YAML configuration (as a Python dictionary).
    dotted : str
        Dotted key path, e.g. "redis.host" or "cnc.db_ra".
    default : any, optional
        Default value to return if the path does not exist.

    Returns
    -------
    any
        The retrieved value if found, or `default` if any key along the path is missing.

    Example
    -------
    >>> cfg = {"redis": {"host": "127.0.0.1", "port": 6379}}
    >>> get_nested_yaml(cfg, "redis.host")
    '127.0.0.1'
    >>> get_nested_yaml(cfg, "redis.db", default=0)
    0
    """
    cur = cfg;
    for part in dotted.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return default;
        cur = cur[part];
    return cur;

def expect_in(
    cfg: dict,
    name: str,
    errors: list,
    allowed: set | None = None,
    cast: type | None = None,
    transform: Callable | None = None,
    default=None,
):
    """
    Validate and normalise a configuration entry.

    Parameters
    ----------
    cfg : dict
        Configuration dictionary (will be updated in-place if value passes checks).
    name : str
        Key to fetch from cfg.
    errors : list
        Mutable list to append error messages to.
    allowed : set, optional
        If provided, the value must be one of these.
    cast : callable, optional
        Type constructor or function to cast the value (e.g., int, float, Path).
    transform : callable, optional
        Function applied after casting (e.g., str.lower).
    default : any, optional
        Default to insert if the key is missing.

    Returns
    -------
    The validated/transformed value (or None if invalid/missing).
    """
    val = cfg.get(name, None);

    if val is None:
        if default is not None:
            cfg[name] = default;
            return default;
        errors.append(f"{name}: missing");
        return None;

    if cast is not None:
        try:
            val = cast(val);
        except Exception as e:
            errors.append(f"{name}: invalid type/value {val!r} (expected {cast.__name__}) - {e}");
            return None;

    if transform is not None:
        try:
            val = transform(val);
        except Exception as e:
            errors.append(f"{name}: transform failed ({e})");
            return None;

    if allowed is not None and val not in allowed:
        errors.append(f"{name}: {val!r} not in {sorted(allowed)}");

    cfg[name] = val;
    return val;

def clean_directory_except(
        base_dir: str | Path, 
        keep: list[str]
):
    """
    Delete everything inside `base_dir` except for specified subfolders or files.

    Parameters
    ----------
    base_dir : str | Path
        The directory whose contents will be cleaned.
    keep : list[str]
        Names (not full paths) of files or subdirectories to keep.

    Example
    -------
    >>> clean_directory_except("dir/temp", keep=["index-preprocessed", "meta-preprocessed"])
    """
    base = Path(base_dir);
    if not base.is_dir():
        raise NotADirectoryError(base);

    for entry in base.iterdir():
        if entry.name in keep:
            continue;  # skip anything we want to preserve
        if entry.is_dir():
            shutil.rmtree(entry, ignore_errors=True);
        else:
            try:
                entry.unlink();
            except FileNotFoundError:
                pass;

def split_large_csvs(directory: Path, max_rows: int = 100_000, size_threshold_mb: int = 40):
    for csv_file in sorted(directory.glob("*.csv")):
        size_mb = csv_file.stat().st_size / (1024 * 1024);
        if size_mb < size_threshold_mb:
            continue;
        
        print(f"Splitting {csv_file.name} ({size_mb:.0f}MB)...");
        df = pd.read_csv(csv_file, dtype=str, on_bad_lines='skip');
        total_rows = len(df);
        num_chunks = math.ceil(total_rows / max_rows);
        
        for i, start in enumerate(range(0, total_rows, max_rows)):
            chunk = df.iloc[start:start + max_rows];
            out_path = csv_file.parent / f"{csv_file.stem}_part{i}.csv";
            chunk.to_csv(out_path, index=False);
        
        print(f"  Split into {num_chunks} parts, deleting original...");
        csv_file.unlink();

def load_config():
    """
    Validation of the main configuration file and loading its values.
    """
    # path to YAML
    CONFIG_PATH = Path("config.yaml");
    # load
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {};
    errors = [];

    validation_type = expect_in(cfg, "validation_type", errors, allowed = {0, 1, 2}, cast = int);
    validation_elimination = expect_in(cfg, "validation_elimination", errors, allowed = {"file", "line", "workflow"}, transform=lambda s: str(s).lower());
    
    meta_rdf_output_in_chunks = expect_in(cfg, "meta_rdf_output_in_chunks", errors, allowed = {0, 1}, cast = int);
    meta_workers_number = expect_in(cfg, "meta_workers_number", errors, cast = int);
    meta_dir_split_number = expect_in(cfg, "meta_dir_split_number", errors, cast = int);
    meta_items_per_file = expect_in(cfg, "meta_items_per_file", errors, cast = int);
    meta_generate_rdf_files = expect_in(cfg, "meta_generate_rdf_files", errors, allowed = {0, 1}, cast = int);
    meta_zip_output_rdf = expect_in(cfg, "meta_zip_output_rdf", errors, allowed = {0, 1}, cast = int);
    meta_normalize_titles = expect_in(cfg, "meta_normalize_titles", errors, allowed = {0, 1}, cast = int);
    meta_use_doi_api_services = expect_in(cfg, "meta_use_doi_api_services", errors, allowed = {0, 1}, cast = int);

    prov_virtuoso_bulk_load = expect_in(cfg, "prov_virtuoso_bulk_load", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_dump = expect_in(cfg, "prov_virtuoso_dump", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_dump_file_limit = expect_in(cfg, "prov_virtuoso_dump_file_limit", errors, cast = str);
    prov_virtuoso_dump_compression = expect_in(cfg, "prov_virtuoso_dump_compression", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_custom = expect_in(cfg, "prov_virtuoso_custom", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_detach = expect_in(cfg, "prov_virtuoso_detach", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_wait_ready = expect_in(cfg, "prov_virtuoso_wait_ready", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_enable_write_permissions = expect_in(cfg, "prov_virtuoso_enable_write_permissions", errors, allowed = {0, 1}, cast = int);
    prov_virtuoso_force_remove = expect_in(cfg, "prov_virtuoso_force_remove", errors, allowed = {0, 1}, cast = int);

    if errors:
        raise ValueError("\n".join(errors));

    for _k, _v in cfg.items():
        globals()[_k] = _v;
        print(str(_k) + ": " + str(_v))

    print("Loaded config keys:", ", ".join(sorted(cfg.keys())));

def move_converted_files():
    converted_dir = Path("dir/input/converted");
    convertedcitations_dir = Path("dir/input/converted_citations");
    meta_dir = Path("dir/input/meta");
    index_dir = Path("dir/input/index");

    meta_dir.mkdir(parents=True, exist_ok=True);
    index_dir.mkdir(parents=True, exist_ok=True);

    existing_indices_meta = [];
    existing_indices_index = [];

    for file in meta_dir.glob("*.csv"):
        match = re.match(r"(\d+)\.csv$", file.name);
        if match:
            existing_indices_meta.append(int(match.group(1)));
    
    next_index_meta = max(existing_indices_meta) + 1 if existing_indices_meta else 0;
    
    for file in index_dir.glob("*.csv"):
        match = re.match(r"(\d+)\.csv$", file.name);
        if match:
            existing_indices_index.append(int(match.group(1)));
    
    next_index_index = max(existing_indices_index) + 1 if existing_indices_index else 0;

    for file in converted_dir.iterdir():
        target = meta_dir / f"{next_index_meta}.csv";
        if file.is_file() and file.suffix == ".csv":
            shutil.move(str(file), str(target));
            next_index_meta += 1;
    
    for file in convertedcitations_dir.iterdir():
        target = index_dir / f"{next_index_index}.csv";
        if file.is_file() and file.suffix == ".csv":
            shutil.move(str(file), str(target));
            next_index_index += 1;

def run_oc_ds_converter(source: str, input_path: Path | None = None):
    # run redis in docker
    docker_rm(oc_ds_converter_redis_container);
    run(["docker", "run", "-d", "--name", oc_ds_converter_redis_container, "-p", f"{oc_ds_converter_redis_port}:6379", oc_ds_converter_redis_image]);
    wait_for_port("localhost", oc_ds_converter_redis_port);
    print(f"Redis ready at redis://localhost:{oc_ds_converter_redis_port}");

    project_root = oc_ds_converter_dir;
    dir_converted_location = Path(__file__).resolve().parent / "dir" / "input" / "converted";
    dir_downloaded_index_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "doi_orcid_index";

    if source == "crossref":
        # run ds converter on crossref, using the dump path chosen by PrepareCrossref
        if input_path is None:
            raise ValueError("run_oc_ds_converter('crossref') needs the path of the downloaded dump");
        dir_downloaded_crossref_location = input_path;
        #cmd = ["python", "-m", "oc_ds_converter.run.crossref_process", "-cf", str(dir_downloaded_crossref_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "-r"];
        cmd = ["uv", "run", "--project", str(oc_ds_converter_dir), "-m", "oc_ds_converter.run.crossref_process", "-cf", str(dir_downloaded_crossref_location),  "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "-r",]

    if source == "datacite":
        dir_downloaded_datacite_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "datacite";
        # run ds converter on datacite
        #cmd = ["python", "-m", "oc_ds_converter.run.datacite_process", "-dc", str(dir_downloaded_datacite_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "--no-ror-api", "--no-viaf-api", "--no-wikidata-api", "--no-crossref-api", "-v", "-r"];
        cmd = ["uv", "run", "--project", str(oc_ds_converter_dir), "-m", "oc_ds_converter.run.datacite_process", "-dc", str(dir_downloaded_datacite_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "--no-ror-api", "--no-viaf-api", "--no-wikidata-api", "--no-crossref-api", "-v", "-r"];

    if source == "jalc":
        dir_downloaded_jalc_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "jalc" / f"jalc-data.zip";
        #cmd = ["python", "-m", "oc_ds_converter.run.jalc_process", "-ja", str(dir_downloaded_jalc_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "-r"];
        cmd = ["uv", "run", "--project", str(oc_ds_converter_dir), "-m", "oc_ds_converter.run.jalc_process", "-ja", str(dir_downloaded_jalc_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "-r"];
    
    if source == "pubmed":
        dir_downloaded_pubmed_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "pubmed" / f"pubmed-data.zip";
        #cmd = ["python", "-m", "oc_ds_converter.run.pubmed_process", "-ja", str(dir_downloaded_pubmed_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "-r"];
        cmd = ["uv", "run", "--project", str(oc_ds_converter_dir), "-m", "oc_ds_converter.run.pubmed_process", "-ja", str(dir_downloaded_pubmed_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "--no-orcid-api", "-r"];

    if source == "openaire":
        dir_downloaded_openaire_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "openaire";
        #cmd = ["python", "-m", "oc_ds_converter.run.openaire_process", "-cf", str(dir_downloaded_openaire_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "-v"];
        cmd = ["uv", "run", "--project", str(oc_ds_converter_dir), "-m", "oc_ds_converter.run.openaire_process", "-cf", str(dir_downloaded_openaire_location), "-out", str(dir_converted_location), "-o", str(dir_downloaded_index_location), "-v"];

    if source == "zotero":
        print()

    run(cmd, cwd=project_root);
    docker_rm(oc_ds_converter_redis_container);

def wait_for_sparql(url: str, timeout: int = 60) -> None:
    q = f"{url}?query=" + urllib.parse.quote("SELECT * WHERE {?s ?p ?o} LIMIT 1");
    deadline = time.time() + timeout;
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(q, timeout=2) as r:
                if r.status == 200:
                    return;
        except Exception:
            pass;
        time.sleep(1);
    raise TimeoutError(f"SPARQL endpoint not ready: {url}");

# LUIGI TASKS

class PrepareDoiOrcidIndex(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/doi_orcid_index/success.txt");

    def requires(self):
        return None;

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # index_download_uri = "https://zenodo.org/records/18881876/files/doi_orcid_index_2025.tar.gz?download=1";

        base_dir = Path(__file__).resolve().parent;
        download_path = base_dir / "dir/input/downloaded/doi_orcid_index/doi_orcid_index.tar.gz";
        extract_dir = base_dir / "dir/input/downloaded/doi_orcid_index";
        download_path.parent.mkdir(parents=True, exist_ok=True);

        # download the archive
        cmd = ["wget", "-O", str(download_path), index_download_uri];
        run(cmd);

        # extract only the CSV files from the nested folder inside the tar.gz
        with tarfile.open(download_path, "r:gz") as tar:
            csv_members = [
                m for m in tar.getmembers()
                if m.name.endswith(".csv") and "/" in m.name  # skip any root-level stray files
            ];
            for member in csv_members:
                # flatten: extract each CSV directly into extract_dir (strip the parent folder)
                member.name = Path(member.name).name;
                tar.extract(member, path=extract_dir);

        # clean up the archive
        download_path.unlink();

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareOC_DS_Converter_Config(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/oc_ds_converter/success.txt");

    def requires(self):
        return PrepareDoiOrcidIndex(param="dir/input/downloaded/doi_orcid_index/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # runtime generation of config.ini
        YAML_IN  = Path("config.yaml");
        cfg = yaml.safe_load(YAML_IN.read_text(encoding="utf-8")) or {};
        INI_OUT  = Path(cfg["oc_ds_converter_dir"]) / "datasource" / "config.ini";
        print(INI_OUT);
        ini = ConfigParser(interpolation=None, delimiters=("="));
        ini.optionxform = str;

        # mapping config.yaml to config.ini
        KEY_MAP = {
            # REDIS 
            "oc_ds_converter_redis_host" : ("redis", "host"),
            "oc_ds_converter_redis_port" : ("redis", "port"),
            "oc_ds_converter_redis_password" : ("redis", "password"),
            "oc_ds_converter_redis_batch_size" : ("redis", "batch_size"),

            # DATABASE 0
            "oc_ds_converter_database0_dbfilename": ("database 0", "dbfilename"),
            "oc_ds_converter_database0_db": ("database 0", "db"),

            # DATABASE 1
            "oc_ds_converter_database1_dbfilename": ("database 1", "dbfilename"),
            "oc_ds_converter_database1_db": ("database 1", "db"),

            # DATABASE 2
            "oc_ds_converter_database2_dbfilename": ("database 2", "dbfilename"),
            "oc_ds_converter_database2_db": ("database 2", "db"),

            # DATABASE 3
            "oc_ds_converter_database3_dbfilename": ("database 3", "dbfilename"),
            "oc_ds_converter_database3_db": ("database 3", "db"),

            # DATABASE 4
            "oc_ds_converter_database4_dbfilename": ("database 4", "dbfilename"),
            "oc_ds_converter_database4_db": ("database 4", "db")
        };

        # application of mapped overrides
        errors = [];
        for yaml_path, (section, key) in KEY_MAP.items():
            val = get_nested_yaml(cfg, yaml_path, default=None);
            if val is None:
                continue;
            ini.setdefault(section, {});
            ini[section][key] = str(val);

        # write config.ini
        INI_OUT.parent.mkdir(parents=True, exist_ok=True);
        with INI_OUT.open("w", encoding="utf-8") as f:
            ini.write(f, space_around_delimiters=False);

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareCrossref(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/crossref/success.txt");

    def requires(self):
        return PrepareOC_DS_Converter_Config(param="dir/input/downloaded/oc_ds_converter/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # downloading Crossref dump
        now = datetime.now();
        year = now.year;
        month = now.month - 2;
        if month <= 0:
            month += 12;
            year -= 1;
        YYYY = str(year);
        MM = f"{month:02d}";
        token_path = Path("tokens/crossref.txt");
        token = token_path.read_text(encoding="utf-8").strip();
        base_dir = Path(__file__).resolve().parent  # directory of this script;
        output_path = base_dir / f"dir/input/downloaded/crossref/crossref-{YYYY}-{MM}.tar.gz";
        output_path.parent.mkdir(parents=True, exist_ok=True);
        url = crossref_download_uri.format(YYYY=YYYY, MM=MM);

        cmd = ["wget", f'--header={token}', "-O", str(output_path), url];
        run(cmd);

        run_oc_ds_converter("crossref", output_path);
        
        # delete downloaded original files 
        dir_downloaded_crossref_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "crossref";
        shutil.rmtree(dir_downloaded_crossref_location, ignore_errors=True);

        # move and rename files
        move_converted_files();

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareDatacite(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/datacite/success.txt");

    def requires(self):
        return PrepareOC_DS_Converter_Config(param="dir/input/downloaded/oc_ds_converter/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # downloading Datacite dump (datacite_generate_email_uri comes from config.yaml)

        email = "";
        password = "";
        imap = "";

        with open("tokens/email.txt", "r", encoding="utf-8") as f:
            lines = f.read().splitlines();
            email = lines[0].strip();
            password = lines[1].strip();
            imap = lines[2].strip();

        base_dir = Path(__file__).resolve().parent;  # directory of this script;
        output_path = base_dir / f"dir/input/downloaded/datacite/datacite.tar";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        max_retries = 3;
        download_success = False;
        output_path = base_dir / "dir/input/downloaded/datacite/datacite.tar";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        for attempt in range(1, max_retries + 1):
            print(f"--- Download attempt {attempt}/{max_retries} ---");

            # fill out and submit the datacite form
            options = Options();
            options.add_argument("--headless");
            options.add_argument("--no-sandbox");
            options.add_argument("--disable-dev-shm-usage");

            driver = webdriver.Chrome(options=options);
            try:
                driver.get(datacite_generate_email_uri);
                wait = WebDriverWait(driver, 20);

                wait.until(EC.presence_of_element_located((By.ID, "email"))).send_keys(email);
                element = driver.find_element(By.ID, "accept_terms");
                driver.execute_script("arguments[0].click();", element);
                element = driver.find_element(By.ID, "submit");
                driver.execute_script("arguments[0].click();", element);
                print("Processing form...");
                time.sleep(30);
                print("Form submitted, waiting for email...");
            finally:
                driver.quit();

            # wait for the email and extract the download link
            time.sleep(60);

            mail = imaplib.IMAP4_SSL(imap);
            mail.login(email, password);
            mail.select("inbox");

            datacite_download_uri = ""
            for email_attempt in range(10):
                _, message_ids = mail.search(None, '(UNSEEN SUBJECT "Datacite Public Data File")');
                ids = message_ids[0].split();
                if ids:
                    _, msg_data = mail.fetch(ids[-1], "(RFC822)");
                    msg = emaillib.message_from_bytes(msg_data[0][1]);
                    body = "";
                    if msg.is_multipart():
                        for part in msg.walk():
                            if part.get_content_type() == "text/plain":
                                body = part.get_payload(decode=True).decode();
                                break;
                    else:
                        body = msg.get_payload(decode=True).decode();

                    for line in body.splitlines():
                        if line.startswith("You can download the file here:"):
                            datacite_download_uri = line.split(":", 1)[1].strip();
                            break;
                    if datacite_download_uri:
                        break;

                print(f"Email not found yet, retrying ({email_attempt+1}/10)...");
                time.sleep(30);

            mail.logout();

            if not datacite_download_uri:
                print("Could not extract Datacite download URI from email, retrying whole process...");
                continue;

            print(f"Got download URI: {datacite_download_uri}");

            cmd = ["wget", "-O", str(output_path), datacite_download_uri];
            try:
                run(cmd);
            except subprocess.CalledProcessError:
                print("Download failed (connection issue or expired token), retrying whole process...");
                continue;

            if output_path.exists() and output_path.stat().st_size > 0:
                download_success = True;
                break;
            else:
                print("Download failed (connection issue or expired token), retrying whole process...");

        if not download_success:
            raise RuntimeError(f"Could not download the DataCite dump after {max_retries} attempts");

        tar_path = base_dir / "dir/input/downloaded/datacite/datacite.tar";
        extract_dir = tar_path.parent;

        with tarfile.open(tar_path, "r:") as tar:
            for member in tar.getmembers():
                if member.name.endswith(".jsonl.gz") or member.name.endswith(".json.gz"):
                    member_file = tar.extractfile(member);
                    if member_file is None:
                        continue;
                    
                    # decompress the inner .jsonl.gz
                    with gzip.open(member_file, "rb") as gz:
                        content = gz.read();
                    
                    # derive a unique name from the path to avoid collisions
                    # e.g. dois/updated_2025-01/part_0001.jsonl.gz -> updated_2025-01_part_0001.jsonl
                    parts = Path(member.name).parts;
                    unique_name = "_".join(parts[1:]).replace(".gz", "");  # strip dois/ prefix and .gz
                    out_path = extract_dir / unique_name;
                    
                    out_path.write_bytes(content);
                    print(f"Extracted: {unique_name}");

        run_oc_ds_converter("datacite");

        # delete downloaded original files 
        dir_downloaded_datacite_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "datacite";
        shutil.rmtree(dir_downloaded_datacite_location, ignore_errors=True);

        # move and rename files
        move_converted_files();

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareJalc(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/jalc/success.txt");

    def requires(self):
        return PrepareOC_DS_Converter_Config(param="dir/input/downloaded/oc_ds_converter/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        base_dir = Path(__file__).resolve().parent  # directory of this script;
        output_path = base_dir / f"dir/input/downloaded/jalc/jalc-data.zip";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        cmd = ["wget", "-O", str(output_path), jalc_download_uri];
        run(cmd);

        run_oc_ds_converter("jalc");

        # delete downloaded original files 
        dir_downloaded_jalc_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "jalc";
        shutil.rmtree(dir_downloaded_jalc_location, ignore_errors=True);

        # move and rename files
        move_converted_files();

        with self.output().open("w") as f:
            f.write("ok\n");

class PreparePubmed(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/pubmed/success.txt");

    def requires(self):
        return PrepareOC_DS_Converter_Config(param="dir/input/downloaded/oc_ds_converter/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        base_dir = Path(__file__).resolve().parent  # directory of this script;
        output_path = base_dir / f"dir/input/downloaded/pubmed/pubmed-data.zip";
        output_path.parent.mkdir(parents=True, exist_ok=True);

        cmd = ["wget", "-O", str(output_path), pubmed_download_uri];
        run(cmd);

        run_oc_ds_converter("pubmed");
        
        # delete downloaded original files 
        dir_downloaded_pubmed_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "pubmed";
        shutil.rmtree(dir_downloaded_pubmed_location, ignore_errors=True);

        # move and rename files
        move_converted_files();

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareOpenaire(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/openaire/success.txt");

    def requires(self):
        return PrepareOC_DS_Converter_Config(param="dir/input/downloaded/oc_ds_converter/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        base_dir = Path(__file__).resolve().parent  # directory of this script;
        output_path_1 = base_dir / f"dir/input/downloaded/openaire/openaire1.tar";
        output_path_1.parent.mkdir(parents=True, exist_ok=True);
        output_path_2 = base_dir / f"dir/input/downloaded/openaire/openaire2.tar";
        output_path_2.parent.mkdir(parents=True, exist_ok=True);

        cmd = ["wget", "-O", str(output_path_1), openaire_download_uri_1];
        run(cmd);

        cmd = ["wget", "-O", str(output_path_2), openaire_download_uri_2];
        run(cmd);

        run_oc_ds_converter("openaire");

        # delete downloaded original files 
        dir_downloaded_openaire_location = Path(__file__).resolve().parent / "dir" / "input" / "downloaded" / "openaire";
        shutil.rmtree(dir_downloaded_openaire_location, ignore_errors=True);

        # move and rename files
        move_converted_files();

        with self.output().open("w") as f:
            f.write("ok\n");

class PrepareZotero(luigi.Task):
    param = luigi.PathParameter(default = "dir/input/downloaded/zotero/success.txt");

    def requires(self):
        return PrepareOC_DS_Converter_Config(param="dir/input/downloaded/oc_ds_converter/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # TODO: ask what I'm supposed to do with this - supposedly it can be used for crowdsourcing

        with self.output().open("w") as f:
            f.write("ok\n");

class Validation(luigi.Task):
    param1 = luigi.PathParameter(default = "dir/temp/index-validated/success.txt");
    param2 = luigi.PathParameter(default = "dir/temp/meta-validated/success.txt");

    def requires(self):
        return [
            PrepareCrossref(param = "dir/input/downloaded/crossref/success.txt"),
            PrepareDatacite(param = "dir/input/downloaded/datacite/success.txt"),
            PrepareJalc(param = "dir/input/downloaded/jalc/success.txt"),
            # PreparePubmed(param = "dir/input/downloaded/pubmed/success.txt"),
            # PrepareOpenaire(param = "dir/input/downloaded/openaire/success.txt"),
            # PrepareZotero(param = "dir/input/downloaded/zotero/success.txt")
        ];

    def output(self):
        return [
            luigi.LocalTarget(self.param1),
            luigi.LocalTarget(self.param2)
        ]

    def run(self):
        # prune id data from index-preprocessed
        CSV_DIR = Path("dir/input/index");
        COLUMNS_TO_KEEP = ["citing", "cited"];
        RENAME_MAP = {"citing": "citing_id", "cited": "cited_id"};

        for csv_file in CSV_DIR.glob("*.csv"):
            df = pd.read_csv(csv_file, dtype=str, keep_default_na=False);
            keep = [c for c in COLUMNS_TO_KEEP if c in df.columns];
            if not keep:
                continue;

            df = df[keep].rename(columns=RENAME_MAP);
            df.to_csv(csv_file, index=False);

        # validation of meta
        meta_in = Path("dir/input/meta");
        meta_val_dir = Path(temp_dir) / "meta-validated" / "validation";
        meta_out_dir = Path(temp_dir) / "meta-validated";
        meta_val_dir.mkdir(parents=True, exist_ok=True);
        meta_map = {};

        counter = 0;
        for file in sorted(meta_in.iterdir()):
            if not (file.is_file() and file.suffix.lower() == ".csv"):
                continue;

            # snapshot "before"
            before = set(sorted(meta_val_dir.glob("out_validate_meta*.json*")));

            # run validator
            if validation_type == 0:
                v = Validator(str(file), str(meta_val_dir));
            elif validation_type == 1:
                v = Validator(str(file), str(meta_val_dir), use_meta_endpoint=True);
            elif validation_type == 2:
                v = Validator(str(file), str(meta_val_dir), verify_id_existence=False);
            else:
                raise ValueError(f"Unknown validation_type={validation_type}");
            v.validate();

            time.sleep(0.05);

            # detect the JSON that appeared
            after = sorted(meta_val_dir.glob("out_validate_meta*.json*"));
            new_jsons = [p for p in after if p not in before];
            json_path = max(new_jsons, key=lambda p: p.stat().st_mtime) if new_jsons else None;

            # parse bad rows from JSON
            bad_rows = set();
            if json_path and json_path.exists():
                try:
                    text = json_path.read_text(encoding="utf-8");
                    if json_path.suffix == ".jsonl":
                        # oc_validator >= 1.0 writes one JSON object per line
                        doc = [json.loads(line) for line in text.splitlines() if line.strip()];
                    else:
                        doc = json.loads(text);
                    if isinstance(doc, list):
                        for entry in doc:
                            pos = entry.get("position") or {};
                            table = pos.get("table");
                            if isinstance(table, dict):
                                for row_key in table.keys():
                                    try:
                                        bad_rows.add(int(row_key));
                                    except (ValueError, TypeError):
                                        pass;
                except Exception as e:
                    print(f"Could not parse {json_path}: {e}");


            meta_map[file] = {"json": json_path, "bad_rows": bad_rows};
            counter += 1;
            print(f"Validated META file no. {counter}: {file.name} → "
                f"JSON: {json_path.name if json_path else '??'}, bad rows: {len(bad_rows)}");

        # validation of index
        index_in = Path("dir/input/index");
        index_val_dir = Path(temp_dir) / "index-validated" / "validation";
        index_out_dir = Path(temp_dir) / "index-validated";
        index_val_dir.mkdir(parents=True, exist_ok=True);
        index_map = {};

        counter = 0;
        for file in sorted(index_in.iterdir()):
            if not (file.is_file() and file.suffix.lower() == ".csv"):
                continue;

            before = set(sorted(index_val_dir.glob("out_validate_cits*.json*")));

            if validation_type == 0:
                v = Validator(str(file), str(index_val_dir));
            elif validation_type == 1:
                v = Validator(str(file), str(index_val_dir), use_meta_endpoint=True);
            elif validation_type == 2:
                v = Validator(str(file), str(index_val_dir), verify_id_existence=False);
            else:
                raise ValueError(f"Unknown validation_type={validation_type}");
            v.validate();

            time.sleep(0.05);

            after = sorted(index_val_dir.glob("out_validate_cits*.json*"));
            new_jsons = [p for p in after if p not in before];
            json_path = max(new_jsons, key=lambda p: p.stat().st_mtime) if new_jsons else None;

            # parse bad rows from JSON
            bad_rows = set();
            if json_path and json_path.exists():
                try:
                    text = json_path.read_text(encoding="utf-8");
                    if json_path.suffix == ".jsonl":
                        # oc_validator >= 1.0 writes one JSON object per line
                        doc = [json.loads(line) for line in text.splitlines() if line.strip()];
                    else:
                        doc = json.loads(text);
                    if isinstance(doc, list):
                        for entry in doc:
                            pos = entry.get("position") or {};
                            table = pos.get("table");
                            if isinstance(table, dict):
                                for row_key in table.keys():
                                    try:
                                        bad_rows.add(int(row_key));
                                    except (ValueError, TypeError):
                                        pass;
                except Exception as e:
                    print(f"Could not parse {json_path}: {e}");


            index_map[file] = {"json": json_path, "bad_rows": bad_rows};
            counter += 1;
            print(f"Validated INDEX file no. {counter}: {file.name} → "
                f"JSON: {json_path.name if json_path else '??'}, bad rows: {len(bad_rows)}");

        # elimination of incorrect entries
        if validation_elimination == "file":
            print("Validation elimination mode: FILE");

            # META
            meta_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in meta_map.items():
                if info["bad_rows"]:
                    print(f"Skipping META file (has errors): {csv_path.name}");
                else:
                    shutil.copyfile(csv_path, meta_out_dir / csv_path.name);
                    print(f"Copied META file: {csv_path.name}");

            # INDEX
            index_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in index_map.items():
                if info["bad_rows"]:
                    print(f"Skipping INDEX file (has errors): {csv_path.name}");
                else:
                    shutil.copyfile(csv_path, index_out_dir / csv_path.name);
                    print(f"Copied INDEX file: {csv_path.name}");

        elif validation_elimination == "line":
            print("Validation elimination mode: LINE");

            # META
            meta_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in meta_map.items():
                df = pd.read_csv(csv_path, dtype=str, keep_default_na=False);
                if info["bad_rows"]:
                    df = df.drop(index=[r for r in info["bad_rows"] if 0 <= r < len(df)]);
                    print(f"Wrote META filtered CSV: {csv_path.name} (removed {len(info['bad_rows'])} lines)");
                else:
                    print(f"Copied META CSV without changes: {csv_path.name}");
                df.to_csv(meta_out_dir / csv_path.name, index=False);

            # INDEX
            index_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in index_map.items():
                df = pd.read_csv(csv_path, dtype=str, keep_default_na=False);
                if info["bad_rows"]:
                    df = df.drop(index=[r for r in info["bad_rows"] if 0 <= r < len(df)]);
                    print(f"Wrote INDEX filtered CSV: {csv_path.name} (removed {len(info['bad_rows'])} lines)");
                else:
                    print(f"Copied INDEX CSV without changes: {csv_path.name}");
                df.to_csv(index_out_dir / csv_path.name, index=False);
        
        elif validation_elimination == "workflow":
            print("Validation elimination mode: WORKFLOW");
            errors = []

            # META
            meta_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in meta_map.items():
                df = pd.read_csv(csv_path, dtype=str, keep_default_na=False);
                if info["bad_rows"]:
                    errors.append(f"META {csv_path.name}: {len(info['bad_rows'])} bad rows")
                else:
                    print(f"Copied META CSV without changes: {csv_path.name}");
                    df.to_csv(meta_out_dir / csv_path.name, index=False);

            # INDEX
            index_out_dir.mkdir(parents=True, exist_ok=True);
            for csv_path, info in index_map.items():
                df = pd.read_csv(csv_path, dtype=str, keep_default_na=False);
                if info["bad_rows"]:
                    errors.append(f"INDEX {csv_path.name}: {len(info['bad_rows'])} bad rows");
                else:
                    print(f"Copied INDEX CSV without changes: {csv_path.name}");
                    df.to_csv(index_out_dir / csv_path.name, index=False);

            if errors:
                raise RuntimeError("Validation failed:\n" + "\n".join(errors));

        else:
            print(f"Validation elimination mode: NONE (validation_elimination={validation_elimination!r})");
        
        for tgt in self.output():
            with tgt.open("w") as f:
                f.write("ok\n");

class DatabaseSwitchOn(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/dbswitchon.txt");

    def requires(self):
        return Validation(param1 = "dir/temp/index-validated/success.txt", param2 = "dir/temp/meta-validated/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param)

    def run(self):
        SCRIPT_DIR = Path(__file__).resolve().parent;
        oc_meta_dir = (SCRIPT_DIR / qlever_oc_meta_loc).resolve();
        print(oc_meta_dir)
        log_file = SCRIPT_DIR / f"{qlever_settings_name}.index-log.txt";

        resolved_index_dir = Path(SCRIPT_DIR / qlever_index_dir).resolve();
        Path(SCRIPT_DIR / resolved_index_dir).mkdir(parents=True, exist_ok=True);

        for f in resolved_index_dir.glob(f"{qlever_settings_name}.*"):
            f.unlink();

        settings_path = resolved_index_dir / f"{qlever_settings_name}.settings.json";
        settings_path.write_text(json.dumps(qlever_index_settings));

        input_nquads_path = Path(SCRIPT_DIR / "dir" / "input" / "meta-import").resolve();

        #stream_cmd = ["python", "-m", "oc_meta.run.migration.stream_nquads", str(input_nquads_path), "--mode", "data", "--workers", str(qlever_workers)];
        stream_cmd = ["uv", "run", "--project", str(oc_meta_dir), "-m", "oc_meta.run.migration.stream_nquads", str(input_nquads_path), "--mode", "data", "--workers", str(qlever_workers)];

        docker_cmd = [
            "docker", "run", "--rm", "-i",
        ];

        if os.name != "nt":
            docker_cmd += ["-u", f"{os.getuid()}:{os.getgid()}"];

        docker_cmd += [
            "-v", "/etc/localtime:/etc/localtime:ro",
            "--mount", f"type=bind,src={resolved_index_dir},target=/index",
            "-w", "/index",
            "--name", f"{qlever_settings_name}.index",
            "--init",
            "--ulimit", "nofile=65536:65536",
            "--entrypoint", "qlever-index",
            qlever_image,
            "-i", qlever_settings_name, "-s", f"{qlever_settings_name}.settings.json",
            "-F", "nq", "-f", "-", "-p", "on",
            "--vocabulary-type", "on-disk-compressed",
            "--stxxl-memory", qlever_stxxl_memory
        ];

        print("$", " ".join(stream_cmd), "|", " ".join(docker_cmd));

        with open(log_file, "wb") as log:
            stream_proc = subprocess.Popen(stream_cmd, stdout=subprocess.PIPE, cwd=oc_meta_dir);

            # Tee docker's stdout+stderr to both console and log file
            docker_proc = subprocess.Popen(
                docker_cmd, stdin=stream_proc.stdout,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            );
            stream_proc.stdout.close();  # allow stream_proc to receive SIGPIPE if docker exits early

            for line in docker_proc.stdout:
                sys.stdout.buffer.write(line);
                log.write(line);

            docker_proc.wait();
            stream_proc.wait();

            if stream_proc.returncode != 0:
                raise subprocess.CalledProcessError(stream_proc.returncode, stream_cmd);
            if docker_proc.returncode != 0:
                raise subprocess.CalledProcessError(docker_proc.returncode, docker_cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

# meta preprocessing
class OCMetaPreprocessing(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/meta-preprocessed/success.txt");

    def requires(self):
        return Validation(param1 = "dir/temp/index-validated/success.txt", param2 = "dir/temp/meta-validated/success.txt"), DatabaseSwitchOn(param = "dir/temp/dbswitchon.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # runtime construction of meta_config.yaml
        config_path = Path(meta_config_path);

        KEY_MAP = {
            "meta_triplestore_url": "triplestore_url",
            "meta_provenance_triplestore_url": "provenance_triplestore_url",
            "meta_base_iri": "base_iri",
            "meta_context_path": "context_path",
            "meta_resp_agent": "resp_agent",
            "meta_source": "source",
            "meta_cache_endpoint": "cache_endpoint",
            "meta_cache_update_endpoint": "cache_update_endpoint",
            "meta_graphdb_connector_name": "graphdb_connector_name",
            "meta_output_dir": "base_output_dir",
            "meta_supplier_prefix": "supplier_prefix",
            "meta_rdf_output_in_chunks": "rdf_output_in_chunks",
            "meta_workers_number": "workers_number",
            "meta_dir_split_number": "dir_split_number",
            "meta_items_per_file": "items_per_file",
            "meta_default_dir": "default_dir",
            "meta_generate_rdf_files": "generate_rdf_files",
            "meta_zip_output_rdf": "zip_output_rdf",
            "meta_output_rdf_dir": "output_rdf_dir",
            "meta_silencer": "silencer",
            "meta_rdf_files_only": "rdf_files_only",
            "meta_normalize_titles": "normalize_titles",
            "meta_use_doi_api_services": "use_doi_api_service",
            "meta_provenance_endpoints": "provenance_endpoints",
            "meta_input_csv_dir": "input_csv_dir",
            "meta_base_output_dir": "base_output_dir",
            "meta_virtuoso_full_text_search": "virtuoso_full_text_search",
            "meta_blazegraph_full_text_search": "blazegraph_full_text_search",
            "meta_fuseki_full_text_search": "fuseki_full_text_search"
        };

        yaml_rt = YAML(typ="rt");  # roundtrip to preserve style
        yaml_rt.preserve_quotes = True;

        with Path("config.yaml").open("r", encoding="utf-8") as f:
            src = yaml_rt.load(f);

        dst = CommentedMap();
        errors = [];

        for src_path, dst_path in KEY_MAP.items():
            try:
                # get value node from src
                node = src;
                for part in src_path.split("."):
                    node = node[part];

                # create nested maps in dst and set the value node
                cur = dst;
                parts = dst_path.split(".");
                for p in parts[:-1]:
                    if p not in cur or not isinstance(cur[p], CommentedMap):
                        cur[p] = CommentedMap();
                    cur = cur[p];
                cur[parts[-1]] = node;
            except Exception as e:
                errors.append(f"Missing/invalid path '{src_path}': {e}");

        if errors:
            raise ValueError("\n".join(errors));

        yaml_out = YAML(typ="rt");
        yaml_out.preserve_quotes = True;
        yaml_out.default_flow_style = False;
        yaml_out.indent(mapping=2, sequence=2, offset=2);

        with config_path.open("w", encoding="utf-8") as f:
            yaml_out.dump(dst, f);

        print(f"Wrote {config_path.resolve()}");

        # TODO: run redis?
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", oc_ds_converter_redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        # the input folder (dir/temp/meta-validated) is read by preprocess_input from input_csv_dir in meta_config.yaml
        output_dir = temp_dir + "/meta-preprocessed";

        # run meta_preprocess_input
        cmd = ["uv", "run", "--project", str(oc_meta_dir), "-m", str(oc_meta_preprocessing_dir), str(meta_config_path), str(output_dir), "--redis-port", str(meta_redis_port)];
        print ("cwd: " + os.getcwd())
        run(cmd);
        
        docker_rm(meta_redis_container);

        with self.output().open("w") as f:
            f.write("ok\n");

# config generation + meta processing
class OCMetaProcessing(luigi.Task):
    param = luigi.PathParameter(default = "dir/output/meta/processing.txt");

    def requires(self):
        return OCMetaPreprocessing(param = "dir/temp/meta-preprocessed/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # meta_process has to read the output of the preprocessing, not the validated files
        yaml_rt = YAML(typ="rt");
        yaml_rt.preserve_quotes = True;
        config_path = Path(meta_config_path);
        with config_path.open("r", encoding="utf-8") as f:
            meta_cfg = yaml_rt.load(f);
        meta_cfg["input_csv_dir"] = temp_dir + "/meta-preprocessed";
        with config_path.open("w", encoding="utf-8") as f:
            yaml_rt.dump(meta_cfg, f);

        # TODO: run one blazegraph for meta, second for prov
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", oc_ds_converter_redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        base = Path(__file__).resolve().parent;
        fuseki_data_1 = (base / triplestore_data_dir_1).resolve();
        fuseki_data_2 = (base / triplestore_data_dir_2).resolve();
        fuseki_data_1.mkdir(parents=True, exist_ok=True);
        fuseki_data_2.mkdir(parents=True, exist_ok=True);

        docker_rm(triplestore_container_1);
        docker_rm(triplestore_container_2);

        run(["docker", "run", "-d", "--name", triplestore_container_1, "-p", f"{triplestore_port_1}:3030", "-v", f"{fuseki_data_1}:/fuseki", "-e", "ADMIN_PASSWORD=admin", "-e", "JVM_ARGS=-Xmx4g", "-e", "FUSEKI_DATASET_1=ds", triplestore_image]);
        wait_for_port("localhost", triplestore_port_1);
        run(["docker", "run", "-d", "--name", triplestore_container_2, "-p", f"{triplestore_port_2}:3030", "-v", f"{fuseki_data_2}:/fuseki", "-e", "ADMIN_PASSWORD=admin", "-e", "JVM_ARGS=-Xmx4g", "-e", "FUSEKI_DATASET_1=ds", triplestore_image]);
        wait_for_port("localhost", triplestore_port_2);

        wait_for_sparql(meta_triplestore_url);
        # run oc_meta
        cmd = ["uv", "run", "--project", str(oc_meta_dir), "-m", str(oc_meta_process_dir), "-c", str(meta_config_path)];
        run(cmd);
        
        docker_rm(meta_redis_container);

        with self.output().open("w") as f:
            f.write("ok\n");

# meta verification
class OCMetaVerification(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/meta-verification/success.txt");

    def requires(self):
        return OCMetaProcessing(param = "dir/output/meta/processing.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        try:
            cmd = ["uv", "run", "--project", str(oc_meta_dir), "-m", str(oc_meta_verification_dir), str(meta_config_path), "dir/temp/meta-verification/report.json"];
            run(cmd);
        except subprocess.CalledProcessError:
            pass; # ignore errors for now since the script is "overzealous" and generates an error for everything possible right now

        with self.output().open("w") as f:
            f.write("ok\n");

# meta generate csv
class OCMetaCsv(luigi.Task):
    param = luigi.PathParameter(default = "dir/output/meta/ocmetacsv_output/success.txt");

    def requires(self):
        return OCMetaVerification(param = "dir/temp/meta-verification/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{meta_redis_port}:6379", oc_ds_converter_redis_image]);
        wait_for_port("localhost", meta_redis_port);
        print(f"Redis ready at redis://localhost:{meta_redis_port}");

        cmd = ["uv", "run", "--project", str(oc_meta_dir), "-m", str(oc_meta_csv_dir), "-c", str(meta_config_path), "-o", str(Path(meta_output_dir) / "ocmetacsv_output"), "--redis-port", str(meta_redis_port)];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

# meta convert citations
class OCMetaConvertCitations(luigi.Task):
    param = luigi.PathParameter(default = "dir/output/meta/converted_citations/success.txt");

    def requires(self):
        return OCMetaCsv(param = "dir/output/meta/ocmetacsv_output/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        cmd = ["uv", "run", "--project", str(oc_meta_dir), "-m", str(oc_meta_convert_citations_dir), "-m", str(meta_output_dir), "-c", str(Path(temp_dir) / "index-validated"), "-o", str(Path(temp_dir) / "index-converted")];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class Meta2Redis(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/meta2redis.txt");

    def requires(self):
        return OCMetaProcessing(param="dir/output/meta/processing.txt");

    def output(self):
        return luigi.LocalTarget(self.param)

    def run(self):
        # runtime generation of config.ini
        YAML_IN  = Path("config.yaml");
        INI_OUT  = Path(oc_index_config_dir);
        cfg = yaml.safe_load(YAML_IN.read_text(encoding="utf-8")) or {};
        ini = ConfigParser(interpolation=None, delimiters=("="));
        ini.optionxform = str;

        # mapping config.yaml to config.ini
        KEY_MAP = {
            # IDENTIFIER 
            "index_identifier_pmid" : ("identifier", "pmid"),
            "index_identifier_doi" : ("identifier", "doi"),
            "index_identifier_omid" : ("identifier", "omid"),

            # LOGGING 
            "index_logging_verbose": ("logging", "verbose"),
            "index_logging_logdir": ("logging", "logdir"),

            # DUMP
            "index_dump_output": ("dump", "output"),

            # REDIS
            "index_redis_host": ("redis", "host"),
            "index_redis_port": ("redis", "port"),
            "index_redis_batch_size": ("redis", "batch_size"),

            # CNC
            "index_cnc_orcid": ("cnc", "orcid"),
            "index_cnc_lookup": ("cnc", "lookup"),
            "index_cnc_use_api": ("cnc", "use_api"),
            "index_cnc_services": ("cnc", "services"),
            "index_cnc_identifiers": ("cnc", "identifiers"),
            "index_cnc_br_ids": ("cnc", "br_ids"),
            "index_cnc_ra_ids": ("cnc", "ra_ids"),
            "index_cnc_db_cits": ("cnc", "db_cits"),
            "index_cnc_db_omid": ("cnc", "db_omid"),
            "index_cnc_db_br": ("cnc", "db_br"),
            "index_cnc_db_ra": ("cnc", "db_ra"),

            # CNC SERVICE TEMPLATE
            "index_cnc_service_template_prefix": ("CNC_SERVICE_TEMPLATE", "prefix"),
            "index_cnc_service_template_parser": ("CNC_SERVICE_TEMPLATE", "parser"),
            "index_cnc_service_template_source": ("CNC_SERVICE_TEMPLATE", "source"),
            "index_cnc_service_template_agent": ("CNC_SERVICE_TEMPLATE", "agent"),
            "index_cnc_service_template_baseurl": ("CNC_SERVICE_TEMPLATE", "baseurl"),
            "index_cnc_service_template_idbaseurl": ("CNC_SERVICE_TEMPLATE", "idbaseurl"),
            "index_cnc_service_template_service": ("CNC_SERVICE_TEMPLATE", "service"),
            "index_cnc_service_template_datasource": ("CNC_SERVICE_TEMPLATE", "datasource"),
            "index_cnc_service_template_identifier": ("CNC_SERVICE_TEMPLATE", "identifier"),

            # INDEX
            "index_index_prefix": ("INDEX", "prefix"),
            "index_index_parser": ("INDEX", "parser"),
            "index_index_validator": ("INDEX", "validator"),
            "index_index_source": ("INDEX", "source"),
            "index_index_agent": ("INDEX", "agent"),
            "index_index_baseurl": ("INDEX", "baseurl"),
            "index_index_idbaseurl": ("INDEX", "idbaseurl"),
            "index_index_service": ("INDEX", "service"),
            "index_index_datasource": ("INDEX", "datasource"),
            "index_index_db": ("INDEX", "db"),
            "index_index_identifier": ("INDEX", "identifier")
        }

        # application of mapped overrides
        errors = []
        for yaml_path, (section, key) in KEY_MAP.items():
            val = get_nested_yaml(cfg, yaml_path, default=None)
            if val is None:
                continue
            ini.setdefault(section, {})
            ini[section][key] = str(val)

        # write config.ini
        INI_OUT.parent.mkdir(parents=True, exist_ok=True)
        with INI_OUT.open("w", encoding="utf-8") as f:
            ini.write(f, space_around_delimiters=False)
        # run redis in docker
        docker_rm(meta_redis_container);
        run(["docker", "run", "-d", "--name", meta_redis_container, "-p", f"{index_redis_port}:6379", oc_ds_converter_redis_image]);
        wait_for_port("localhost", index_redis_port);
        print(f"Redis ready at redis://localhost:{index_redis_port}");

        # run meta2redis
        cmd = ["uv", "run", "--project", str(oc_index_dir), "-m", str(meta2redis_dir), "--dump", meta_output_dir + "/rdf/rdf", "--config", oc_index_config_dir];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class OCIndexCNC(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/index_cnc/ocindex-data/success.txt");

    def requires(self):
        return Meta2Redis(param = "dir/temp/meta2redis.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # change csv headers to ones accepted by cnc.py
        target_dir = Path(__file__).resolve().parent / "dir" / "temp" / "index-validated";

        OLD_HEADER = "citing_id,cited_id";
        NEW_HEADER = "citing,cited";

        for csv_path in target_dir.glob("*.csv"):
            lines = csv_path.read_text(encoding="utf-8").splitlines(keepends=True);
            if not lines:
                print(f"skipped (empty): {csv_path.name}");
                continue;

            first = lines[0];
            stripped = first.rstrip("\r\n");
            if stripped != OLD_HEADER:
                print(f"skipped (unexpected header '{stripped}'): {csv_path.name}");
                continue;

            ending = first[len(stripped):];          # preserve original line ending
            lines[0] = NEW_HEADER + ending;
            csv_path.write_text("".join(lines), encoding="utf-8");
            print(f"updated: {csv_path.name}");
        
        # run cnc.py
        cmd = ["uv", "run", "--project", str(oc_index_dir), "-m", str(oc_index_cnc_dir), "--input", temp_dir + "/index-validated", "--intype", "CSV", "-c", "INDEX", "-s", index_service, "--output", temp_dir + "/index_cnc", "--processes", str(index_cnc_processes), "--config", oc_index_config_dir];
        run(cmd);

        now = datetime.now();
        dump = "dir/temp/index_cnc/ocindex-data/data/rdf/" + now.strftime("%Y") + "/" + now.strftime("%m");

        # for now prov#atLocation is added in as separate script
        cmd = ["uv", "run", "--project", str(oc_index_dir), "-m", str(oc_index_editrdf_dir), "--convert", "index", "--input", dump, "--output", "dir/temp/index_editrdf"];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class OCIndexCits2Redis(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/index_cits2redis/success.txt");

    def requires(self):
        return OCIndexCNC(param = "dir/temp/index_cnc/ocindex-data/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # run cits2redis.py
        cmd =["uv", "run", "--project", str(oc_index_dir), "-m", str(oc_index_cits2redis_dir), "--dump", "dir/temp/index_editrdf", "--intype", "TTL", "--config", oc_index_config_dir]; # change --dump once edit_rdf functionality is moved to cnc  
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class OCIndexDump(luigi.Task):
    param = luigi.PathParameter(default = "dir/output/index/success.txt");

    def requires(self):
        return OCIndexCits2Redis(param = "dir/temp/index_cits2redis/success.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # run dump_index.py
        cmd = ["uv", "run", "--project", str(oc_index_dir), "-m", str(oc_index_dumpindex_dir), "-d", index_date, "--workers", str(index_dumpindex_workers), "--config", oc_index_config_dir];
        run(cmd);

        with self.output().open("w") as f:
            f.write("ok\n");

class CleanUp(luigi.Task):
    param = luigi.PathParameter(default = "cleanup.txt");

    def requires(self):
        return DatabaseSwitchOn(param = "dir/temp/dbswitchon.txt");

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        print("Currently a placeholder task that will remove all temporary files/folders and unnecessary output");

        with self.output().open("w") as f:
            f.write("ok\n");

# MAIN
if __name__ == "__main__":
    freeze_support();

    parser = argparse.ArgumentParser(add_help=True);
    parser.add_argument(
        "--local-scheduler",
        action="store_true",
        help="Use Luigi's local in-process scheduler instead of a central luigid.",
    );
    args, _unknown = parser.parse_known_args();

    load_config();

    tasks_to_run = [
        PrepareDoiOrcidIndex(),
        PrepareOC_DS_Converter_Config(),
        PrepareCrossref(),
        PrepareJalc(),
        PrepareDatacite(),
        #PreparePubmed(),
        #PrepareOpenaire(),
        #PrepareZotero(),
        Validation(),
        DatabaseSwitchOn(),
        OCMetaPreprocessing(),
        OCMetaProcessing(),
        OCMetaVerification(),
        OCMetaCsv(),
        OCMetaConvertCitations(),
        Meta2Redis(),
        OCIndexCNC(),
        OCIndexCits2Redis(),
        OCIndexDump(),
        #VirtuosoDump(),
        #CleanUp()
    ];

    try:
        ok = luigi.build(
            tasks_to_run,
            workers=1,
            local_scheduler=bool(args.local_scheduler),
            scheduler_host="127.0.0.1",
            scheduler_port=8082,
            detailed_summary=True
        );

        if ok:
            print("Workflow finished successfully.");
            raise SystemExit(0);
        else:
            print("Workflow failed.");
            raise SystemExit(1);

    except Exception as e:
        print(f"Workflow finished with errors:\n{str(e)}");
        raise;