# IMPORTS
import argparse;
import luigi;
import socket;
import subprocess;
import time;
import zipfile;
from multiprocessing import freeze_support;
from pathlib import Path;
from ruamel import yaml;
from configparser import ConfigParser;
from typing import Callable;

# CONFIG.YAML VARIABLES
oc_alignoa_patch_dir = None;
oc_alignoa_config_dir = None;
oc_alignoa_dump_dir = None;
oc_alignoa_meta_tables_meta_dump_zip = None;
meta_base_output_dir = None;

# HELPER FUNCTIONS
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
    timeout = 60;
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

def set_nested(d: dict, path: tuple, value):
    for key in path[:-1]:
        d = d.setdefault(key, {});
    d[path[-1]] = value;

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

def load_config():
    """
    Validation of the main configuration file and loading its values.
    """
    # path to YAML
    CONFIG_PATH = Path("config.yaml");
    # load
    config = yaml.YAML(typ="safe", pure=True)
    cfg = config.load(CONFIG_PATH.read_text(encoding="utf-8")) or {};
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
# LUIGI TASKS
class Patch_OC_Align_OA(luigi.Task):
    param = luigi.PathParameter(default = "dir/temp/patches/oc_align_oa.txt");

    def requires(self):
        return None;

    def output(self):
        return luigi.LocalTarget(self.param);

    def run(self):
        # downloading the dump using aws
        #cmd = ["aws", "s3", "sync", "s3://openalex/data/jsonl", str(oc_alignoa_dump_dir), "--no-sign-request"];
        #run(cmd);

        # generate config file for oc_alignoa
        YAML_IN = Path(__file__).resolve().parent / "config.yaml";
        YAML_OUT  = Path(oc_alignoa_config_dir);
        config = yaml.YAML(typ="safe", pure=True)
        cfg = config.load(YAML_IN.read_text(encoding="utf-8")) or {};
        out= {};

        KEY_MAP = {
            "oc_alignoa_meta_tables_meta_dump_zip": ("meta_tables", "meta_dump_zip"),
            "oc_alignoa_meta_tables_meta_ids_out": ("meta_tables", "meta_ids_out"),
            "oc_alignoa_meta_tables_all_rows": ("meta_tables", "all_rows"),
            "oc_alignoa_openalex_works_inp_dir": ("openalex_works", "inp_dir"),
            "oc_alignoa_openalex_works_out_dir": ("openalex_works", "out_dir"),
            "oc_alignoa_openalex_works_entity_type": ("openalex_works", "entity_type"),
            "oc_alignoa_openalex_sources_inp_dir": ("openalex_sources", "inp_dir"),
            "oc_alignoa_openalex_sources_out_dir": ("openalex_sources", "out_dir"),
            "oc_alignoa_openalex_sources_entity_type": ("openalex_sources", "entity_type"),
            "oc_alignoa_db_works_doi_inp_dir": ("db_works_doi", "inp_dir"),
            "oc_alignoa_db_works_doi_db_path": ("db_works_doi", "db_path"),
            "oc_alignoa_db_works_doi_id_type": ("db_works_doi", "id_type"),
            "oc_alignoa_db_works_doi_entity_type": ("db_works_doi", "entity_type"),
            "oc_alignoa_db_works_pmid_inp_dir": ("db_works_pmid", "inp_dir"),
            "oc_alignoa_db_works_pmid_db_path": ("db_works_pmid", "db_path"),
            "oc_alignoa_db_works_pmid_id_type": ("db_works_pmid", "id_type"),
            "oc_alignoa_db_works_pmid_entity_type": ("db_works_pmid", "entity_type"),
            "oc_alignoa_db_works_pmcid_inp_dir": ("db_works_pmcid", "inp_dir"),
            "oc_alignoa_db_works_pmcid_db_path": ("db_works_pmcid", "db_path"),
            "oc_alignoa_db_works_pmcid_id_type": ("db_works_pmcid", "id_type"),
            "oc_alignoa_db_works_pmcid_entity_type": ("db_works_pmcid", "entity_type"),
            "oc_alignoa_db_sources_issn_inp_dir": ("db_sources_issn", "inp_dir"),
            "oc_alignoa_db_sources_issn_db_path": ("db_sources_issn", "db_path"),
            "oc_alignoa_db_sources_issn_id_type": ("db_sources_issn", "id_type"),
            "oc_alignoa_db_sources_issn_entity_type": ("db_sources_issn", "entity_type"),
            "oc_alignoa_db_sources_wikidata_inp_dir": ("db_sources_wikidata", "inp_dir"),
            "oc_alignoa_db_sources_wikidata_db_path": ("db_sources_wikidata", "db_path"),
            "oc_alignoa_db_sources_wikidata_id_type": ("db_sources_wikidata", "id_type"),
            "oc_alignoa_db_sources_wikidata_entity_type": ("db_sources_wikidata", "entity_type"),
            "oc_alignoa_mapping_inp_dir": ("mapping", "inp_dir"),
            "oc_alignoa_mapping_db_path": ("mapping", "db_path"),
            "oc_alignoa_mapping_out_dir": ("mapping", "out_dir"),
            "oc_alignoa_mapping_multi_mapped_dir": ("mapping", "multi_mapped_dir"),
            "oc_alignoa_mapping_non_mapped_dir": ("mapping", "non_mapped_dir"),
            "oc_alignoa_mapping_type_field": ("mapping", "type_field"),
            "oc_alignoa_mapping_all_rows": ("mapping", "all_rows")
        }

        # application of mapped overrides
        for yaml_path, out_path in KEY_MAP.items():
            val = get_nested_yaml(cfg, yaml_path, default=None);
            if val is None:
                continue;
            set_nested(out, out_path, val);

        # write oc_alignoa_config.yaml
        YAML_OUT.parent.mkdir(parents=True, exist_ok=True);
        with YAML_OUT.open("w", encoding="utf-8") as f:
            config = yaml.YAML();
            config.dump(out, f);

        # TODO: discussing zipping ocmetacsv output, probably to be moved to the main workflow
        base = Path(__file__).resolve().parent;
        alignoa_dir = (base / oc_alignoa_patch_dir).resolve();
        csv_dir = (base / meta_base_output_dir / "ocmetacsv_output").resolve();
        # oc_alignoa runs from alignoa_dir and resolves this relative path from there, so the zip is written to the same place
        zip_path = (alignoa_dir / oc_alignoa_meta_tables_meta_dump_zip).resolve();

        csv_files = sorted(csv_dir.glob("*.csv"));
        if not csv_files:
            raise FileNotFoundError(f"no CSV files found in {csv_dir}");

        zip_path.parent.mkdir(parents=True, exist_ok=True);
        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED, allowZip64=True) as zf:
            for csv_path in csv_files:
                zf.write(csv_path, arcname=csv_path.name);

        print(f"zipped {len(csv_files)} CSV files into {zip_path}");

        # run the patch - check if main is called correctly here
        config_path = (Path(__file__).resolve().parent / oc_alignoa_config_dir).resolve()
        cmd = ["poetry", "run", "python", "-m", "oc_alignoa.main", "-c", str(config_path)];
        run(cmd, cwd=alignoa_dir);
        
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
        Patch_OC_Align_OA()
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
