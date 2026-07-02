#!/usr/bin/python3

import json
import argparse
import subprocess
import time
import os
import re
import statistics
from contextlib import contextmanager
from pathlib import Path
from datetime import datetime

# Import from start_server.py
from start_server import start_server, stop_server, send_config

CLIENT_BIN_PATH = str(Path(__file__).resolve().parent.parent) + "/src/Client/bin/Release/net9.0/Client"
CLIENT_DIR_PATH = str(Path(__file__).resolve().parent.parent) + "/src/Client"
SCRIPTS_PATH = str(Path(__file__).resolve().parent)
CONFIGS_PATH = SCRIPTS_PATH + "/configs"
TEMP_PATH = SCRIPTS_PATH + "/temp"
# Per-run benchmark configs live here, NOT in TEMP_PATH: stop_server()'s
# _temp_cleanup() wipes everything in the dir literally named "temp" on every
# stop, which would race with/delete a config written for the run about to start.
RUN_CONFIG_PATH = SCRIPTS_PATH + "/temp_exp_configs"
RESULTS_PATH = SCRIPTS_PATH + "/results"

MINERVA_CONFIG_FIELDS = {
    "Protocol": "Minerva",
    "IsolationLevel": "SER",
    "ReadStorage": "/mnt/data/minerva_data",
    "DatabaseToLoad": [],
    "SolverExact": None,
    "ReplicaPriority": None,
    "LocalEpochInterval": None,
    "CoordinatorGlobalEpochInterval": None,
    "SerReordering": False,
    "ReadOnlyAutoDetect": False,
    "FastPathCommit": False,
    "UseCRDT": False
}

# Minerva config fields sourced from the template's "MinervaConfig" section,
# with the default applied when the template omits the field. Any of these may
# also be declared as a list in the template to make it the variable field.
MINERVA_TEMPLATE_FIELDS = {
    "Protocol": "Minerva",
    "IsolationLevel": "SER",
    "SolverExact": False,
    "LocalEpochInterval": 5,
    "CoordinatorGlobalEpochInterval": 15,
    "SerReordering": False,
    "ReadOnlyAutoDetect": False,
    "FastPathCommit": False,
    "UseCRDT": False
}

BENCHMARK_CONFIG_FIELDS = {
    "benchmark_name": "Minerva_Benchmark",
    "benchmark_type": None,
    "duration": None,
    "clients": None,
    # target aggregate input throughput for open-loop / rate mode (txn/s).
    # 0 disables it; "clients" wins when both are set.
    "txn_s": 0,
    "pre_load_db": True,
    "servers": []
}

TPCC_CONFIG_FIELDS = {
    "NumWarehouse": None,
    "warmupInSeconds": 10
}

YCSB_CONFIG_FIELDS = {
    "YCSB_type": None,
    "contention_ratio": None,
    "transaction_size": None,
    "key_size": None,
    "value_size": None,
    "record_count": None,
    "keyfile": "ycsb_keys.bin"
}

# Define which fields can be variable in each config section
VARIABLE_FIELDS = {
    "benchmark": ["clients", "txn_s"],
    "ycsb": ["YCSB_type", "contention_ratio"],
    "tpcc": [],
    "minerva": list(MINERVA_TEMPLATE_FIELDS.keys()),
    "shared": ["servers"],  # Affects both configs
    "network": ["Latency"]  # Network latency settings: list of (delay_ms, jitter_ms) tuples
}

# Path to network simulation script
NETWORK_SIM_SCRIPT = SCRIPTS_PATH + "/network_sim.sh"


class ExpConfigGenerator:
    """Class to generate experiment configurations with variable field tracking."""
    
    def __init__(self, template: dict, ip_list: list):
        self.template = template
        self.ip_list = ip_list
        
        self._variable_field = None
        self._variable_values = None
        self._variable_category = None  # 'benchmark', 'minerva', or 'shared'

        # Constant network latency applied to every experiment (a single
        # [delay_ms, jitter_ms] pair). Distinct from a swept Latency, which is a
        # list of such pairs and becomes the variable field. Mutually exclusive.
        self.fixed_latency = None

        # Output: list of (exp_config, minerva_config) pairs
        self.config_pairs = []
    
    @property
    def variable_field(self):
        return self._variable_field
    
    @property
    def variable_values(self):
        return self._variable_values
    
    @property
    def variable_category(self):
        return self._variable_category
    
    def set_variable_field(self, field_name: str, values: list, category: str):
        """Set the variable field. Can only be set once."""
        if self._variable_field is not None:
            raise ValueError(f"Variable field already set to '{self._variable_field}', cannot set to '{field_name}'")
        self._variable_field = field_name
        self._variable_values = values
        self._variable_category = category
    
    def check_and_set_variable(self, config_section: dict, field_name: str, value, category: str):
        """
        Check if value is a list; if so, set it as the variable field.
        Assigns the value to config_section regardless.
        """
        if isinstance(value, list):
            self.set_variable_field(field_name, value, category)
        config_section[field_name] = value
        return value
    
    def _create_base_exp_config(self, num_servers: int) -> dict:
        """Create base experiment config for a given number of servers."""
        exp_config = {
            "BenchmarkConfig": BENCHMARK_CONFIG_FIELDS.copy(),
        }
        benchmark_template = self.template["BenchmarkConfig"]
        exp_config["BenchmarkConfig"]["servers"] = []
        exp_config["BenchmarkConfig"]["benchmark_type"] = benchmark_template["benchmark_type"]
        exp_config["BenchmarkConfig"]["duration"] = benchmark_template["duration"]
        # clients (closed-loop) and txn_s (open-loop rate) are alternatives; either
        # may be omitted in the template. "clients" wins when both are set.
        exp_config["BenchmarkConfig"]["clients"] = benchmark_template.get("clients", 0)
        exp_config["BenchmarkConfig"]["txn_s"] = benchmark_template.get("txn_s", 0)

        for i in range(num_servers):
            exp_config["BenchmarkConfig"]["servers"].append(f"{self.ip_list[i]}:5000")
        
        return exp_config
    
    def _create_base_minerva_config(self, num_servers: int) -> dict:
        """Create base Minerva config for a given number of servers."""
        minerva_config = MINERVA_CONFIG_FIELDS.copy()
        minerva_template = self.template["MinervaConfig"]

        # Pull every supported scalar field from the template, falling back to the
        # default when the template omits it (keeps older templates working).
        for field, default in MINERVA_TEMPLATE_FIELDS.items():
            minerva_config[field] = minerva_template.get(field, default)

        # ReplicaPriority is based on number of servers: [0], [0, 1], [0, 1, 2], etc.
        minerva_config["ReplicaPriority"] = list(range(num_servers))
        
        # DatabaseToLoad based on benchmark type
        benchmark_type = self.template["BenchmarkConfig"]["benchmark_type"]
        minerva_config["DatabaseToLoad"] = [benchmark_type]
        
        return minerva_config
    
    def _add_benchmark_specific_config(self, exp_config: dict):
        """Add TPCC or YCSB specific configuration."""
        benchmark_type = self.template["BenchmarkConfig"]["benchmark_type"]
        
        if benchmark_type == "TPCC":
            exp_config["TPCCConfig"] = TPCC_CONFIG_FIELDS.copy()
            tpcc_template = self.template["TPCCConfig"]
            exp_config["TPCCConfig"]["NumWarehouse"] = tpcc_template["NumWarehouse"]
            exp_config["TPCCConfig"]["warmupInSeconds"] = tpcc_template.get(
                "warmupInSeconds", TPCC_CONFIG_FIELDS["warmupInSeconds"])
            
        elif benchmark_type == "YCSB":
            exp_config["YCSBConfig"] = YCSB_CONFIG_FIELDS.copy()
            ycsb_exp = self.template["YCSBConfig"]
            ycsb_cfg = exp_config["YCSBConfig"]
            
            ycsb_cfg["YCSB_type"] = ycsb_exp["YCSB_type"]
            ycsb_cfg["contention_ratio"] = ycsb_exp["contention_ratio"]
            ycsb_cfg["transaction_size"] = ycsb_exp["transaction_size"]
            ycsb_cfg["key_size"] = ycsb_exp["key_size"]
            ycsb_cfg["value_size"] = ycsb_exp["value_size"]
            ycsb_cfg["record_count"] = ycsb_exp["record_count"]
        else:
            raise ValueError("Unsupported benchmark type")
    
    def _detect_variable_field(self, client_search: bool):
        """Detect which field is variable in the template.

        When client_search is True (probe/auto mode) the client count is found
        by binary search, so any clients/txn_s declared in the template is
        ignored and never treated as the variable field.
        """
        # A single [delay, jitter] Latency pair is a CONSTANT applied to every
        # experiment regardless of which field is swept, so capture it up front
        # (before the early returns below). A list of pairs is instead a swept
        # variable field, handled in the network branch at the end of the chain.
        latency = self.template.get("Latency")
        if (isinstance(latency, list) and len(latency) > 0
                and all(isinstance(v, (int, float)) for v in latency)):
            self.fixed_latency = latency

        # Check servers (shared)
        servers_config = self.template["BenchmarkConfig"]["servers"]
        if isinstance(servers_config, list):
            self.set_variable_field("servers", servers_config, "shared")
            return

        # Check benchmark fields (clients/txn_s are ignored in client-search mode)
        if not client_search:
            clients = self.template["BenchmarkConfig"].get("clients")
            if isinstance(clients, list):
                self.set_variable_field("clients", clients, "benchmark")
                return

            txn_s = self.template["BenchmarkConfig"].get("txn_s")
            if isinstance(txn_s, list):
                self.set_variable_field("txn_s", txn_s, "benchmark")
                return

        # Check YCSB fields
        if self.template["BenchmarkConfig"]["benchmark_type"] == "YCSB":
            ycsb = self.template["YCSBConfig"]
            if isinstance(ycsb["YCSB_type"], list):
                self.set_variable_field("YCSB_type", ycsb["YCSB_type"], "benchmark")
                return
            if isinstance(ycsb["contention_ratio"], list):
                self.set_variable_field("contention_ratio", ycsb["contention_ratio"], "benchmark")
                return
        
        # Check minerva fields (any supported scalar field may be declared as a list)
        minerva = self.template["MinervaConfig"]
        for field in MINERVA_TEMPLATE_FIELDS:
            if isinstance(minerva.get(field), list):
                self.set_variable_field(field, minerva[field], "minerva")
                return
        
        # Latency as a list of (delay_ms, jitter_ms) pairs (e.g. [[0, 0], [25, 5]])
        # is the swept variable field, like `clients: [1, 5, 25]`. The single-pair
        # constant form was already captured as self.fixed_latency at the top.
        if (isinstance(latency, list) and len(latency) > 0
                and not all(isinstance(v, (int, float)) for v in latency)):
            self.set_variable_field("Latency", latency, "network")
            return
    
    def _deep_copy(self, obj):
        """Create a deep copy of a dict."""
        return json.loads(json.dumps(obj))
    
    def _set_variable_value_in_config(self, exp_config: dict, minerva_config: dict, value):
        """Set the variable field value in the appropriate config."""
        if self._variable_field == "servers":
            # Rebuild server list for the specific count
            exp_config["BenchmarkConfig"]["servers"] = [f"{self.ip_list[i]}:5000" for i in range(value)]
            minerva_config["ReplicaPriority"] = list(range(value))
        elif self._variable_field == "clients":
            exp_config["BenchmarkConfig"]["clients"] = value
        elif self._variable_field == "txn_s":
            exp_config["BenchmarkConfig"]["txn_s"] = value
        elif self._variable_field == "YCSB_type":
            exp_config["YCSBConfig"]["YCSB_type"] = value
        elif self._variable_field == "contention_ratio":
            exp_config["YCSBConfig"]["contention_ratio"] = value
        elif self._variable_field in MINERVA_TEMPLATE_FIELDS:
            minerva_config[self._variable_field] = value
        elif self._variable_field == "Latency":
            # Latency doesn't modify configs - it's handled at experiment runtime
            pass
    
    def generate(self, client_search: bool = False):
        """
        Generate all config pairs based on variable fields.

        Returns list of (exp_config, minerva_config) tuples.
        Relationships:
        - Variable in benchmark (clients, YCSB_type, contention_ratio): 1 minerva → N exp configs
        - Variable in shared (servers): N minerva → N exp configs
        - Variable in minerva (SolverExact, etc.): N minerva → 1 exp config

        When client_search is True (probe/auto mode), clients/txn_s are ignored
        as variable fields since the client count is found by binary search.
        """
        self.config_pairs = []

        # Detect which field is variable
        self._detect_variable_field(client_search)
        
        # Get number of servers (use first value if variable, otherwise use the single value)
        servers_config = self.template["BenchmarkConfig"]["servers"]
        if isinstance(servers_config, list):
            num_servers = max(servers_config)  # Use max for base config
        else:
            num_servers = servers_config
        
        # Create base configs
        base_exp_config = self._create_base_exp_config(num_servers)
        self._add_benchmark_specific_config(base_exp_config)
        base_minerva_config = self._create_base_minerva_config(num_servers)
        
        # No variable field - single pair
        if self._variable_field is None:
            self.config_pairs.append((base_exp_config, base_minerva_config))
            return self.config_pairs
        
        # Generate pairs based on variable category
        if self._variable_category == "benchmark":
            # 1 minerva config → N exp configs
            for value in self._variable_values:
                exp_copy = self._deep_copy(base_exp_config)
                minerva_copy = self._deep_copy(base_minerva_config)
                self._set_variable_value_in_config(exp_copy, minerva_copy, value)
                self.config_pairs.append((exp_copy, minerva_copy))
                
        elif self._variable_category == "shared":
            # N minerva configs → N exp configs (servers variable)
            for value in self._variable_values:
                exp_copy = self._deep_copy(base_exp_config)
                minerva_copy = self._deep_copy(base_minerva_config)
                self._set_variable_value_in_config(exp_copy, minerva_copy, value)
                self.config_pairs.append((exp_copy, minerva_copy))
                
        elif self._variable_category == "minerva":
            # N minerva configs → 1 exp config
            for value in self._variable_values:
                exp_copy = self._deep_copy(base_exp_config)
                minerva_copy = self._deep_copy(base_minerva_config)
                self._set_variable_value_in_config(exp_copy, minerva_copy, value)
                self.config_pairs.append((exp_copy, minerva_copy))
                
        elif self._variable_category == "network":
            # N latency settings → N experiments (configs unchanged, latency applied at runtime)
            for value in self._variable_values:
                exp_copy = self._deep_copy(base_exp_config)
                minerva_copy = self._deep_copy(base_minerva_config)
                # No config changes needed - latency is applied at experiment runtime
                self.config_pairs.append((exp_copy, minerva_copy))
        
        return self.config_pairs


# client_search (probe/auto mode) finds the client count by binary search,
# ignoring any clients/txn_s declared in the template.
def generate_exp_config(template: dict, ip_list: list, client_search: bool = False):
    """
    Generate experiment and minerva config pairs.

    Returns:
        tuple: (config_pairs, variable_field, variable_values, fixed_latency)
        where config_pairs is a list of (exp_config, minerva_config) tuples and
        fixed_latency is a constant [delay_ms, jitter_ms] pair (or None) applied
        to every experiment.
    """
    generator = ExpConfigGenerator(template, ip_list)
    config_pairs = generator.generate(client_search)
    return (config_pairs, generator.variable_field, generator.variable_values,
            generator.fixed_latency)


def load_ip_list(ip_file: str) -> list:
    """Load IP addresses from a text file (one IP per line)."""
    with open(ip_file, 'r') as f:
        return [line.strip() for line in f if line.strip()]


def load_template(template_file: str) -> dict:
    """Load experiment template from JSON file."""
    with open(template_file, 'r') as f:
        return json.load(f)


class ExperimentRunner:
    """Class to run experiments based on generated configurations."""
    
    # Number of repetitions per experiment
    DEFAULT_REPETITIONS = 3
    PROBE_REPETITIONS = 1
    
    # Wait time after starting servers (seconds)
    SERVER_STARTUP_WAIT = 30
    
    def __init__(self, template_file: str, ip_file: str, probe_run: bool = False, single_run: bool = False):
        self.template_file = template_file
        self.ip_file = ip_file
        self.probe_run = probe_run
        self.single_run = single_run
        
        if single_run:
            self.repetitions = 1
        elif probe_run:
            self.repetitions = self.PROBE_REPETITIONS
        else:
            self.repetitions = self.DEFAULT_REPETITIONS
        
        # Load inputs
        self.template = load_template(template_file)
        self.ip_list = load_ip_list(ip_file)
        
        # Generate configs
        self.config_pairs, self.variable_field, self.variable_values, self.fixed_latency = generate_exp_config(
            self.template, self.ip_list, self.probe_run
        )
        
        # Create results directory with template name and timestamp
        template_name = Path(template_file).stem  # Get filename without extension
        self.timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.results_dir = f"{RESULTS_PATH}/{template_name}_{self.timestamp}"
        os.makedirs(self.results_dir, exist_ok=True)
        
        # Ensure temp directory exists
        os.makedirs(TEMP_PATH, exist_ok=True)
    
    def _write_minerva_config(self, minerva_config: dict):
        """Write minerva config to scripts/configs/minerva_config.json"""
        config_path = f"{CONFIGS_PATH}/minerva_config.json"
        with open(config_path, 'w') as f:
            json.dump(minerva_config, f, indent=4)
        print(f"  Written minerva config to {config_path}")
    
    def _write_exp_config(self, exp_config: dict, exp_name: str, directory: str = TEMP_PATH) -> str:
        """Write experiment config to `directory` atomically. Returns the path.

        Single-run probes (run_single_run/run_single_load) must pass a directory
        outside TEMP_PATH, since stop_server() wipes TEMP_PATH on every stop.

        The write is atomic (write a pid-unique temp file, fsync, then os.replace)
        so the client never reads a half-written or byte-interleaved config even
        if writes race (e.g. an overlapping/orphaned run reusing the same name).
        """
        os.makedirs(directory, exist_ok=True)
        config_path = f"{directory}/{exp_name}.json"
        tmp_path = f"{config_path}.{os.getpid()}.tmp"
        with open(tmp_path, 'w') as f:
            json.dump(exp_config, f, indent=4)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, config_path)  # atomic rename on POSIX
        print(f"  Written experiment config to {config_path}")
        return config_path
    
    def _stop_server(self, preserve_logs: bool = False):
        """Stop any running servers, optionally preserving logs."""
        print("  Stopping any existing servers...")
        # Delete logs unless preserve_logs is True or single_run mode is enabled
        delete_log = not (preserve_logs or self.single_run)
        try:
            stop_server(delete_log=delete_log)
            print(f"  Servers stopped successfully (logs {'preserved' if not delete_log else 'deleted'})")
        except Exception as e:
            print(f"  No servers to stop or already stopped: {e}")
    
    def _start_server(self, num_servers: int):
        """Start servers using start_server."""
        print(f"  Starting {num_servers} server(s)...")
        
        # Get the IPs needed for this experiment
        host_ips = self.ip_list[:num_servers]
        
        # Send config files to remote servers
        send_config(host_ips)
        
        # Start servers (1 server per host)
        start_server(1, host_ips)
        
        print(f"  Servers started. Waiting {self.SERVER_STARTUP_WAIT} seconds for initialization...")
        time.sleep(self.SERVER_STARTUP_WAIT)
        print("  Server startup wait complete")
    
    def _run_client(self, exp_config_path: str) -> str:
        """Run the client benchmark and return stdout output."""
        print(f"  Running client benchmark...")
        
        result = subprocess.run(
            [CLIENT_BIN_PATH, exp_config_path],
            capture_output=True,
            text=True,
            cwd=CLIENT_DIR_PATH
        )
        
        if result.returncode != 0:
            print(f"  Client error: {result.stderr}")
        
        return result.stdout
    
    def _save_result(self, output: str, exp_idx: int, rep_idx: int, var_value, result_file, elapsed_time: float):
        """Append experiment output to results file."""
        result_file.write(f"=== Repetition {rep_idx} ===\n")
        result_file.write(f"Time: {elapsed_time:.2f} seconds\n")
        result_file.write(output)
        result_file.write("\n")
        result_file.flush()
        print(f"  Results appended to file (took {elapsed_time:.2f}s)")
    
    def _get_result_filename(self, exp_idx: int, var_value) -> str:
        """Generate result filename for an experiment."""
        if var_value is not None:
            # For Latency, format as delay_jitter for filename
            if self.variable_field == "Latency" and isinstance(var_value, (list, tuple)):
                delay, jitter = var_value
                return f"exp_{exp_idx}_{self.variable_field}_{delay}ms_{jitter}ms.txt"
            return f"exp_{exp_idx}_{self.variable_field}_{var_value}.txt"
        else:
            return f"exp_{exp_idx}.txt"
    
    def _get_num_servers(self, exp_config: dict) -> int:
        """Get the number of servers from experiment config."""
        return len(exp_config["BenchmarkConfig"]["servers"])
    
    def _apply_latency(self, delay_ms: int, jitter_ms: int):
        """
        Apply network latency to all servers using network_sim.sh.
        
        Args:
            delay_ms: Network delay in milliseconds
            jitter_ms: Jitter in milliseconds
        """
        if delay_ms == 0 and jitter_ms == 0:
            print("  Skipping latency application (delay=0, jitter=0)")
            return
        
        print(f"  Applying network latency: {delay_ms}ms delay, {jitter_ms}ms jitter...")
        
        result = subprocess.run(
            [NETWORK_SIM_SCRIPT, "-f", self.ip_file, "-m", "add", 
             "-d", f"{delay_ms}ms", "-j", f"{jitter_ms}ms"],
            capture_output=True,
            text=True,
            cwd=SCRIPTS_PATH
        )
        
        if result.returncode != 0:
            print(f"  Warning: Failed to apply latency: {result.stderr}")
        else:
            print(f"  Network latency applied successfully")
    
    def _remove_latency(self):
        """Remove network latency from all servers using network_sim.sh."""
        print(f"  Removing network latency...")
        
        result = subprocess.run(
            [NETWORK_SIM_SCRIPT, "-f", self.ip_file, "-m", "del"],
            capture_output=True,
            text=True,
            cwd=SCRIPTS_PATH
        )
        
        if result.returncode != 0:
            print(f"  Warning: Failed to remove latency (may not have been set): {result.stderr}")
        else:
            print(f"  Network latency removed successfully")

    @contextmanager
    def _fixed_latency_scope(self):
        """Apply a constant Latency (single [delay, jitter] pair) for the whole run.

        The tc qdisc lives on the host NIC independent of DB-server restarts
        between repetitions, so the constant is applied once here and removed
        when the run finishes. No-op when Latency is swept per-experiment
        (self.fixed_latency is None) or the constant is (0, 0).
        """
        applied = False
        if self.fixed_latency is not None:
            delay_ms, jitter_ms = self.fixed_latency
            if delay_ms > 0 or jitter_ms > 0:
                self._apply_latency(delay_ms, jitter_ms)
                applied = True
        try:
            yield
        finally:
            if applied:
                self._remove_latency()

    def run_single_experiment(self, exp_idx: int, exp_config: dict, minerva_config: dict, var_value, skip_latency: bool = False):
        """
        Run a single experiment (one config pair) with repetitions.
        
        An experiment consists of:
        1. Write minerva config (once)
        2. Apply network latency if Latency is the variable field (unless skip_latency=True)
        3. For each repetition:
           a. Stop existing servers
           b. Write exp config (each time since stop_server cleans temp)
           c. Start servers
           d. Wait for startup
           e. Run client
           f. Stop servers
        4. Remove network latency if it was applied
        
        Args:
            skip_latency: If True, skip applying/removing latency (used when latency is
                          already applied externally, e.g., by AutoExperimentRunner)
        """
        num_servers = self._get_num_servers(exp_config)
        exp_name = f"exp_config_{exp_idx}"
        
        # Step 1: Write minerva config (only needs to be done once)
        self._write_minerva_config(minerva_config)
        
        # Step 2: Apply network latency if this is a Latency experiment (unless skipped)
        latency_applied = False
        if not skip_latency and self.variable_field == "Latency" and var_value is not None:
            delay_ms, jitter_ms = var_value
            if delay_ms > 0 or jitter_ms > 0:
                self._apply_latency(delay_ms, jitter_ms)
                latency_applied = True
        
        # Open result file for this experiment
        result_filename = self._get_result_filename(exp_idx, var_value)
        result_path = f"{self.results_dir}/{result_filename}"
        print(f"  Results will be saved to {result_path}")
        
        try:
            with open(result_path, 'w') as result_file:
                # Write experiment header
                result_file.write(f"Experiment {exp_idx}\n")
                if var_value is not None:
                    result_file.write(f"{self.variable_field} = {var_value}\n")
                if self.fixed_latency is not None:
                    result_file.write(f"Latency (constant) = {self.fixed_latency}\n")
                result_file.write(f"Repetitions: {self.repetitions}\n")
                result_file.write("=" * 60 + "\n\n")
                
                # Step 3: Run benchmark with repetitions (restart servers each time)
                for rep in range(self.repetitions):
                    rep_start_time = time.time()
                    print(f"  --- Repetition {rep + 1}/{self.repetitions} ---")
                    
                    # Stop any existing servers
                    self._stop_server()
                    
                    # Write exp config (must be after stop_server since it cleans temp dir)
                    exp_config_path = self._write_exp_config(exp_config, exp_name)
                    
                    # Start servers and wait
                    self._start_server(num_servers)
                    
                    # Run client
                    output = self._run_client(exp_config_path)
                    
                    rep_elapsed = time.time() - rep_start_time
                    self._save_result(output, exp_idx, rep + 1, var_value, result_file, rep_elapsed)
            
            # Final cleanup
            self._stop_server()
        finally:
            # Step 4: Always remove network latency if it was applied
            if latency_applied:
                self._remove_latency()
    
    @staticmethod
    def _trimmed_mean_throughput(samples: list, trim_frac: float = 0.10) -> float:
        """
        Trimmed mean of per-second throughput samples: drop the bottom `trim_frac`
        of samples (the warm-up/idle intervals where throughput is near zero) and
        average the rest. One-sided trim — only the low tail is removed.
        """
        if not samples:
            return 0.0
        ordered = sorted(samples)
        k = int(len(ordered) * trim_frac)  # number of lowest samples to drop
        kept = ordered[k:]
        return statistics.mean(kept) if kept else 0.0

    def _parse_single_result_file(self, result_path: str) -> list:
        """
        Parse a single result file and extract metrics from each repetition.

        Returns:
            list of dicts with 'median_latency', 'max_throughput', and
            'trimmed_mean_throughput' for each repetition
        """
        with open(result_path, 'r') as f:
            content = f.read()

        # Split by repetitions
        repetitions = re.split(r'=== Repetition \d+ ===', content)[1:]  # Skip header

        results = []
        for rep in repetitions:
            # Extract median latency from "Results for Type All" section
            # Look for the last "med: X.XX ms" which is in the "All" section
            med_matches = re.findall(r'med:\s*([\d.]+)\s*ms', rep)
            max_matches = re.findall(r'Max:\s*([\d.]+)\s*txs/sec', rep)
            # "Throughput over time (1s intervals): [s0, s1, ...]" per-second samples,
            # used for the trimmed-mean throughput.
            series_matches = re.findall(r'Throughput over time \(1s intervals\):\s*\[([\d,\s]*)\]', rep)

            if med_matches and max_matches:
                samples = []
                if series_matches:
                    samples = [int(x) for x in series_matches[-1].split(',') if x.strip()]
                # Use the last match (from "Results for Type All" section)
                results.append({
                    'median_latency': float(med_matches[-1]),
                    'max_throughput': float(max_matches[-1]),
                    'trimmed_mean_throughput': self._trimmed_mean_throughput(samples)
                })

        return results
    
    def _parse_overall_throughput(self, output: str) -> float:
        """
        Parse Overall Throughput from client output.
        
        Looks for: "Overall Throughput: X.XX txs/sec" in "Results for Type All" section.
        Returns the throughput value, or 0.0 if not found.
        """
        # Find the "Results for Type All" section and extract overall throughput
        match = re.search(r'Results for Type All:.*?Overall Throughput:\s*([\d.]+)\s*txs/sec', output, re.DOTALL)
        if match:
            return float(match.group(1))
        return 0.0

    def _parse_median_latency(self, output: str) -> float:
        """
        Parse median latency from client output.

        The last "med: X ms" in the output belongs to the "Results for Type All"
        section. Returns the value in ms, or 0.0 if not found.
        """
        med_matches = re.findall(r'med:\s*([\d.]+)\s*ms', output)
        if med_matches:
            return float(med_matches[-1])
        return 0.0

    def _parse_max_throughput(self, output: str) -> float:
        """Parse the peak 1s-interval throughput ("..., Max: M txs/sec").

        The last match belongs to the "Results for Type All" section.
        """
        max_matches = re.findall(r'Max:\s*([\d.]+)\s*txs/sec', output)
        if max_matches:
            return float(max_matches[-1])
        return 0.0

    def _parse_trimmed_mean_throughput(self, output: str) -> float:
        """Trimmed-mean throughput from the "Throughput over time (1s intervals)"
        series (drops the warm-up low tail). The last series is "Type All"."""
        series_matches = re.findall(r'Throughput over time \(1s intervals\):\s*\[([\d,\s]*)\]', output)
        if not series_matches:
            return 0.0
        samples = [int(x) for x in series_matches[-1].split(',') if x.strip()]
        return self._trimmed_mean_throughput(samples)

    def _probe_throughput(self, output: str) -> float:
        """Throughput metric the client-count probe maximizes. Overridable;
        defaults to Overall Throughput (auto2 overrides it to the trimmed mean)."""
        return self._parse_overall_throughput(output)

    def _parse_all_results(self) -> dict:
        """
        Parse all result files in the results directory.
        
        Returns:
            dict mapping variable values to list of (median_latency, max_throughput) tuples
        """
        all_results = {}
        
        for i, (exp_config, minerva_config) in enumerate(self.config_pairs):
            var_value = self.variable_values[i] if self.variable_values else None
            result_filename = self._get_result_filename(i, var_value)
            result_path = f"{self.results_dir}/{result_filename}"
            
            if os.path.exists(result_path):
                rep_results = self._parse_single_result_file(result_path)
                # Convert list to tuple for use as dict key (lists are unhashable)
                key = tuple(var_value) if isinstance(var_value, list) else (var_value if var_value is not None else i)
                all_results[key] = rep_results
        
        return all_results
    
    def generate_csv(self):
        """
        Generate CSV summary of all experiment results.
        
        CSV columns:
        - variable_field: The variable field value
        - avg_median_latency: Average of median latency across repetitions (ms)
        - avg_max_throughput: Average of max throughput across repetitions (txs/sec)
        - std_max_throughput: Standard deviation of max throughput across repetitions
        - avg_trimmed_mean_throughput: Average across repetitions of the per-run
          trimmed-mean throughput (per-second samples with the bottom 10% dropped)
        - std_trimmed_mean_throughput: Standard deviation of that trimmed mean
        """
        all_results = self._parse_all_results()
        
        csv_path = f"{self.results_dir}/summary.csv"
        
        with open(csv_path, 'w') as f:
            # Write header
            var_field_name = self.variable_field if self.variable_field else "experiment"
            f.write(f"{var_field_name},avg_median_latency_ms,avg_max_throughput_txs,std_max_throughput_txs,"
                    f"avg_trimmed_mean_throughput_txs,std_trimmed_mean_throughput_txs\n")
            
            # Sort keys - handle tuples (for Latency) and other types
            def sort_key(x):
                if x is None:
                    return (0, 0)  # None first
                if isinstance(x, tuple):
                    return (1, x)  # Tuples sorted by their values
                return (1, (x,))  # Wrap single values for consistent comparison
            
            # Write data rows
            for var_value in sorted(all_results.keys(), key=sort_key):
                rep_results = all_results[var_value]
                
                if not rep_results:
                    continue
                
                median_latencies = [r['median_latency'] for r in rep_results]
                max_throughputs = [r['max_throughput'] for r in rep_results]
                trimmed_throughputs = [r['trimmed_mean_throughput'] for r in rep_results]

                avg_med_latency = statistics.mean(median_latencies)
                avg_max_throughput = statistics.mean(max_throughputs)
                avg_trimmed_throughput = statistics.mean(trimmed_throughputs)

                # Standard deviation (use 0 if only one sample)
                if len(max_throughputs) > 1:
                    std_max_throughput = statistics.stdev(max_throughputs)
                    std_trimmed_throughput = statistics.stdev(trimmed_throughputs)
                else:
                    std_max_throughput = 0.0
                    std_trimmed_throughput = 0.0

                # Join tuple/list values (e.g. Latency (delay, jitter)) with '-' to avoid
                # the embedded comma splitting the CSV column.
                var_label = "-".join(str(v) for v in var_value) if isinstance(var_value, (tuple, list)) else var_value
                f.write(f"{var_label},{avg_med_latency:.2f},{avg_max_throughput:.2f},{std_max_throughput:.2f},"
                        f"{avg_trimmed_throughput:.2f},{std_trimmed_throughput:.2f}\n")
        
        print(f"CSV summary saved to: {csv_path}")
        return csv_path
    
    def run_single_run(self, exp_config: dict, minerva_config: dict, clients: int) -> str:
        """
        Run a single benchmark run (no repetitions, no file saving).
        Used for probe runs to find optimal client count.
        
        Returns:
            The client output string
        """
        num_servers = self._get_num_servers(exp_config)
        
        # Modify exp_config with the specific client count. Force txn_s to 0 so
        # the probe runs closed-loop on `clients`; the template's clients/txn_s
        # fields are not used in probe mode.
        exp_config_copy = json.loads(json.dumps(exp_config))
        exp_config_copy["BenchmarkConfig"]["clients"] = clients
        exp_config_copy["BenchmarkConfig"]["txn_s"] = 0
        
        # Write configs
        self._write_minerva_config(minerva_config)
        
        # Stop any existing servers
        self._stop_server()
        
        # Write exp config (outside TEMP_PATH so stop_server's cleanup can't wipe it)
        exp_config_path = self._write_exp_config(exp_config_copy, "probe_config", RUN_CONFIG_PATH)

        # Start servers and wait
        self._start_server(num_servers)

        # Run client
        output = self._run_client(exp_config_path)

        # Stop servers
        self._stop_server()

        return output

    def run_single_load(self, exp_config: dict, minerva_config: dict,
                        clients: int, txn_s: int, config_name: str = "auto2_config") -> str:
        """
        Run a single benchmark with an explicit load setting (no repetitions,
        no file saving). Used to sample a latency-throughput curve.

        Set clients>0, txn_s=0 for closed-loop; clients=0, txn_s>0 for open-loop
        (the client uses the open-loop rate when clients is 0).

        Returns:
            The client output string.
        """
        num_servers = self._get_num_servers(exp_config)

        exp_config_copy = json.loads(json.dumps(exp_config))
        exp_config_copy["BenchmarkConfig"]["clients"] = clients
        exp_config_copy["BenchmarkConfig"]["txn_s"] = txn_s

        self._write_minerva_config(minerva_config)
        self._stop_server()
        # Write outside TEMP_PATH so stop_server's _temp_cleanup can't wipe it.
        exp_config_path = self._write_exp_config(exp_config_copy, config_name, RUN_CONFIG_PATH)
        self._start_server(num_servers)
        output = self._run_client(exp_config_path)
        self._stop_server()

        return output

    # Binary-search bounds and stop conditions for the client-count probe.
    PROBE_MIN_CLIENTS = 1
    PROBE_MAX_CLIENTS = 3000
    PROBE_MAX_ITERATIONS = 10
    PROBE_CONVERGENCE_RATIO = 0.05  # 5% of the highest PASS throughput

    def run_probe_for_optimal_clients(self, exp_config: dict, minerva_config: dict):
        """
        Binary-search the client count that maximizes Overall Throughput.

        Searches client counts in [PROBE_MIN_CLIENTS, PROBE_MAX_CLIENTS]. Each
        probe is a single run. A probe PASSes when it still improves throughput
        over the current lower bracket (the system is still scaling) and FAILs
        otherwise (throughput has saturated). The bracket is [low, high] where:
          - low  = highest client count that still scaled throughput (PASS)
          - high = lowest client count that no longer improved it (FAIL)

        Stops when the throughput gap between the highest PASS and the lowest
        FAIL drops below PROBE_CONVERGENCE_RATIO of the highest PASS throughput,
        or after PROBE_MAX_ITERATIONS bisection steps.

        Returns:
            (best_clients, best_throughput): the probed client count with the
            highest Overall Throughput, and that throughput.
        """
        throughputs = {}  # client count -> Overall Throughput (txs/sec)

        def evaluate(clients):
            if clients in throughputs:
                return throughputs[clients]
            print(f"\n  --- Probe: {clients} clients ---")
            output = self.run_single_run(exp_config, minerva_config, clients)
            tput = self._probe_throughput(output)
            throughputs[clients] = tput
            print(f"  Throughput: {tput:.2f} txs/sec")
            return tput

        print(f"  Binary-search probe for optimal client count...")
        print(f"  Range: [{self.PROBE_MIN_CLIENTS}, {self.PROBE_MAX_CLIENTS}], "
              f"max {self.PROBE_MAX_ITERATIONS} iterations, "
              f"converge at {int(self.PROBE_CONVERGENCE_RATIO * 100)}% gap")

        # Seed the bracket with both ends of the search range.
        low, high = self.PROBE_MIN_CLIENTS, self.PROBE_MAX_CLIENTS
        low_tput = evaluate(low)    # PASS anchor: highest scaling client count
        high_tput = evaluate(high)  # FAIL anchor: lowest saturated client count

        iterations = 0
        while iterations < self.PROBE_MAX_ITERATIONS and high - low > 1:
            iterations += 1
            mid = (low + high) // 2
            mid_tput = evaluate(mid)

            # PASS: throughput still climbing -> peak is at/above mid.
            # FAIL: throughput no longer improving -> peak is below mid.
            if mid_tput >= low_tput:
                low, low_tput = mid, mid_tput
            else:
                high, high_tput = mid, mid_tput

            gap = abs(low_tput - high_tput)
            denom = low_tput if low_tput > 0 else 1.0
            ratio = gap / denom
            print(f"  Bracket: PASS={low} clients ({low_tput:.2f} txs/s), "
                  f"FAIL={high} clients ({high_tput:.2f} txs/s), gap={ratio * 100:.1f}%")

            if ratio < self.PROBE_CONVERGENCE_RATIO:
                print(f"  Converged: throughput gap {ratio * 100:.1f}% "
                      f"< {int(self.PROBE_CONVERGENCE_RATIO * 100)}%")
                break

        best_clients = max(throughputs, key=throughputs.get)
        best_tput = throughputs[best_clients]
        print(f"\n  Probe complete after {iterations} iteration(s). "
              f"Best: {best_clients} clients with {best_tput:.2f} txs/sec")
        return best_clients, best_tput
    
    def _write_probe_summary(self, probe_results: dict) -> str:
        """Write a CSV of the optimal client count / peak throughput per experiment."""
        var_field_name = self.variable_field if self.variable_field else "experiment"
        csv_path = f"{self.results_dir}/probe_summary.csv"
        with open(csv_path, 'w') as f:
            f.write(f"{var_field_name},optimal_clients,best_throughput_txs\n")
            for key, (clients, tput) in probe_results.items():
                f.write(f"{key},{clients},{tput:.2f}\n")
        print(f"Probe summary saved to: {csv_path}")
        return csv_path

    def run_probe(self):
        """Binary-search the optimal client count for each experiment config.

        Probe mode performs single runs only (no repetitions) and reports the
        optimal client count and peak throughput per experiment. The template's
        clients/txn_s fields are ignored — the client count is found by binary
        search.
        """
        print(f"{'=' * 60}")
        print(f"Probe Experiment Runner (binary search)")
        print(f"{'=' * 60}")
        print(f"Template: {self.template_file}")
        print(f"IP list: {self.ip_file} ({len(self.ip_list)} servers available)")
        print(f"Variable field: {self.variable_field}")
        print(f"Variable values: {self.variable_values}")
        print(f"Number of experiments: {len(self.config_pairs)}")
        print(f"Results directory: {self.results_dir}")
        print(f"{'=' * 60}")
        print()

        total_start_time = time.time()
        probe_results = {}  # key -> (optimal_clients, best_throughput)

        for i, (exp_config, minerva_config) in enumerate(self.config_pairs):
            var_value = self.variable_values[i] if self.variable_values else None

            print(f"{'=' * 60}")
            print(f"Experiment {i + 1}/{len(self.config_pairs)}")
            if var_value is not None:
                print(f"{self.variable_field} = {var_value}")
            print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'=' * 60}")

            # Apply network latency before probing if Latency is the variable field
            latency_applied = False
            if self.variable_field == "Latency" and var_value is not None:
                delay_ms, jitter_ms = var_value
                if delay_ms > 0 or jitter_ms > 0:
                    self._apply_latency(delay_ms, jitter_ms)
                    latency_applied = True

            try:
                best_clients, best_tput = self.run_probe_for_optimal_clients(exp_config, minerva_config)
                # Convert list to tuple for use as dict key (lists are unhashable)
                key = tuple(var_value) if isinstance(var_value, list) else (var_value if var_value is not None else i)
                probe_results[key] = (best_clients, best_tput)
            finally:
                if latency_applied:
                    self._remove_latency()

        self._stop_server()

        total_elapsed = time.time() - total_start_time
        print(f"{'=' * 60}")
        print(f"Probe complete!")
        print(f"Total time: {total_elapsed:.2f} seconds ({total_elapsed / 60:.2f} minutes)")

        print(f"\nOptimal clients per experiment:")
        for key, (clients, tput) in probe_results.items():
            print(f"  {self.variable_field}={key}: {clients} clients ({tput:.2f} txs/sec)")

        self._write_probe_summary(probe_results)
        print(f"{'=' * 60}")
        return probe_results

    def run(self):
        """Run all experiments."""
        if self.probe_run:
            return self.run_probe()

        print(f"{'=' * 60}")
        print(f"Experiment Runner")
        print(f"{'=' * 60}")
        print(f"Template: {self.template_file}")
        print(f"IP list: {self.ip_file} ({len(self.ip_list)} servers available)")
        print(f"Probe run: {self.probe_run}")
        print(f"Variable field: {self.variable_field}")
        print(f"Variable values: {self.variable_values}")
        print(f"Number of experiments: {len(self.config_pairs)}")
        print(f"Repetitions per experiment: {self.repetitions}")
        print(f"Results directory: {self.results_dir}")
        print(f"{'=' * 60}")
        print()
        
        total_start_time = time.time()
        
        for i, (exp_config, minerva_config) in enumerate(self.config_pairs):
            var_value = self.variable_values[i] if self.variable_values else None
            
            exp_start_time = time.time()
            print(f"{'=' * 60}")
            print(f"Experiment {i + 1}/{len(self.config_pairs)}")
            if var_value is not None:
                print(f"{self.variable_field} = {var_value}")
            print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'=' * 60}")
            
            self.run_single_experiment(i, exp_config, minerva_config, var_value)
            
            exp_elapsed = time.time() - exp_start_time
            print(f"Experiment {i + 1} completed in {exp_elapsed:.2f} seconds")
            print()
        
        total_elapsed = time.time() - total_start_time
        print(f"{'=' * 60}")
        print(f"All experiments completed!")
        print(f"Total time: {total_elapsed:.2f} seconds ({total_elapsed/60:.2f} minutes)")
        print(f"Results saved to: {self.results_dir}")
        
        # Generate CSV summary
        self.generate_csv()
        
        print(f"{'=' * 60}")


class AutoExperimentRunner(ExperimentRunner):
    """
    Auto mode experiment runner.
    
    For each variable field experiment:
    1. Run a probe to find optimal client count (single run per client value)
    2. Run the actual experiment with optimal client count for 5 repetitions
    """
    
    def __init__(self, template_file: str, ip_file: str):
        # Initialize without probe_run or single_run
        self.template_file = template_file
        self.ip_file = ip_file
        self.probe_run = False
        self.single_run = False
        self.repetitions = self.DEFAULT_REPETITIONS
        
        # Load inputs
        self.template = load_template(template_file)
        self.ip_list = load_ip_list(ip_file)
        
        # Generate configs (client_search: clients/txn_s come from binary search,
        # not the template; any other variable field still drives the experiments)
        self.config_pairs, self.variable_field, self.variable_values, self.fixed_latency = generate_exp_config(
            self.template, self.ip_list, client_search=True
        )
        
        # Create results directory with template name and timestamp
        template_name = Path(template_file).stem  # Get filename without extension
        self.timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.results_dir = f"{RESULTS_PATH}/{template_name}_{self.timestamp}"
        os.makedirs(self.results_dir, exist_ok=True)
        
        # Ensure temp directory exists
        os.makedirs(TEMP_PATH, exist_ok=True)
        
        # Store optimal clients for each experiment
        self.optimal_clients = {}
    
    def run(self):
        """Run all experiments in auto mode."""
        print(f"{'=' * 60}")
        print(f"Auto Experiment Runner")
        print(f"{'=' * 60}")
        print(f"Template: {self.template_file}")
        print(f"IP list: {self.ip_file} ({len(self.ip_list)} servers available)")
        print(f"Mode: AUTO (probe + 5 repetitions)")
        print(f"Variable field: {self.variable_field}")
        print(f"Variable values: {self.variable_values}")
        print(f"Number of experiments: {len(self.config_pairs)}")
        print(f"Results directory: {self.results_dir}")
        print(f"{'=' * 60}")
        print()
        
        total_start_time = time.time()
        
        for i, (exp_config, minerva_config) in enumerate(self.config_pairs):
            var_value = self.variable_values[i] if self.variable_values else None
            
            exp_start_time = time.time()
            print(f"{'=' * 60}")
            print(f"Experiment {i + 1}/{len(self.config_pairs)}")
            if var_value is not None:
                print(f"{self.variable_field} = {var_value}")
            print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'=' * 60}")
            
            # Apply network latency before probe if this is a Latency experiment
            latency_applied = False
            if self.variable_field == "Latency" and var_value is not None:
                delay_ms, jitter_ms = var_value
                if delay_ms > 0 or jitter_ms > 0:
                    self._apply_latency(delay_ms, jitter_ms)
                    latency_applied = True
            
            try:
                # Step 1: Binary-search probe to find optimal client count
                optimal_clients, _ = self.run_probe_for_optimal_clients(exp_config, minerva_config)
                # Convert list to tuple for use as dict key (lists are unhashable)
                key = tuple(var_value) if isinstance(var_value, list) else (var_value if var_value is not None else i)
                self.optimal_clients[key] = optimal_clients

                # Step 2: Update exp_config with optimal client count. Force txn_s
                # to 0 so the reps run closed-loop on the probed client count.
                exp_config_with_optimal = json.loads(json.dumps(exp_config))
                exp_config_with_optimal["BenchmarkConfig"]["clients"] = optimal_clients
                exp_config_with_optimal["BenchmarkConfig"]["txn_s"] = 0
                
                print(f"\n  Running experiment with optimal {optimal_clients} clients...")
                
                # Step 3: Run actual experiment with 5 repetitions
                # Skip latency handling since we already applied it for the probe
                self.run_single_experiment(i, exp_config_with_optimal, minerva_config, var_value, skip_latency=True)
            finally:
                # Always remove latency after the experiment
                if latency_applied:
                    self._remove_latency()
            
            exp_elapsed = time.time() - exp_start_time
            print(f"Experiment {i + 1} completed in {exp_elapsed:.2f} seconds")
            print()
        
        total_elapsed = time.time() - total_start_time
        print(f"{'=' * 60}")
        print(f"All experiments completed!")
        print(f"Total time: {total_elapsed:.2f} seconds ({total_elapsed/60:.2f} minutes)")
        print(f"Results saved to: {self.results_dir}")
        
        # Print optimal clients summary
        print(f"\nOptimal clients per experiment:")
        for var_val, clients in self.optimal_clients.items():
            print(f"  {self.variable_field}={var_val}: {clients} clients")
        
        # Generate CSV summary
        self.generate_csv()
        
        print(f"{'=' * 60}")


class Auto2ExperimentRunner(ExperimentRunner):
    """
    Auto2 mode: sample a throughput vs median-latency curve by scaling the number
    of closed-loop clients around the saturation point.

    For each variable-field experiment:
    1. Find the saturated client count with the client-count probe
       (run_probe_for_optimal_clients): a binary search over the number of
       closed-loop clients that returns the count at which throughput saturates.
    2. Build closed-loop sample points (all set via `clients`) relative to that
       saturation count:
         - NUM_BEFORE_PEAK_POINTS evenly-spaced client counts in (0, saturation)
           (below capacity, low latency);
         - peak: the saturation client count itself;
         - the AFTER_PEAK_MULTIPLIERS counts (+33%/+66%/+100% past saturation).
           Past saturation throughput plateaus while in-flight work grows, so
           median latency climbs.
       The recorded throughput is the achieved (result) throughput.
    3. Run each sample point (including peak) `repetitions` times and write a CSV
       of achieved throughput vs median latency.

    The template's clients/txn_s fields are ignored; the load is set here.
    """

    # Client-count sample points relative to the saturated client count.
    NUM_BEFORE_PEAK_POINTS = 3                  # evenly-spaced client counts in (0, saturation)
    AFTER_PEAK_MULTIPLIERS = (1.2, 1.4, 1.6)  # +20%/+40%/+60% past saturation (latency climbs)

    # Looser saturation probe than the base class: auto2 only needs a ballpark
    # saturation point to place sample points, so trade accuracy for fewer runs.
    PROBE_CONVERGENCE_RATIO = 0.15  # converge at a 15% throughput gap (vs 5%)
    PROBE_MAX_ITERATIONS = 6        # fewer binary-search steps (vs 10)

    def __init__(self, template_file: str, ip_file: str):
        self.template_file = template_file
        self.ip_file = ip_file
        self.probe_run = False
        self.single_run = False
        self.repetitions = self.DEFAULT_REPETITIONS

        self.template = load_template(template_file)
        self.ip_list = load_ip_list(ip_file)

        # client_search: clients/txn_s come from the peak-throughput probe, not
        # the template; any other variable field still drives the experiments.
        self.config_pairs, self.variable_field, self.variable_values, self.fixed_latency = generate_exp_config(
            self.template, self.ip_list, client_search=True
        )

        template_name = Path(template_file).stem
        self.timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.results_dir = f"{RESULTS_PATH}/{template_name}_{self.timestamp}"
        os.makedirs(self.results_dir, exist_ok=True)
        os.makedirs(TEMP_PATH, exist_ok=True)

    def _build_sample_points(self, sat_clients: int):
        """Build the closed-loop (label, clients) sample points.

        NUM_BEFORE_PEAK_POINTS evenly-spaced client counts in (0, saturation),
        then the saturation count itself, then the AFTER_PEAK_MULTIPLIERS counts
        past saturation (where latency climbs). e.g. with 3 before-points and a
        saturation of N: N/4, 2N/4, 3N/4, N, 1.33N, 1.66N, 2N. Counts are clamped
        to >= 1.
        """
        n = self.NUM_BEFORE_PEAK_POINTS
        points = [(f"before-{i}", max(1, round(sat_clients * i / (n + 1)))) for i in range(1, n + 1)]
        points.append(("peak", sat_clients))
        points += [(f"after-{j}", max(1, round(mult * sat_clients)))
                   for j, mult in enumerate(self.AFTER_PEAK_MULTIPLIERS, start=1)]
        return points

    def _probe_throughput(self, output: str) -> float:
        """auto2 places sample points around the steady-state peak, so the
        client-count probe maximizes trimmed-mean (not Overall) throughput."""
        return self._parse_trimmed_mean_throughput(output)

    def _save_raw_outputs(self, raw_path: str, label: str, clients: int, outputs: list):
        """Persist each rep's raw client stdout so the curve can be reparsed.

        Uses the "=== Repetition N ===" layout that _parse_single_result_file reads.
        """
        os.makedirs(os.path.dirname(raw_path), exist_ok=True)
        with open(raw_path, 'w') as f:
            f.write(f"Sample point {label} ({clients} clients)\n")
            f.write(f"Repetitions: {len(outputs)}\n")
            f.write("=" * 60 + "\n\n")
            for k, out in enumerate(outputs, start=1):
                f.write(f"=== Repetition {k} ===\n")
                f.write(out)
                f.write("\n")
        print(f"  Raw output saved to {raw_path}")

    def _sample_point(self, exp_config, minerva_config, label, clients, raw_path=None):
        """Run one closed-loop sample point `repetitions` times; averaged metrics.

        Records trimmed-mean and max throughput plus median latency per rep, and
        retains the raw client output at raw_path so the curve can be reparsed.
        """
        print(f"\n  === Sample point '{label}' "
              f"({clients} clients), {self.repetitions} reps ===")
        outputs, med_lats, maxes, trimmeds = [], [], [], []
        for rep in range(self.repetitions):
            print(f"  --- {label} repetition {rep + 1}/{self.repetitions} ---")
            output = self.run_single_load(exp_config, minerva_config, clients, 0,
                                          f"auto2_{label}")
            outputs.append(output)
            med = self._parse_median_latency(output)
            mx = self._parse_max_throughput(output)
            tm = self._parse_trimmed_mean_throughput(output)
            print(f"  Trimmed-mean: {tm:.2f} txs/sec, max: {mx:.2f} txs/sec, "
                  f"median latency: {med:.2f} ms")
            med_lats.append(med)
            maxes.append(mx)
            trimmeds.append(tm)

        if raw_path:
            self._save_raw_outputs(raw_path, label, clients, outputs)

        def _avg(x):
            return statistics.mean(x) if x else 0.0

        def _std(x):
            return statistics.stdev(x) if len(x) > 1 else 0.0

        return {
            "label": label, "clients": clients,
            "avg_median_latency": _avg(med_lats),
            "avg_max_throughput": _avg(maxes), "std_max_throughput": _std(maxes),
            "avg_trimmed_mean_throughput": _avg(trimmeds),
            "std_trimmed_mean_throughput": _std(trimmeds),
        }

    def _curve_csv_filename(self, exp_idx: int, var_value) -> str:
        """Self-describing CSV name for one variable config's curve."""
        if var_value is None:
            return f"curve_exp_{exp_idx}.csv"
        if self.variable_field == "Latency" and isinstance(var_value, (list, tuple)):
            delay, jitter = var_value
            return f"curve_exp_{exp_idx}_{self.variable_field}_{delay}ms_{jitter}ms.csv"
        return f"curve_exp_{exp_idx}_{self.variable_field}_{var_value}.csv"

    def _write_curve_csv(self, exp_idx: int, var_value, samples: list) -> str:
        """Write the throughput vs median-latency curve for one variable config.

        Each variable experiment config gets its own CSV holding the full curve
        (one row per sample point), since the curve is a line, not a point.
        """
        csv_path = f"{self.results_dir}/{self._curve_csv_filename(exp_idx, var_value)}"
        with open(csv_path, 'w') as f:
            # clients = probing parameter; throughput columns match the
            # peak-throughput summary CSV (max + trimmed-mean, with their std).
            f.write("sample_point,clients,avg_median_latency_ms,"
                    "avg_max_throughput_txs,std_max_throughput_txs,"
                    "avg_trimmed_mean_throughput_txs,std_trimmed_mean_throughput_txs\n")
            for s in samples:
                f.write(f"{s['label']},{s['clients']},{s['avg_median_latency']:.2f},"
                        f"{s['avg_max_throughput']:.2f},{s['std_max_throughput']:.2f},"
                        f"{s['avg_trimmed_mean_throughput']:.2f},"
                        f"{s['std_trimmed_mean_throughput']:.2f}\n")
        print(f"  Curve CSV saved to: {csv_path}")
        return csv_path

    def run(self):
        """Run all experiments in auto2 mode."""
        print(f"{'=' * 60}")
        print(f"Auto2 Experiment Runner (throughput vs latency curve)")
        print(f"{'=' * 60}")
        print(f"Template: {self.template_file}")
        print(f"IP list: {self.ip_file} ({len(self.ip_list)} servers available)")
        print(f"Variable field: {self.variable_field}")
        print(f"Variable values: {self.variable_values}")
        print(f"Number of experiments: {len(self.config_pairs)}")
        print(f"Repetitions per sample point: {self.repetitions}")
        print(f"Results directory: {self.results_dir}")
        print(f"{'=' * 60}")
        print()

        total_start_time = time.time()

        for i, (exp_config, minerva_config) in enumerate(self.config_pairs):
            var_value = self.variable_values[i] if self.variable_values else None

            exp_start_time = time.time()
            print(f"{'=' * 60}")
            print(f"Experiment {i + 1}/{len(self.config_pairs)}")
            if var_value is not None:
                print(f"{self.variable_field} = {var_value}")
            print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'=' * 60}")

            # Apply network latency if Latency is the variable field
            latency_applied = False
            if self.variable_field == "Latency" and var_value is not None:
                delay_ms, jitter_ms = var_value
                if delay_ms > 0 or jitter_ms > 0:
                    self._apply_latency(delay_ms, jitter_ms)
                    latency_applied = True

            try:
                # Step 1: Find the saturated client count with the client-count probe
                sat_clients, peak_tput = self.run_probe_for_optimal_clients(exp_config, minerva_config)

                # Step 2: Build closed-loop sample points relative to saturation
                sample_points = self._build_sample_points(sat_clients)
                print(f"\n  Saturated at {sat_clients} clients "
                      f"(peak throughput {peak_tput:.2f} txs/sec)")
                print(f"  Sample points (clients): {sample_points}")

                # Step 3: Measure each sample point with repetitions, retaining
                # each rep's raw client output under results_dir/raw/.
                raw_stem = self._curve_csv_filename(i, var_value)[:-4]  # strip ".csv"
                samples = [
                    self._sample_point(exp_config, minerva_config, label, clients,
                                       raw_path=f"{self.results_dir}/raw/{raw_stem}__{label}.txt")
                    for label, clients in sample_points
                ]

                # Write the curve CSV for this experiment
                self._write_curve_csv(i, var_value, samples)
            finally:
                if latency_applied:
                    self._remove_latency()

            exp_elapsed = time.time() - exp_start_time
            print(f"Experiment {i + 1} completed in {exp_elapsed:.2f} seconds")
            print()

        total_elapsed = time.time() - total_start_time
        print(f"{'=' * 60}")
        print(f"All experiments completed!")
        print(f"Total time: {total_elapsed:.2f} seconds ({total_elapsed / 60:.2f} minutes)")
        print(f"Results saved to: {self.results_dir}")
        print(f"{'=' * 60}")


def run_exp(template_file: str, ip_file: str, probe_run: bool = False, single_run: bool = False, auto_mode: bool = False, auto2_mode: bool = False):
    """
    Main entry point to run experiments.

    Args:
        template_file: Path to the experiment template JSON file
        ip_file: Path to the IP list text file (one IP per line)
        probe_run: If True, binary-search the client count for peak throughput
        single_run: If True, run only 1 repetition per experiment
        auto_mode: If True, run auto mode (probe + optimal client experiments)
        auto2_mode: If True, run auto2 mode (client-scaling throughput/latency curve around saturation)
    """
    if auto2_mode:
        runner = Auto2ExperimentRunner(template_file, ip_file)
    elif auto_mode:
        runner = AutoExperimentRunner(template_file, ip_file)
    else:
        runner = ExperimentRunner(template_file, ip_file, probe_run, single_run)
    # A constant Latency (single [delay, jitter] pair) is applied once around the
    # whole run; a swept Latency is applied per-experiment inside the run loops.
    with runner._fixed_latency_scope():
        runner.run()
    return runner


def main():
    parser = argparse.ArgumentParser(
        description="Run Minerva benchmark experiments",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s example_exp_config.json ips.txt            # default: 5 reps per data point
  %(prog)s example_exp_config.json ips.txt --single   # quick 1-rep check
  %(prog)s example_exp_config.json ips.txt --probe    # binary-search clients for peak throughput
  %(prog)s example_exp_config.json ips.txt --auto     # binary-search best clients, then 5 reps
  %(prog)s example_exp_config.json ips.txt --auto2    # find saturated clients, sample a client-scaling throughput/latency curve

example_exp_config.json is a documented template: copy it and strip the // comments
(run_exp.py loads strict JSON) before pointing this script at the copy.
        """
    )
    parser.add_argument(
        "template",
        help="Path to the experiment template JSON file"
    )
    parser.add_argument(
        "ip_list",
        help="Path to the IP list text file (one IP per line)"
    )
    parser.add_argument(
        "--probe", "-p",
        action="store_true",
        default=False,
        help="Binary-search the client count for peak throughput (default: False)"
    )
    parser.add_argument(
        "--single", "-s",
        action="store_true",
        default=False,
        help="Run only 1 repetition per experiment (default: False, runs 5 repetitions)"
    )
    parser.add_argument(
        "--auto", "-a",
        action="store_true",
        default=False,
        help="Auto mode: probe for optimal clients, then run 5 repetitions (default: False)"
    )
    parser.add_argument(
        "--auto2",
        action="store_true",
        default=False,
        help="Auto2 mode: find the saturated client count and sample a throughput/latency curve by scaling clients (default: False)"
    )

    args = parser.parse_args()

    # Validate mutually exclusive options
    selected_modes = sum([args.auto, args.auto2, args.probe, args.single])
    if (args.auto or args.auto2) and selected_modes > 1:
        parser.error("--auto / --auto2 cannot be combined with other modes")

    run_exp(args.template, args.ip_list, args.probe, args.single, args.auto, args.auto2)


if __name__ == "__main__":
    main()