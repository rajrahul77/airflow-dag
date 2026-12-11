#!/usr/bin/env python3
"""
dagctl - one helper for everything in this project. Works on Windows, macOS and Linux.

    python dagctl.py setup               first run: create .env, build, start Airflow, wait for the UI
    python dagctl.py new my_pipeline     create pipelines/my_pipeline.conf from a starter (-t etl, -f yaml|json)
    python dagctl.py validate [FILE]     check configs (all of them, or one file)
    python dagctl.py run DAG_ID          run a DAG once, right now, and print the task logs
    python dagctl.py show [DAG_ID]       print the task graph Airflow will see
    python dagctl.py types               list task types and the keys each one needs

    python dagctl.py package             make a clean ZIP of this project (for sharing / deploying)

    python dagctl.py up | down | restart | status | logs [service] | shell | test | reset

Run `python dagctl.py <command> --help` for options.
"""

from __future__ import annotations

import argparse
import os
import platform
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
INCLUDE = ROOT / "include"
CONTAINER = "airflow-scheduler"
CONTAINER_ROOT = "/opt/airflow"

# Commands handled by dag_factory.cli. They run on this machine when the config libraries are
# installed (pip install -r requirements-dev.txt), otherwise inside the running Airflow container.
FACTORY_COMMANDS = {"new", "validate", "types", "render", "show"}


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #


def say(msg: str = "") -> None:
    print(msg, flush=True)


def fail(msg: str, hint: str | None = None) -> int:
    print(f"\nError: {msg}", file=sys.stderr)
    if hint:
        print(f"  -> {hint}", file=sys.stderr)
    return 1


def read_env_file() -> dict:
    values = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def ui_port() -> str:
    return os.environ.get("AIRFLOW_PORT") or read_env_file().get("AIRFLOW_PORT") or "8080"


def ui_login() -> tuple:
    env = read_env_file()
    return env.get("_AIRFLOW_WWW_USER_USERNAME", "airflow"), env.get("_AIRFLOW_WWW_USER_PASSWORD", "airflow")


def compose_cmd() -> list | None:
    if shutil.which("docker"):
        probe = subprocess.run(["docker", "compose", "version"], capture_output=True, text=True)
        if probe.returncode == 0:
            return ["docker", "compose"]
    if shutil.which("docker-compose"):
        return ["docker-compose"]
    return None


def need_docker() -> list | None:
    compose = compose_cmd()
    if compose is None:
        fail("Docker is not installed (or `docker compose` is missing).",
             "Install Docker Desktop: https://www.docker.com/products/docker-desktop/")
        return None
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        fail("Docker is installed but not running.", "Start Docker Desktop, wait until it says 'running', then try again.")
        return None
    return compose


def compose(*args: str, check: bool = False, capture: bool = False) -> subprocess.CompletedProcess:
    base = compose_cmd() or ["docker", "compose"]
    return subprocess.run([*base, *args], cwd=ROOT, check=check, capture_output=capture, text=True)


def container_running() -> bool:
    result = compose("ps", "--status", "running", "--services", capture=True)
    return result.returncode == 0 and CONTAINER in result.stdout.split()


def local_factory_available(command: str) -> bool:
    try:
        import pyhocon  # noqa: F401
        import yaml  # noqa: F401
    except ImportError:
        return False
    if command == "show":
        try:
            import airflow  # noqa: F401
        except ImportError:
            return False
    return True


def to_container_path(arg: str) -> str:
    """Map a path on this machine to the same file inside the container (the project is bind-mounted)."""
    path = Path(arg)
    if not path.exists():
        return arg
    try:
        rel = path.resolve().relative_to(ROOT)
    except ValueError:
        return arg
    return f"{CONTAINER_ROOT}/{rel.as_posix()}"


def ui_healthy(timeout: float = 3) -> bool:
    try:
        with urllib.request.urlopen(f"http://localhost:{ui_port()}/api/v2/monitor/health", timeout=timeout) as resp:
            return resp.status == 200
    except Exception:  # noqa: BLE001
        return False


def wait_for_ui(max_seconds: int = 420) -> bool:
    say(f"Waiting for Airflow at http://localhost:{ui_port()} (first start takes 1-3 minutes) ")
    start = time.time()
    while time.time() - start < max_seconds:
        if ui_healthy():
            say(" ready.")
            return True
        init = compose("ps", "-a", "--format", "{{.Service}} {{.State}} {{.ExitCode}}", capture=True).stdout
        for line in init.splitlines():
            parts = line.split()
            if len(parts) >= 3 and parts[0] == "airflow-init" and parts[1] == "exited" and parts[2] != "0":
                say("")
                fail("airflow-init failed.", "See why with:  python dagctl.py logs airflow-init")
                return False
        print(".", end="", flush=True)
        time.sleep(5)
    say("")
    return False


def print_ready() -> None:
    user, password = ui_login()
    say("")
    say("Airflow is running.")
    say(f"  UI:     http://localhost:{ui_port()}")
    say(f"  Login:  {user} / {password}")
    say("")
    say("Next:")
    say("  python dagctl.py new my_pipeline     create your first pipeline")
    say("  python dagctl.py validate            check every config")
    say("  python dagctl.py run hello_world     run a DAG once and see its logs")


# --------------------------------------------------------------------------- #
# Docker commands
# --------------------------------------------------------------------------- #


def ensure_env_file() -> None:
    env_file, example = ROOT / ".env", ROOT / ".env.example"
    if env_file.exists() or not example.exists():
        return
    text = example.read_text(encoding="utf-8")
    if platform.system() == "Linux" and hasattr(os, "getuid") and os.getuid() != 0:  # root keeps the image default
        # Files Airflow writes into logs/ then belong to you, not to a uid that doesn't exist on your machine.
        text = text.replace("AIRFLOW_UID=50000", f"AIRFLOW_UID={os.getuid()}")
    env_file.write_text(text, encoding="utf-8")
    say("Created .env from .env.example")


def cmd_setup(args) -> int:
    if need_docker() is None:
        return 1
    ensure_env_file()
    for folder in ("logs", "plugins", "config"):
        (ROOT / folder).mkdir(exist_ok=True)
    say("Building the image. The first build downloads ~1 GB and can take a few minutes.\n")
    if compose("build").returncode != 0:
        return fail("The Airflow image could not be built (see the messages above).",
                    "Usually no internet access from Docker. Behind a proxy: set it in Docker Desktop -> Settings -> "
                    "Resources -> Proxies.\n     If only raw.githubusercontent.com is blocked:  "
                    "docker compose build --build-arg AIRFLOW_CONSTRAINTS=   then run setup again.")
    say("\nStarting Airflow...\n")
    if compose("up", "-d").returncode != 0:
        return fail("docker compose could not start the services.",
                    f"Is port {ui_port()} already in use? Set AIRFLOW_PORT=8081 in .env and run setup again.")
    if not wait_for_ui():
        return fail("Airflow did not become healthy in time.", "Check:  python dagctl.py status   and   python dagctl.py logs")
    print_ready()
    return 0


def cmd_up(args) -> int:
    if need_docker() is None:
        return 1
    ensure_env_file()
    if compose("up", "-d").returncode != 0:
        return 1
    if wait_for_ui():
        print_ready()
        return 0
    return fail("Airflow did not become healthy in time.", "Check:  python dagctl.py logs")


def cmd_down(args) -> int:
    if need_docker() is None:
        return 1
    return compose("down").returncode


def cmd_restart(args) -> int:
    if need_docker() is None:
        return 1
    say("Restarting Airflow (needed after adding Python files to include/ or changing requirements.txt).")
    if args.build:
        return compose("up", "-d", "--build").returncode
    return compose("restart").returncode


def cmd_status(args) -> int:
    if need_docker() is None:
        return 1
    compose("ps")
    say("")
    say(f"UI {'is up' if ui_healthy() else 'is NOT reachable'} at http://localhost:{ui_port()}")
    return 0


def cmd_logs(args) -> int:
    if need_docker() is None:
        return 1
    service = args.service or "airflow-dag-processor"
    extra = ["-f"] if args.follow else ["--tail", str(args.tail)]
    try:
        return compose("logs", *extra, service).returncode
    except KeyboardInterrupt:
        return 0


def cmd_shell(args) -> int:
    if need_docker() is None:
        return 1
    if not container_running():
        return fail("Airflow is not running.", "Start it with:  python dagctl.py up")
    return compose("exec", CONTAINER, "bash").returncode


def cmd_run(args) -> int:
    if need_docker() is None:
        return 1
    if not container_running():
        return fail("Airflow is not running.", "Start it with:  python dagctl.py up")
    cmd = ["exec", CONTAINER, "airflow", "dags", "test", args.dag_id]
    if args.date:
        cmd.append(args.date)
    if args.conf:
        cmd += ["--conf", args.conf]
    say(f"Running {args.dag_id} once (no scheduler involved)...\n")
    return compose(*cmd).returncode


def cmd_test(args) -> int:
    if local_factory_available("validate") and _has_module("pytest"):
        return subprocess.run([sys.executable, "-m", "pytest", "-q", str(ROOT / "tests")], cwd=ROOT).returncode
    if need_docker() is None:
        return 1
    if not container_running():
        return fail("Tests need either local packages or a running Airflow.",
                    "pip install -r requirements-dev.txt   or   python dagctl.py up")
    return compose("exec", CONTAINER, "pytest", "-q", f"{CONTAINER_ROOT}/tests").returncode


def _has_module(name: str) -> bool:
    import importlib.util

    return importlib.util.find_spec(name) is not None


def cmd_reset(args) -> int:
    if need_docker() is None:
        return 1
    if not args.yes:
        answer = input("This deletes the Airflow database (run history, connections, variables). "
                       "Pipeline files are kept. Continue? [y/N] ")
        if answer.strip().lower() not in {"y", "yes"}:
            say("Cancelled.")
            return 0
    return compose("down", "-v").returncode


# Never put these in a package: secrets, run output, caches, editor/OS clutter.
PACKAGE_EXCLUDE_DIRS = {".git", "logs", "dist", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache",
                        ".venv", "venv", ".idea", "node_modules"}
PACKAGE_EXCLUDE_FILES = {".env", ".DS_Store", "Thumbs.db"}
PACKAGE_EXCLUDE_SUFFIXES = {".pyc", ".pyo", ".log", ".zip"}


def package_files() -> list:
    files = []
    for path in sorted(ROOT.rglob("*")):
        rel = path.relative_to(ROOT)
        if not path.is_file():
            continue
        if rel.as_posix() != "logs/.gitkeep" and any(part in PACKAGE_EXCLUDE_DIRS for part in rel.parts[:-1]):
            continue
        if path.name in PACKAGE_EXCLUDE_FILES or path.suffix in PACKAGE_EXCLUDE_SUFFIXES:
            continue
        files.append(rel)
    return files


def cmd_package(args) -> int:
    import zipfile

    name = args.name or ROOT.name
    out = Path(args.output) if args.output else ROOT / "dist" / f"{name}-{time.strftime('%Y%m%d-%H%M')}.zip"
    out.parent.mkdir(parents=True, exist_ok=True)
    if not args.skip_validate and local_factory_available("validate"):
        say("Validating pipelines before packaging...")
        if run_factory(["validate"]) != 0:
            return fail("Some pipeline configs are invalid, so nothing was packaged.",
                        "Fix them, or package anyway with:  python dagctl.py package --skip-validate")
        say("")
    files = package_files()
    executable = {"start.sh", "stop.sh", "dagctl.py"}
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zf:
        for rel in files:
            info = zipfile.ZipInfo(f"{name}/{rel.as_posix()}", date_time=time.localtime((ROOT / rel).stat().st_mtime)[:6])
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o755 if rel.name in executable else 0o644) << 16
            zf.writestr(info, (ROOT / rel).read_bytes())
    size_kb = out.stat().st_size // 1024
    say(f"Created {out}  ({len(files)} files, {size_kb} KB)")
    say("Left out: .env (your secrets), logs/, caches. The receiver unzips it and runs start.sh / start.bat.")
    return 0


# --------------------------------------------------------------------------- #
# Config commands (dag_factory.cli)
# --------------------------------------------------------------------------- #


def find_command(argv: list) -> str | None:
    """First word that isn't a global option (--env X / --config-dir X come before the command)."""
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("--env", "--config-dir"):
            i += 2
        elif arg.startswith("-"):
            i += 1
        else:
            return arg
    return None


def run_factory(argv: list) -> int:
    command = find_command(argv)
    if local_factory_available(command):
        sys.path.insert(0, str(INCLUDE))
        os.environ.setdefault("DAG_FACTORY_CONFIG_DIR", str(ROOT / "pipelines"))
        from dag_factory.cli import main

        return main(argv)

    compose_bin = compose_cmd()
    if compose_bin and container_running():
        container_argv = [to_container_path(a) for a in argv]
        return compose("exec", "-w", CONTAINER_ROOT, CONTAINER, "python", "-m", "dag_factory.cli", *container_argv).returncode

    needs = "Airflow, which is" if command == "show" else "pyhocon and pyyaml, which are"
    return fail(f"`{command}` needs {needs} not installed here, and the Airflow containers aren't running.",
                "Either start Airflow:  python dagctl.py up\n"
                "     or install the tools locally:  pip install -r requirements-dev.txt")


# --------------------------------------------------------------------------- #


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if find_command(argv) in FACTORY_COMMANDS:
        return run_factory(argv)

    parser = argparse.ArgumentParser(
        prog="dagctl",
        description="Helper for the config-driven Airflow project.",
        epilog="Config commands: new, validate, types, show, render  (see: python dagctl.py new --help)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")

    sub.add_parser("setup", help="first run: create .env, build the image, start Airflow").set_defaults(func=cmd_setup)
    sub.add_parser("up", help="start Airflow").set_defaults(func=cmd_up)
    sub.add_parser("down", help="stop Airflow (keeps run history)").set_defaults(func=cmd_down)
    p = sub.add_parser("restart", help="restart Airflow")
    p.add_argument("--build", action="store_true", help="rebuild the image first (after editing requirements.txt)")
    p.set_defaults(func=cmd_restart)
    sub.add_parser("status", help="show container status and whether the UI is up").set_defaults(func=cmd_status)
    p = sub.add_parser("logs", help="show logs (default: the DAG processor, where config errors appear)")
    p.add_argument("service", nargs="?", help="airflow-dag-processor (default), airflow-scheduler, airflow-apiserver, airflow-init ...")
    p.add_argument("-f", "--follow", action="store_true")
    p.add_argument("--tail", type=int, default=100)
    p.set_defaults(func=cmd_logs)
    p = sub.add_parser("run", help="run a DAG once now, with logs in the terminal (airflow dags test)")
    p.add_argument("dag_id")
    p.add_argument("date", nargs="?", help="logical date, e.g. 2026-12-01 (default: now)")
    p.add_argument("--conf", help='run config JSON, e.g. \'{"load_mode": "full"}\'')
    p.set_defaults(func=cmd_run)
    sub.add_parser("shell", help="open a shell inside the Airflow container").set_defaults(func=cmd_shell)
    sub.add_parser("test", help="run the test suite").set_defaults(func=cmd_test)
    p = sub.add_parser("package", help="make a clean ZIP of this project (no .env, logs or caches)")
    p.add_argument("--output", "-o", help="ZIP path (default: dist/<folder>-<date>.zip)")
    p.add_argument("--name", help="top folder name inside the ZIP (default: this folder's name)")
    p.add_argument("--skip-validate", action="store_true", help="package even if configs are invalid")
    p.set_defaults(func=cmd_package)
    p = sub.add_parser("reset", help="stop Airflow and delete its database")
    p.add_argument("--yes", action="store_true")
    p.set_defaults(func=cmd_reset)
    for name, text in [("new", "create a pipeline from a starter template"), ("validate", "check configs"),
                       ("types", "list task types"), ("show", "print task graphs"), ("render", "print a merged config")]:
        sub.add_parser(name, help=text, add_help=False)

    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        parser.print_help()
        return 0
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
