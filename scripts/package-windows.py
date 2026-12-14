#!/usr/bin/env python3
"""Package built Windows x64 binaries, configs, PowerShell scripts and user docs."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tomllib
import zipfile


WINDOWS_CONTROL_TOML = """[application]
name = "taskflow-control"

[initiators.storage]
enabled = true

[initiators.storage.config]
database_url = "sqlite://./data/taskflow.db"

[initiators.builtin-git]
enabled = true

[initiators.builtin-git.config]
repos_dir = "./data/git-repos"
keep_recent_epochs = 2
default_token_ttl_secs = 3600

[modules.node-registry]
enabled = true

[modules.node-registry.config]
health_sweep_interval_secs = 2
suspect_after_secs = 10
unreachable_after_secs = 30

[modules.state-ledger]
enabled = true

[modules.hosting-proxy]
enabled = true

[modules.migration-orchestrator]
enabled = true

[modules.migration-orchestrator.config]
quiesce_timeout_secs = 20
activation_timeout_secs = 30
gc_retain_secs = 30
wait_for_heartbeat = true

[modules.auto-scheduler]
enabled = false

[modules.control-http]
enabled = true

[modules.control-http.config]
listen_addr = "0.0.0.0:19080"
enable_ui = true

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
"""


def render_agent_toml(node_id: str, node_name: str, zone: str) -> bytes:
    text = f"""[application]
name = "taskflow-agent"

[initiators.git-workspace]
enabled = true

[initiators.git-workspace.config]
workspace_root = "./data/workspaces/{node_id}"
git_user_name = "TaskFlow {node_name}"
git_user_email = "{node_id}@localhost"

[modules.session-supervisor]
enabled = true

[modules.session-supervisor.config]
node_id = "{node_id}"
control_url = "http://127.0.0.1:19080"
safepoint_interval_secs = 2

[modules.heartbeat-reporter]
enabled = true

[modules.heartbeat-reporter.config]
node_id = "{node_id}"
node_name = "{node_name}"
advertise_endpoint = "tunnel://{node_id}"
zone = "{zone}"
capability_tags = ["Process", "Git-Sync", "CPU-8"]
max_slots = 8
control_url = "http://127.0.0.1:19080"
interval_secs = 2
auto_register = true
workspace_root = "./data/workspaces/{node_id}"

[modules.agent-rpc]
enabled = true

[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
update_state_dir = "./data/updates/{node_id}"
control_url = "http://127.0.0.1:19080"
node_id = "{node_id}"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
"""
    return text.encode("utf-8")


def package_readme(text: str) -> str:
    """Flatten links to internal docs that are not packaged and rewrite deployment guide link."""
    def replace(match: re.Match[str]) -> str:
        label, target = match.group(1), match.group(2)
        if target.startswith("docs/DEPLOYMENT.md"):
            return f"[{label}](docs/使用与部署指南.md)"
        if target.startswith("docs/"):
            return label
        return match.group(0)

    return re.sub(r"\[([^\]]+)\]\((docs/[^)]+)\)", replace, text)


def source_manifest(root: Path) -> tuple[list[dict], str]:
    paths = (
        subprocess.check_output(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
            cwd=root,
        )
        .decode("utf-8")
        .split("\0")
    )
    files = []
    for name in sorted(set(filter(None, paths))):
        path = root / name
        data = path.read_bytes() if path.is_file() else None
        files.append(
            {
                "path": name,
                "sha256": hashlib.sha256(data).hexdigest() if data is not None else None,
                "size": len(data) if data is not None else None,
            }
        )
    digest = hashlib.sha256(
        json.dumps(
            files, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    return files, digest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary-dir", type=Path, default=Path("target/release"))
    parser.add_argument("--output-dir", type=Path, default=Path("dist"))
    parser.add_argument(
        "--validation",
        action="store_true",
        help="Include source tree fingerprints and allow uncommitted source",
    )
    args = parser.parse_args()

    root = Path(__file__).resolve().parent.parent
    dirty = bool(
        subprocess.check_output(
            ["git", "status", "--porcelain", "--untracked-files=normal"],
            cwd=root,
            text=True,
        ).strip()
    )
    if dirty and not args.validation:
        parser.error(
            "Commit source changes before packaging so VERSION.txt identifies the inputs"
        )

    version = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))[
        "workspace"
    ]["package"]["version"]
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=root, text=True
    ).strip()

    disk_files = [
        (args.binary_dir / "taskflow-control.exe", "taskflow-control.exe"),
        (args.binary_dir / "taskflow-agent.exe", "taskflow-agent.exe"),
        (root / "LICENSE", "LICENSE"),
        (root / "docs/DEPLOYMENT.md", "docs/使用与部署指南.md"),
        (root / f"docs/releases/v{version}.md", "docs/发布说明.md"),
        (root / "scripts/windows/start-cluster.ps1", "scripts/start-cluster.ps1"),
        (root / "scripts/windows/stop-cluster.ps1", "scripts/stop-cluster.ps1"),
        (root / "scripts/windows/demo-worker.ps1", "scripts/demo-worker.ps1"),
        (root / "scripts/windows/install-agent.ps1", "scripts/install-agent.ps1"),
        (root / "scripts/windows/install-control.ps1", "scripts/install-control.ps1"),
        (root / "scripts/windows/uninstall-agent.ps1", "scripts/uninstall-agent.ps1"),
        (root / "scripts/windows/uninstall-control.ps1", "scripts/uninstall-control.ps1"),
    ]
    for source, _ in disk_files:
        if not source.is_file():
            parser.error(f"Missing package input: {source}")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    package = args.output_dir / f"taskflow-{version}-windows-x86_64.zip"
    if package.exists():
        parser.error(
            f"Package already exists: {package}. "
            "Use a new version or clean the output directory first."
        )

    readme_data = package_readme(
        (root / "README.md").read_text(encoding="utf-8")
    ).encode("utf-8")

    generated: dict[str, bytes] = {
        "README.md": readme_data,
        "config/control.toml": WINDOWS_CONTROL_TOML.encode("utf-8"),
        "config/agent-node-a.toml": render_agent_toml(
            "node-a", "Compute Node A", "AZ-Compute-A"
        ),
        "config/agent-node-b.toml": render_agent_toml(
            "node-b", "Compute Node B", "AZ-Compute-B"
        ),
    }

    now = datetime.now(timezone.utc)
    metadata = (
        f"version={version}\nsource_commit={revision}\nplatform=windows-x86_64\n"
    )
    if args.validation:
        source_files, tree_hash = source_manifest(root)
        metadata += (
            f"package_kind=local-validation\nsource_dirty={str(dirty).lower()}\n"
            f"source_tree_sha256={tree_hash}\npackaged_at_utc={now.isoformat()}\n"
        )
        manifest = {
            "source_base_commit": revision,
            "source_dirty": dirty,
            "source_tree_sha256": tree_hash,
            "source_files": source_files,
            "package_inputs": [
                {
                    "path": name,
                    "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
                    "size": source.stat().st_size,
                }
                for source, name in disk_files
            ]
            + [
                {
                    "path": name,
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "size": len(data),
                }
                for name, data in generated.items()
            ],
        }
        generated["SOURCE-MANIFEST.json"] = json.dumps(
            manifest, ensure_ascii=False, indent=2
        ).encode("utf-8")
    generated["VERSION.txt"] = metadata.encode("utf-8")

    with zipfile.ZipFile(package, "x", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for source, name in disk_files:
            archive.write(source, f"taskflow/{name}")
        for name, data in generated.items():
            archive.writestr(f"taskflow/{name}", data)

    with zipfile.ZipFile(package) as archive:
        if archive.testzip() is not None:
            raise RuntimeError("Package CRC verification failed")
        for source, name in disk_files:
            if archive.read(f"taskflow/{name}") != source.read_bytes():
                raise RuntimeError(f"Package input differs: {source}")
        for name, data in generated.items():
            if archive.read(f"taskflow/{name}") != data:
                raise RuntimeError(f"Package generated entry differs: {name}")

    if args.validation and source_manifest(root)[1] != tree_hash:
        package.unlink()
        raise RuntimeError("Source changed while packaging; rebuild and try again")

    digest = hashlib.sha256(package.read_bytes()).hexdigest()
    artifacts = sorted(
        list(args.output_dir.glob("*.zip")) + list(args.output_dir.glob("*.tar.gz"))
    )
    sums = "".join(
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
        for path in artifacts
    )
    (args.output_dir / "SHA256SUMS").write_text(sums, encoding="utf-8")

    print(
        f"{package} ({package.stat().st_size} bytes, {len(disk_files) + len(generated)} files)"
    )
    print(f"SHA256: {digest}")
    print(f"Source: {revision}")
    if args.validation:
        print(f"Local validation snapshot: {tree_hash} (dirty={dirty})")


if __name__ == "__main__":
    main()
