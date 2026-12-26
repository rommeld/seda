"""Rehearse the preview in a new, credential-free loopback registry. Python 3.11+."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tarfile
import threading
import tomllib
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VERSION = "0.1.0-preview.1"
PUBLIC = {"seda-path", "seda-writer", "seda-macros", "seda-web"}
PRIVATE = {"seda-board", "seda-chat", "seda-bench"}
CRATES = "https://github.com/rust-lang/crates.io-index"
URL = "http://127.0.0.1:39137/"
INDEX = "sparse+" + URL


class Registry(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def run(cwd, *args):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def order(source):
    packages = json.loads(
        run(
            source,
            "cargo",
            "metadata",
            "--locked",
            "--no-deps",
            "--format-version",
            "1",
        )
    )["packages"]
    require(
        {p["name"] for p in packages if p["publish"] == []} == PRIVATE,
        "private package set changed",
    )
    graph = {p["name"]: p for p in packages if p["publish"] != []}
    require(graph.keys() == PUBLIC, "unexpected publishable package")
    while graph:
        ready = []
        for name, p in graph.items():
            require(
                p["version"] == VERSION
                and p["edition"] == "2024"
                and p["rust_version"] == "1.95"
                and p["license"] == "MIT"
                and p["repository"] == "https://github.com/rommeld/seda"
                and p["readme"]
                and p["description"],
                name + " metadata",
            )
            deps = [d for d in p["dependencies"] if d.get("path")]
            require(
                all(d["name"] in PUBLIC and d["req"] == "=" + VERSION for d in deps),
                "unversioned or private edge",
            )
            if not any(d["name"] in graph for d in deps):
                ready.append(name)
        require(ready, "dependency cycle")
        for name in sorted(ready):
            yield graph.pop(name)


def review(archive, package, listed):
    name = package["name"]
    folder = Path(package["manifest_path"]).parent
    expected = {"Cargo.toml", "Cargo.toml.orig", "Cargo.lock", "LICENSE", "README.md"}
    expected.update(
        p.relative_to(folder).as_posix() for p in (folder / "src").rglob("*.rs")
    )
    require(
        set(listed) == expected,
        f"{name}: unexpected inventory {set(listed) ^ expected}",
    )
    with tarfile.open(archive) as tar:
        files = {}
        for entry in tar:
            prefix = f"{name}-{VERSION}/"
            path = entry.name.removeprefix(prefix)
            require(
                entry.isfile()
                and entry.name.startswith(prefix)
                and path in expected
                and path not in files,
                "unexpected archive entry: " + path,
            )
            data = tar.extractfile(entry).read()
            require(
                not re.search(
                    rb"-----BEGIN [A-Z ]*PRIVATE KEY|(?:ghp_|github_pat_|cio_)[A-Za-z0-9_]{20,}|https?://[^/\s]+:[^/\s]+@|file:///|SQLite format 3\x00",
                    data,
                ),
                name + ": forbidden content in " + path,
            )
            if path in ("LICENSE", "README.md"):
                require(data == (ROOT / path).read_bytes(), path + " mismatch")
            if path.startswith("src/"):
                require(data == (folder / path).read_bytes(), path + " differs")
            files[path] = data
    require(files.keys() == expected, "missing archive file")
    manifest = tomllib.loads(files["Cargo.toml"].decode())
    require(
        manifest["package"]["name"] == name
        and manifest["package"]["version"] == VERSION,
        "package mismatch",
    )
    require(
        manifest["lib"]["name"]
        == ("seda" if name == "seda-web" else name.replace("-", "_")),
        "library name mismatch",
    )
    require(not manifest.get("features"), "unexpected feature")
    for d in package["dependencies"]:
        if d["name"] in PUBLIC:
            edge = manifest["dependencies"][d["name"]]
            require(
                edge["version"] == "=" + VERSION
                and "path" not in edge
                and edge.get("registry-index") == INDEX,
                "invalid staged dependency",
            )
    return {
        path: hashlib.sha256(data).hexdigest() for path, data in sorted(files.items())
    }


def stage(out):
    require(not run(ROOT, "git", "status", "--porcelain"), "use a clean checkout")
    require(
        not out.exists() and not out.is_relative_to(ROOT),
        "choose a new path outside the checkout",
    )
    out.mkdir(parents=True)
    source = out / "source"
    registry = out / "index"
    home = out / "cargo"
    home.mkdir()
    for key in list(os.environ):
        if key.startswith(("CARGO_", "RUSTFLAGS", "OTEL_", "SEDA_")):
            del os.environ[key]
    os.environ.update(
        CARGO_HOME=str(home),
        CARGO_TERM_COLOR="never",
        CARGO_TARGET_DIR=str(out / "target"),
    )
    registry.mkdir()
    (registry / "config.json").write_text(
        json.dumps(
            {
                "dl": URL + "archives/{crate}-{version}.crate",
                "api": URL.rstrip("/"),
            }
        )
    )
    (home / "config.toml").write_text(f'[registries.stage]\nindex = "{INDEX}"\n')
    run(ROOT, "git", "archive", "--format=tar", "-o", str(out / "source.tar"), "HEAD")
    source.mkdir()
    run(out, "tar", "-xf", "source.tar", "-C", "source")
    (out / "source.tar").unlink()
    packages = list(order(source))
    report = {
        "revision": run(ROOT, "git", "rev-parse", "HEAD"),
        "lock": digest(ROOT / "Cargo.lock"),
        "compiler": run(source, "rustc", "-Vv"),
        "cargo": run(source, "cargo", "-V"),
        "registry": "stage",
        "packages": {},
    }
    archives = registry / "archives"
    archives.mkdir()
    for p in packages:
        manifest = Path(p["manifest_path"])
        manifest.write_text(
            manifest.read_text().replace(
                f'version = "={VERSION}"', f'version = "={VERSION}", registry = "stage"'
            )
        )
    for p in packages:
        name = p["name"]
        flags = ["--registry", "stage", "-p", name]
        listed = run(source, "cargo", "package", "--list", *flags).splitlines()
        run(source, "cargo", "package", *flags)
        archive = out / "target/package" / f"{name}-{VERSION}.crate"
        files = review(archive, p, listed)
        probe = out / "negative.tar"
        with tarfile.open(archive) as original, tarfile.open(probe, "w") as copy:
            for entry in original:
                copy.addfile(entry, original.extractfile(entry))
            copy.addfile(tarfile.TarInfo(f"{name}-{VERSION}/.env"))
        try:
            review(probe, p, listed)
        except SystemExit as error:
            require(".env" in str(error), "wrong rejection reason")
        else:
            raise SystemExit("inventory check failed")
        probe.unlink()
        checksum = digest(archive)
        run(source, "cargo", "publish", "--dry-run", *flags)
        require(digest(archive) == checksum, "dry run changed archive")
        shutil.copyfile(archive, archives / archive.name)
        deps = []
        for d in p["dependencies"]:
            deps.append(
                dict(
                    name=d["rename"] or d["name"],
                    req=d["req"],
                    features=d["features"],
                    optional=d["optional"],
                    default_features=d["uses_default_features"],
                    target=d["target"],
                    kind=d["kind"] or "normal",
                    registry=None if d["name"] in PUBLIC else CRATES,
                )
            )
        entry = registry / name[:2] / name[2:4] / name
        entry.parent.mkdir(parents=True, exist_ok=True)
        entry.write_text(
            json.dumps(
                dict(
                    name=name,
                    vers=VERSION,
                    deps=deps,
                    cksum=checksum,
                    features=p["features"],
                    yanked=False,
                    rust_version="1.95",
                )
            )
            + "\n"
        )
        report["packages"][name] = {
            "version": VERSION,
            "sha256": checksum,
            "files": files,
        }
        print(name, checksum, flush=True)
    (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output.resolve()
    with ThreadingHTTPServer(
        ("127.0.0.1", 39137), partial(Registry, directory=str(out / "index"))
    ) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        stage(out)
        server.shutdown()
