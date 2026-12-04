#!/usr/bin/env python3
"""Avvisi dei crate Rust: inventario derivato dal grafo Cargo, mai versionato.

Il comando senza opzioni deriva in `avvisi-crate/` (registro + testi) l'inventario
per profilo e target dai grafi `cargo metadata/tree --offline --locked`, e lo
verifica: ogni crate linkato porta il testo delle condizioni, i supplementari
hanno provenienza. `--solo-registro` verifica un inventario gia' derivato (per
esempio l'artefatto `avvisi-crate` scaricato in un job senza Cargo).

Versionato resta solo cio' che e' una decisione:
`assurance/registries/avvisi-crate-dichiarati.json` (testi supplementari con
origin https e blob git, ragioni dei crate senza testo) e i testi supplementari
in `assurance/licenze-crate/`. Regola di famiglia del 05/12/2026: niente
registri derivati dal codice.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os

try:  # importabile come scripts.<modulo> e come script semplice
    from . import strict_json
except ImportError:  # pragma: no cover - percorso da scripts/<file>.py
    import strict_json
from pathlib import Path
import re
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
# L'inventario derivato: fuori da target/ perche' il Dockerfile Db2 lo copia nel
# contesto di build (.dockerignore esclude target), ignorato da git.
DERIVED = ROOT / os.environ.get("PLENORA_AVVISI_DIR", "avvisi-crate")
REGISTRY = DERIVED / "registro.json"
TEXTS = DERIVED / "testi"
DECLARED = ROOT / "assurance/registries/avvisi-crate-dichiarati.json"
DECLARED_TEXTS = ROOT / "assurance/licenze-crate"
TARGETS = {"linux": "x86_64-unknown-linux-gnu", "windows": "x86_64-pc-windows-msvc"}
PROFILES = {
    "cli": ("plenora-database-cli", []),
    "cli-sdk": ("plenora-database-cli", ["--no-default-features", "--features", "postgres,mysql,sqlserver"]),
    "cli-full": ("plenora-database-cli", ["--all-features"]),
    "wheel": ("plenora-database-py", []),
    "wheel-db2": ("plenora-database-py", ["--features", "db2"]),
}
NOTICE = re.compile(r"^(LICEN[CS]E|COPYING|NOTICE|COPYRIGHT|UNLICENSE)", re.I)
# Un COPYING o un NOTICE possono essere soli rinvii (copyright e link alle
# condizioni): l'avviso completo pretende almeno un testo con nome LICENSE.
CONDITIONS = re.compile(r"^(LICEN[CS]E|UNLICENSE)", re.I)


def digest(data: bytes) -> str:
    """Git puo convertire CRLF: le impronte dei testi normalizzano solo CRLF."""
    return hashlib.sha256(data.replace(b"\r\n", b"\n")).hexdigest()


def git_blob_digests(data: bytes) -> tuple[str, str]:
    """Le impronte git possibili del testo conservato.

    L'impronta del blob e' sui byte esatti dell'upstream, ma il checkout
    locale normalizza i fine riga: si ricostruiscono le due forme pure, LF e
    CRLF, e il blob dichiarato deve essere una delle due. Un upstream a fine
    riga misti non si ricostruisce, e la copia va rifatta conservando i byte.
    """
    lf = data.replace(b"\r\n", b"\n")
    crlf = lf.replace(b"\n", b"\r\n")
    return tuple(
        hashlib.sha1(b"blob %d\x00" % len(v) + v).hexdigest() for v in (lf, crlf)
    )


BLOB = re.compile(r"[0-9a-f]{40}")


def provenance_errors(key: str, entry: dict, data: bytes) -> list[str]:
    """Un supplementare senza provenienza verificabile non entra negli avvisi.

    `origin` deve nominare l'URL https del testo e `git_blob` l'impronta che
    Git da' a quel blob: cosi' il gate prova offline, dai soli byte
    conservati, che il testo e' quello che l'origine dichiara.
    """
    name = entry.get("file", "")
    origin = str(entry.get("origin", ""))
    blob = str(entry.get("git_blob", ""))
    if not origin.startswith("https://") or not BLOB.fullmatch(blob):
        return [f"{key}/{name}: supplementare senza provenienza (origin https e git_blob)"]
    if blob not in git_blob_digests(data):
        return [f"{key}/{name}: il testo non e' il blob git dichiarato dall'origine"]
    return []


def encoded(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()


def cargo(*args: str) -> str:
    return subprocess.check_output(
        ["cargo", *args, "--offline", "--locked"], cwd=ROOT, encoding="utf-8"
    )


def graph(metadata: dict, package: str, flags: list[str], target: str) -> list[dict]:
    # tree, diversamente dal resolve workspace di metadata, unifica le feature
    # per il prodotto selezionato. Nessun arco dev/build o proc macro host.
    output = cargo("tree", "-p", package, "--target", target, "--edges",
                   "normal,no-proc-macro", "--prefix", "none", "--format", "{p}", *flags)
    keys = set()
    for line in output.splitlines():
        match = re.match(r"^(\S+) v(\S+)", line)
        if not match:
            raise ValueError(f"riga cargo tree non riconosciuta: {line}")
        keys.add(match.groups())
    packages = [p for p in metadata["packages"] if (p["name"], p["version"]) in keys]
    if len(packages) != len(keys):
        raise ValueError("identita Cargo ambigua o assente nel metadata")
    return packages


def package_files(package: dict) -> list[Path]:
    root = Path(package["manifest_path"]).parent
    # Include anche licenze annidate (ring, codice C vendorizzato, ecc.).
    files = {p for p in root.rglob("*") if p.is_file() and NOTICE.match(p.name)}
    if package.get("license_file"):
        path = (root / package["license_file"]).resolve()
        if not path.is_file():
            raise ValueError(f"license-file assente: {package['name']}")
        files.add(path)
    # Ordine per byte del percorso POSIX: il confronto fra Path su Windows
    # ignora le maiuscole, e per aws-lc-sys (LICENSE accanto a aws-lc/...)
    # produceva un registro con un ordine che Linux non riproduce.
    return sorted(files, key=Path.as_posix)


def collect(declared: dict) -> tuple[dict, dict[str, bytes]]:
    metadata = json.loads(cargo("metadata", "--format-version", "1"))
    ours = set(metadata["workspace_members"])
    profiles, packages = {}, {}
    for platform, target in TARGETS.items():
        for profile, (package, flags) in PROFILES.items():
            if platform == "windows" and profile == "wheel-db2":
                continue
            selected = graph(metadata, package, flags, target)
            third_party = [p for p in selected if p["id"] not in ours]
            keys = sorted(f"{p['name']}-{p['version']}" for p in third_party)
            profiles[f"{profile}-{platform}"] = {
                "package": package, "target": target, "cargo_features": flags,
                "cargo_profile": "release", "crates": keys,
            }
            packages.update({f"{p['name']}-{p['version']}": p for p in third_party})
    result, contents = {}, {}
    for key, package in sorted(packages.items()):
        root = Path(package["manifest_path"]).parent
        record = {"name": package["name"], "version": package["version"],
                  "license": package["license"], "source": package["source"] or root.relative_to(ROOT).as_posix(),
                  "files": []}
        for path in package_files(package):
            name = path.relative_to(root).as_posix()
            data = path.read_bytes()
            record["files"].append({"file": name, "sha256": digest(data), "origin": "cargo-package"})
            contents[f"{key}/{name}"] = data
        # I testi supplementari (presi dall'upstream con provenienza) convivono
        # con quelli del pacchetto: un COPYING di soli rinvii non basta, e il
        # testo delle condizioni dichiarato entra in ogni derivazione.
        for entry in declared.get("supplementari", {}).get(key, []):
            if entry["origin"] == "cargo-package":
                raise ValueError(f"{key}: un supplementare non puo' dichiararsi del pacchetto")
            data = (DECLARED_TEXTS / key / entry["file"]).read_bytes()
            if digest(data) != entry["sha256"]:
                raise ValueError(f"{key}: impronta del testo supplementare diversa")
            problems = provenance_errors(key, entry, data)
            if problems:
                raise ValueError(problems[0])
            record["files"].append(entry)
            contents[f"{key}/{entry['file']}"] = data
        if not record["files"]:
            record["missing_reason"] = declared.get("senza_testo", {}).get(key) or (
                "Nessun testo di licenza nel pacchetto della cache Cargo; "
                "upstream non consultato (raccolta offline). Il solo SPDX non e un avviso."
            )
            record["authors"] = package["authors"]
            record["repository"] = package["repository"]
            vcs = root / ".cargo_vcs_info.json"
            if vcs.is_file():
                record["vcs"] = strict_json.loads(vcs.read_text(encoding="utf-8"))
        result[key] = record
    inputs = {"Cargo.lock", "Cargo.toml"}
    inputs.update(Path(p["manifest_path"]).relative_to(ROOT).as_posix()
                  for p in metadata["packages"] if p["source"] is None)
    return {"schema_version": 1, "profiles": profiles, "crates": result,
            "inputs": {name: digest((ROOT / name).read_bytes()) for name in sorted(inputs)}}, contents


def read_declared() -> dict:
    return strict_json.loads(DECLARED.read_text(encoding="utf-8"))


def write_derived(registry: dict, contents: dict[str, bytes]) -> None:
    if TEXTS.exists():
        shutil.rmtree(TEXTS)
    DERIVED.mkdir(parents=True, exist_ok=True)
    REGISTRY.write_bytes(encoded(registry))
    for name, data in contents.items():
        path = TEXTS / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def derive() -> dict:
    registry, contents = collect(read_declared())
    write_derived(registry, contents)
    return registry


def read_registry() -> dict:
    """L'inventario derivato; se manca, lo deriva (serve Cargo con la cache)."""
    if REGISTRY.is_file():
        return strict_json.loads(REGISTRY.read_text(encoding="utf-8"))
    try:
        return derive()
    except (OSError, subprocess.CalledProcessError) as error:
        raise ValueError(
            f"inventario degli avvisi assente in {DERIVED} e non derivabile qui "
            f"({type(error).__name__}): eseguire scripts/avvisi_crate.py dove Cargo ha la "
            "cache, o scaricare l'artefatto avvisi-crate"
        ) from None


def safe_name(name: str) -> bool:
    return bool(name) and "\\" not in name and ":" not in name and all(
        part not in ("", ".", "..") for part in name.split("/")
    )


def validate(registry: dict) -> list[str]:
    errors = []
    used = {key for profile in registry["profiles"].values() for key in profile["crates"]}
    if used != set(registry["crates"]):
        errors.append("registro: crate assenti o obsoleti rispetto ai profili")
    expected = set()
    for key, record in registry["crates"].items():
        if not safe_name(key):
            errors.append("identita crate non valida")
            continue
        if not record["files"] or record.get("missing_reason"):
            errors.append(f"{key}: {record.get('missing_reason', 'nessun testo')}")
        elif not any(
            CONDITIONS.match(entry["file"].split("/")[-1]) for entry in record["files"]
        ):
            errors.append(
                f"{key}: solo rinvii (COPYING/NOTICE), manca il testo delle condizioni"
            )
        for entry in record["files"]:
            name = entry["file"]
            if not safe_name(name):
                errors.append(f"{key}: percorso avviso non valido")
                continue
            expected.add(f"{key}/{name}")
            path = TEXTS / key / name
            if not path.is_file() or not path.read_bytes().strip() or digest(path.read_bytes()) != entry["sha256"]:
                errors.append(f"{key}/{name}: assente, vuoto o impronta diversa")
            elif entry.get("origin") != "cargo-package":
                errors += provenance_errors(key, entry, path.read_bytes())
    actual = {p.relative_to(TEXTS).as_posix() for p in TEXTS.rglob("*") if p.is_file()}
    if actual != expected:
        errors.append("testi derivati mancanti o non dichiarati dal registro")
    return errors


def validate_declared(declared: dict) -> list[str]:
    """I testi versionati sono esattamente i supplementari dichiarati."""
    expected = {f"{key}/{entry['file']}" for key, entries in declared.get("supplementari", {}).items()
                for entry in entries}
    actual = {p.relative_to(DECLARED_TEXTS).as_posix() for p in DECLARED_TEXTS.rglob("*") if p.is_file()}
    errors = []
    if actual != expected:
        errors.append("assurance/licenze-crate: testi non dichiarati o dichiarati assenti")
    for key, entries in declared.get("supplementari", {}).items():
        for entry in entries:
            path = DECLARED_TEXTS / key / entry["file"]
            if not safe_name(key) or not safe_name(entry["file"]) or not path.is_file():
                errors.append(f"{key}/{entry.get('file')}: supplementare dichiarato assente")
                continue
            errors += provenance_errors(key, entry, path.read_bytes())
    return errors


def bundle(profile: str, registry: dict | None = None) -> dict[str, bytes]:
    registry = registry or read_registry()
    for name, sha in registry["inputs"].items():
        if not safe_name(name) or digest((ROOT / name).read_bytes()) != sha:
            raise ValueError("input Cargo diverso dal registro: rieseguire il gate offline")
    keys = sorted(registry["crates"]) if profile == "source" else registry["profiles"][profile]["crates"]
    selected = {key: registry["crates"][key] for key in keys}
    files = {"LICENSE": (ROOT / "LICENSE").read_bytes()}
    for key, record in selected.items():
        if not record["files"] or record.get("missing_reason"):
            raise ValueError(f"{key}: testo di licenza mancante; distribuzione bloccata")
        for entry in record["files"]:
            if not safe_name(key) or not safe_name(entry["file"]):
                raise ValueError("percorso avviso non valido")
            data = (TEXTS / key / entry["file"]).read_bytes()
            if not data.strip() or digest(data) != entry["sha256"]:
                raise ValueError(f"{key}: testo vuoto o impronta diversa")
            files[f"LICENSES/crate-rust/{key}/{entry['file']}"] = data
    files["LICENSES/crate-rust/CRATE.json"] = encoded({"profile": profile, "crates": selected})
    return files


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--solo-registro", action="store_true",
                        help="verifica l'inventario gia' derivato, senza Cargo")
    args = parser.parse_args()
    try:
        declared = read_declared()
        errors = validate_declared(declared)
        if args.solo_registro:
            if not REGISTRY.is_file():
                raise ValueError(f"inventario derivato assente in {DERIVED}")
            registry = strict_json.loads(REGISTRY.read_text(encoding="utf-8"))
        else:
            registry, contents = collect(declared)
            write_derived(registry, contents)
        errors += validate(registry)
        print(f"{len(registry['crates'])} crate; {sum(len(c['files']) for c in registry['crates'].values())} avvisi; "
              f"{len(errors)} errori; inventario in {DERIVED.relative_to(ROOT).as_posix()}")
        for error in errors:
            print(error)
        return bool(errors)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"avvisi crate: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
