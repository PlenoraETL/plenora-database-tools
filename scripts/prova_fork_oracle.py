"""I test unitari del fork `oracle-rs`, escluso dal workspace.

Il fork richiede una risoluzione standalone; la copia temporanea conserva
intatti i lockfile del checkout.
"""
from __future__ import annotations
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    with tempfile.TemporaryDirectory(prefix='plenora-oracle-fork-') as temporary:
        destinazione = Path(temporary) / 'oracle-rs'
        shutil.copytree(ROOT / 'vendor' / 'oracle-rs', destinazione)
        return subprocess.run(['cargo', 'test', '--manifest-path', str(destinazione / 'Cargo.toml'), '--lib'],
                              cwd=ROOT).returncode


if __name__ == '__main__':
    raise SystemExit(main())
