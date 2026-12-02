"""La suite SDK offline sul wheel appena costruito, in un venv dedicato.

Costruisce il wheel di debug con maturin, lo installa fuori dall'albero,
verifica import e versione (`verify_wheel.py`) ed esegue la suite offline
(`offline_suite.sh`). I test live si saltano da soli.
"""
from __future__ import annotations
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
# Fuori dal checkout quando il runner offre una directory sua: verify_wheel
# rifiuta un pacchetto importato da dentro GITHUB_WORKSPACE.
LAVORO = Path(os.environ.get('RUNNER_TEMP') or ROOT / 'target') / 'qualifica-sdk'
VENV = LAVORO / 'venv'
BIN = VENV / ('Scripts' if sys.platform == 'win32' else 'bin')
PYTHON = BIN / ('python.exe' if sys.platform == 'win32' else 'python')


def esegui(command, **env):
    ambiente = dict(os.environ, **env)
    ambiente['PATH'] = str(BIN) + os.pathsep + ambiente['PATH']
    ambiente.pop('VIRTUAL_ENV', None)
    print('+', ' '.join(map(str, command)), flush=True)
    subprocess.run([str(c) for c in command], cwd=ROOT, check=True, env=ambiente)


def main() -> int:
    LAVORO.mkdir(parents=True, exist_ok=True)
    if not PYTHON.exists():
        esegui([sys.executable, '-m', 'venv', VENV])
    esegui([PYTHON, '-m', 'pip', 'install', '-q', '-r', 'requirements-sdk-build.txt', '-r', 'requirements-sdk-tests.txt'])
    dist = LAVORO / 'dist'
    for stale in dist.glob('*.whl'):
        stale.unlink()
    esegui([PYTHON, '-m', 'maturin', 'build', '--locked', '--out', dist,
            '--manifest-path', 'crates/plenora-database-py/Cargo.toml'])
    wheels = sorted(dist.glob('*.whl'))
    if len(wheels) != 1:
        raise SystemExit(f'atteso un wheel in {dist}, trovati {len(wheels)}')
    esegui([PYTHON, '-m', 'pip', 'install', '-q', '--force-reinstall', '--no-deps', wheels[0]])
    esegui([PYTHON, '.github/scripts/verify_wheel.py'])
    # La suite scrive i propri file temporanei sotto target/: la directory
    # temporanea dell'utente puo' contenere residui non accessibili.
    tmp = LAVORO / 'tmp'
    tmp.mkdir(exist_ok=True)
    esegui([bash(), '.github/scripts/offline_suite.sh'], TMP=str(tmp), TEMP=str(tmp), TMPDIR=str(tmp))
    return 0


def bash() -> str:
    """Su Windows `bash` in PATH puo' essere quello di WSL, che non vede il
    venv: la suite vuole la bash di Git, la stessa dei runner GitHub."""
    if sys.platform == 'win32':
        for candidate in (Path(os.environ.get('ProgramFiles', 'C:/Program Files')) / 'Git' / 'bin' / 'bash.exe',
                          Path('C:/Program Files/Git/bin/bash.exe')):
            if candidate.exists():
                return str(candidate)
    return 'bash'


if __name__ == '__main__':
    raise SystemExit(main())
