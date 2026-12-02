"""Ogni adapter del CLI compila e supera i test anche isolato.

Il ciclo raccoglie tutte le configurazioni fallite ed esegue l'intera suite
non-live per ognuna: `--all-targets` compila anche i test.
"""
from __future__ import annotations
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
CONFIGURAZIONI = (
    ['--no-default-features', '--features', 'postgres'],
    ['--no-default-features', '--features', 'mysql'],
    ['--no-default-features', '--features', 'sqlserver'],
    ['--no-default-features', '--features', 'db2'],
    ['--no-default-features', '--features', 'oracle'],
    ['--all-features'],
)


def main() -> int:
    fallite = []
    for features in CONFIGURAZIONI:
        etichetta = ' '.join(features)
        print(f'::group::clippy {etichetta}', flush=True)
        comandi = (
            ['cargo', 'clippy', '--locked', '-p', 'plenora-database-cli', '--all-targets', *features, '--', '-D', 'warnings'],
            ['cargo', 'test', '--locked', '-p', 'plenora-database-cli', *features, '--', '--skip', 'live_'],
        )
        esito = all(subprocess.run(c, cwd=ROOT).returncode == 0 for c in comandi)
        print(('OK   ' if esito else 'FAIL ') + etichetta, flush=True)
        print('::endgroup::', flush=True)
        if not esito:
            fallite.append(etichetta)
    if fallite:
        print('configurazioni fallite: ' + '; '.join(fallite))
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
