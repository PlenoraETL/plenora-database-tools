"""Piano eseguibile condiviso da qualifica, CI e gruppi.

I workflow custodiscono provisioning, matrici e fixture live; qui si
dichiarano comandi, ambienti e rinvii. Nessun comando viene indovinato dai
blocchi shell dei workflow.
"""
from __future__ import annotations
import argparse
import os
from pathlib import Path
import shlex
import sys
import sysconfig

ROOT = Path(__file__).resolve().parents[1]
CONTRATTI = '.plenora-contracts'
CLI = str(ROOT / 'target/debug' / ('plenora-database.exe' if sys.platform == 'win32' else 'plenora-database'))
EVIDENZE = str(ROOT / 'target/runtime-evidence')

GRUPPI = {
    'rust': {'contracts-checkout', 'cargo-fetch', 'fmt', 'fmt-fuzz', 'check-fuzz', 'grafo-fuzz', 'clippy',
             'clippy-safety', 'workspace', 'build-cli', 'fork-oracle', 'consumer-fork'},
    'statici': {'contracts-checkout'},
}
GRUPPI['windows'] = GRUPPI['rust'] | {'sdk-offline', 'inventario-mysql-compilato'}

# Comandi statici: nessuna build, rete, registrazione o misura sostituita da
# uno snapshot. La lista e' una politica di esecuzione, non un conteggio.
STATIC = [
    ['phase0_validate.py'],
    ['check_docs.py'],
    ['check_dependency_pins.py'],
    ['check_odbc_fork.py'],
    ['check_odbc_strict.py', '--inventory', 'target/odbc-calls.txt'],
    ['check_comments.py'],
    ['check_mojibake.py'],
    ['check_python_version.py', '--runtime'],
    ['check_temporal.py'],
    ['check_relational_ir.py'],
    ['check_typed_metadata.py'],
    ['code_size.py', '--check'],
    ['check_campaign_inventories.py'],
    ['check_mysql_reference.py', '--static'],
    ['avvisi_crate.py'],
    ['manifesto_dipendenze.py'],
]

# Le regressioni del confine contrattuale sono un programma con argomenti e
# hanno bisogno del CLI costruito: un gate `contratti/`, non un self-test.
REGRESSIONI_CONTRATTUALI = 'scripts/test_public_contract_integration.py'

# Rinvii per ambiente: matrici, fixture live e artefatti restano nei workflow.
AMBIENTI_CI = (
    '.github/workflows/ci.yml:qualifica[0]',
    '.github/workflows/notturno.yml:windows[0]',
    '.github/workflows/ci.yml:live-postgres[0]',
    '.github/workflows/ci.yml:live-postgres-hardening[0]',
    '.github/workflows/ci.yml:live-sqlserver[0]',
    '.github/workflows/notturno.yml:coverage-python[0]',
    '.github/workflows/notturno.yml:coverage-rust[0]',
    '.github/workflows/notturno.yml:fuzz[0]',
    '.github/workflows/notturno.yml:microbench[0]',
    '.github/workflows/notturno.yml:supply-chain[0]',
    '.github/workflows/notturno.yml:dipendenze[0]',
    '.github/workflows/notturno.yml:age[0]',
    '.github/workflows/notturno.yml:mysql[0]',
    '.github/workflows/notturno.yml:mariadb[0]',
    '.github/workflows/notturno.yml:postgres-matrix[0]',
    '.github/workflows/notturno.yml:sqlserver-matrix[0]',
    '.github/workflows/notturno.yml:session-matrix[0]',
    '.github/workflows/notturno.yml:sonde-srid[0]',
    '.github/workflows/notturno.yml:sonde-operandi[0]',
    '.github/workflows/notturno.yml:sonde-scritture[0]',
    '.github/workflows/notturno.yml:sdk-campaign[0]',
    '.github/workflows/lunghe.yml:mysql-matrix[0]',
    '.github/workflows/lunghe.yml:db2-linux[0]',
    '.github/workflows/lunghe.yml:oracle[0]',
    '.github/workflows/lunghe.yml:sonde-scritture-lunghe[0]',
    '.github/workflows/lunghe.yml:prestazioni[0]',
    '.github/workflows/release.yml:linux[0]',
    '.github/workflows/release.yml:windows[0]',
    '.github/workflows/release.yml:db2-linux[0]',
    '.github/workflows/release.yml:pubblicazione[0]',
)


def selezioni_invocate(run: str):
    """Legge argv e selezione del runner, indipendentemente dal nome di Python."""
    parser = argparse.ArgumentParser(add_help=False, exit_on_error=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--solo-verifica', action='store_true')
    mode.add_argument('--rigenera', action='store_true')
    parser.add_argument('--gruppo', choices=('completo', *GRUPPI), default='completo')
    parser.add_argument('--timeout', type=int, default=1800)
    parser.add_argument('--gate', action='append')
    for line in run.splitlines():
        try:
            argv = shlex.split(line)
            if len(argv) < 3 or Path(argv[0]).name not in ('python', 'python3', 'python.exe', 'python3.14'):
                continue
            if argv[1] != 'scripts/qualifica.py':
                continue
            args, unknown = parser.parse_known_args(argv[2:])
        except (ValueError, argparse.ArgumentError):
            continue
        if unknown or not args.solo_verifica or (args.gate and args.gruppo != 'completo'):
            continue
        yield args


def gruppi_invocati(run: str) -> set[str]:
    groups = set()
    for args in selezioni_invocate(run):
        if args.gate:
            continue
        if args.gruppo == 'completo':
            groups.update(GRUPPI)
        else:
            groups.add(args.gruppo)
    return groups


def gate_invocati(run: str) -> set[str]:
    return {name for args in selezioni_invocate(run) for name in args.gate or []}


def piano(rigenera=False):
    py = sys.executable
    commands = []

    def add(name, args, env=None, deferred=None):
        commands.append(dict(gate=name, argv=args, ambiente=env or {}, motivo=deferred))

    add('contracts-checkout', [py, 'scripts/contracts_checkout.py'])
    add('cargo-fetch', ['cargo', 'fetch', '--locked'])
    if rigenera:
        # Dopo `cargo fetch`: gli avvisi si leggono dalla cache dei crate.
        add('rigenera/avvisi-crate', [py, 'scripts/avvisi_crate.py', '--aggiorna'])
        add('rigenera/manifesto-dipendenze', [py, 'scripts/manifesto_dipendenze.py', '--write'])
    add('fmt', ['cargo', 'fmt', '--all', '--', '--check'])
    add('fmt-fuzz', ['cargo', 'fmt', '--manifest-path', 'fuzz/Cargo.toml', '--', '--check'])
    add('check-fuzz', ['cargo', 'check', '--manifest-path', 'fuzz/Cargo.toml', '--locked', '--all-targets'])
    add('grafo-fuzz', ['cargo', 'metadata', '--manifest-path', 'fuzz/Cargo.toml', '--locked', '--format-version', '1'])
    add('clippy', ['cargo', 'clippy', '--workspace', '--all-targets', '--all-features', '--locked', '--', '-D', 'warnings'])
    add('clippy-safety', ['cargo', 'clippy', '--workspace', '--lib', '--all-features', '--locked', '--', '-D', 'warnings',
                         *sum((['-D', 'clippy::' + x] for x in ('unwrap_used', 'expect_used', 'panic', 'unreachable')), [])])
    # I test `live_*` richiedono le fixture e sono coperti dalle campagne dei
    # provider nei workflow; qui il resto del workspace.
    # Il test FFI del binding avvia un interprete incorporato: da un venv
    # (sys.prefix != sys.base_prefix) non trova la libreria standard senza
    # PYTHONHOME; con il Python di sistema, come in CI, non cambia nulla.
    add('workspace', ['cargo', 'test', '--workspace', '--locked', '--', '--skip', 'live_'],
        {'PYTHONHOME': sys.base_prefix, 'PYTHONPATH': sysconfig.get_paths()['purelib']}
        if sys.prefix != sys.base_prefix else {})
    add('build-cli', ['cargo', 'build', '--locked', '-p', 'plenora-database-cli'])
    add('cli-feature-matrix', [py, 'scripts/matrice_feature_cli.py'])
    add('fork-oracle', [py, 'scripts/prova_fork_oracle.py'])
    add('consumer-fork', [py, 'scripts/check_consumer_fork.py', '--build'])
    add('inventario-mysql-compilato', [py, 'scripts/check_campaign_inventories.py', '--compiled-mysql'])
    # Il confine contrattuale contro il pin di plenora-contracts.
    add('contratti/validate-specs', [py, f'{CONTRATTI}/tools/validate_specs.py'])
    add('contratti/black-box', [py, 'scripts/check_public_contracts.py', '--contracts', CONTRATTI, '--cli', CLI])
    add('contratti/vettori-arrow-data', [py, 'scripts/vettori_arrow_data.py', '--contracts', CONTRATTI, '--cli', CLI,
                                        '--referto', 'target/vettori-arrow-data.json'])
    add('contratti/runtime-vectors', ['cargo', 'test', '--locked', '-p', 'plenora-database-engine', '--test', 'runtime_vectors'],
        {'PLENORA_RUNTIME_EVIDENCE': EVIDENZE})
    add('contratti/evidenze-runtime', [py, 'scripts/check_runtime_evidence.py', '--contracts', CONTRATTI, '--evidence', EVIDENZE])
    add('contratti/regressioni', [py, REGRESSIONI_CONTRATTUALI, '--contracts', CONTRATTI, '--cli', CLI,
                                  '--runtime-evidence', EVIDENZE])
    add('sdk-typing', [py, '-m', 'mypy', '--config-file', 'crates/plenora-database-py/typing/mypy.ini',
                       'crates/plenora-database-py/typing/sdk_v2_contract.py'],
        {'MYPYPATH': 'crates/plenora-database-py/python'})
    add('sdk-offline', [py, 'scripts/sdk_offline.py'])
    # Piano piatto: qualifica e' l'unico runner, anche per la discovery. I
    # self-test di scripts/ importano i fratelli per nome e si eseguono come
    # programmi; quelli di tests/ sono moduli del pacchetto `tests`.
    for path in discover_tests(ROOT):
        relative = path.relative_to(ROOT).as_posix()
        if relative == REGRESSIONI_CONTRATTUALI:
            continue
        name = 'self-test/' + relative
        if path.relative_to(ROOT).parts[0] == 'scripts':
            # Sulla via sia la cartella scripts/ (sys.path[0] del programma)
            # sia la radice: convivono `import avvisi_crate` e `from scripts import ...`.
            add(name, [py, relative], {'PYTHONPATH': str(ROOT)})
        else:
            add(name, [py, '-m', 'unittest', '.'.join(path.relative_to(ROOT).with_suffix('').parts)])
        GRUPPI['statici'].add(name)
    for command in STATIC:
        name = 'statico/' + command[0]
        add(name, [py, 'scripts/' + command[0], *command[1:]])
        GRUPPI['statici'].add(name)
    add('deny', [py, 'scripts/check_cargo_deny.py'], deferred='Workflow notturno: supply-chain (cargo-deny in Docker)')
    for job in AMBIENTI_CI:
        commands.append(dict(gate='ambiente/' + job, ambiente={},
            motivo='Matrice/fixture live/artefatti: ' + job,
            comando='Workflow: ' + job))
    return commands


def discover_tests(root: Path) -> list[Path]:
    """Discovery ricorsiva di scripts/ e tests/; nessun elenco nominale da aggiornare."""
    found = sorted((root / 'scripts').glob('test_*.py'))
    found += sorted(p for p in (root / 'tests').rglob('test_*.py') if 'fixtures' not in p.parts)
    return found
