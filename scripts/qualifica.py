#!/usr/bin/env python3
"""Qualifica locale: raccoglie tutti i rossi, senza pubblicare o cambiare il tetto."""
from __future__ import annotations

import argparse
import hashlib
from datetime import datetime, timezone
import json
import os
import re
from pathlib import Path
import shlex
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
# I log dei gate (maturin, cargo) contengono anche caratteri fuori dalla
# codepage della console Windows: il runner non deve cadere nel riportarli.
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, 'reconfigure'):
        _stream.reconfigure(errors='replace')


def impronta():
    paths = subprocess.check_output(['git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z'], cwd=ROOT)
    digest = hashlib.sha256()
    for name in sorted(set(paths.split(b'\0')) - {b''}):
        path = ROOT / os.fsdecode(name)
        digest.update(name + b'\0')
        digest.update(path.read_bytes() if path.is_file() else b'<assente>')
        digest.update(b'\0')
    return digest.hexdigest()


# Il piano comune comprende CI e prove periodiche; nessun contratto di release separato.
try:
    from .piano_gate import piano, GRUPPI
except ImportError:
    from piano_gate import piano, GRUPPI


def run_all(commands: list[list[str]], directory: Path, root: Path = ROOT, *, timeout=600, env=None) -> list[dict]:
    """Conserva ogni log; errore di avvio/timeout non tronca la raccolta."""
    directory.mkdir(parents=True, exist_ok=True)
    results = []
    for index, command in enumerate(commands):
        log = directory / f"{index:03d}.log"
        with log.open("w", encoding="utf-8") as output:
            try:
                code = subprocess.run(command, cwd=root, stdout=output,
                                      stderr=subprocess.STDOUT, timeout=timeout, env=env).returncode
            except (OSError, subprocess.TimeoutExpired) as exc:
                output.write(str(exc))
                code = 125
        record = {"command": command, "exit": code, "log": str(log)}
        if command[1:3] == ["-m", "unittest"]:
            counts = re.findall(r"^Ran (\d+) tests? in ", log.read_text(encoding='utf-8', errors='replace'), re.M)
            record['unittest_cases'] = int(counts[-1]) if counts else 0
            if code in (0, 5) and not record['unittest_cases']:
                code = record['exit'] = 126
                with log.open('a', encoding='utf-8') as output:
                    output.write('\nDiscovery vuota: zero test non e un verde.\n')
        results.append(record)
        print(f"{'OK' if code == 0 else 'FAIL'} {' '.join(command)}", flush=True)
        if code:
            print(log.read_text(encoding='utf-8', errors='replace'), flush=True)
        (directory / "results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    return results


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--solo-verifica', action='store_true')
    mode.add_argument('--rigenera', action='store_true')
    parser.add_argument('--timeout', type=int, default=1800, help='secondi massimi per gate')
    parser.add_argument('--gruppo', choices=('completo', 'rust', 'statici', 'windows'), default='completo',
                        help='partizione CI; il comando locale predefinito esegue tutto')
    parser.add_argument('--gate', action='append', help='gate nominato del piano comune; ripetibile')
    args = parser.parse_args(argv)
    directory = ROOT / 'target/qualifica' / datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    directory.mkdir(parents=True)
    report = {'modalita': 'rigenera' if args.rigenera else 'solo-verifica', 'gate': [], 'esito': 'in_corso'}
    report.update(impronta_iniziale=impronta(), python=sys.version, piattaforma=sys.platform)
    path = directory / 'verbale.json'

    def save():
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')

    save()
    environment = dict(os.environ, CARGO_BUILD_JOBS='4', CARGO_INCREMENTAL='0', PYTHONUTF8='1',
                       PYTHONDONTWRITEBYTECODE='1')
    gates = piano(args.rigenera)
    if args.gate:
        if args.rigenera or args.gruppo != 'completo':
            parser.error('--gate richiede --solo-verifica senza --gruppo')
        missing = set(args.gate) - {g['gate'] for g in gates}
        if missing:
            parser.error('gate sconosciuti: ' + ', '.join(sorted(missing)))
        gates = [dict(g, motivo=None) if g['gate'] in args.gate else g
                 for g in gates if g['gate'] in args.gate or g['gate'] == 'contracts-checkout']
    if args.gruppo != 'completo':
        if args.rigenera:
            parser.error('--rigenera richiede il gruppo completo')
        gates = [g for g in gates if g['gate'] in GRUPPI[args.gruppo]]
    report['gruppo'] = args.gruppo
    for index, gate in enumerate(gates):
        record = dict(gate, durata=0, esito='da CI/VM' if gate.get('motivo') else 'in_corso')
        report['gate'].append(record)
        save()
        if not gate.get('motivo'):
            start = time.monotonic()
            print('Eseguo ' + gate['gate'], flush=True)
            command = gate['argv']
            result = run_all([command], directory / f'{index:03d}', ROOT,
                             timeout=args.timeout, env={**environment, **gate['ambiente']})[0]
            code = result['exit']
            record.update(esito='verde' if code == 0 else 'rosso', exit_code=code,
                          durata=round(time.monotonic() - start, 3),
                          log=str(Path(result['log']).relative_to(ROOT)))
        save()
        print(f"{record['gate']} | {record['esito']} | {record['durata']:.3f}s", flush=True)
    failed = any(g['esito'] == 'rosso' for g in report['gate'])
    report['impronta_finale'] = impronta()
    if args.solo_verifica and report['impronta_iniziale'] != report['impronta_finale']:
        report['gate'].append(dict(gate='albero-invariato', esito='rosso', durata=0,
                                   motivo='Un file versionato e cambiato durante --solo-verifica'))
        failed = True
    report['esito'] = ('rosso' if failed else 'locale_verde_con_rinvii'
                       if any(g['esito'] == 'da CI/VM' for g in report['gate']) else 'verde')
    save()
    print('\nGATE | ESITO | DURATA')
    for g in report['gate']:
        print(f"{g['gate']} | {g['esito']} | {g['durata']:.3f}s")
        if g['esito'] == 'da CI/VM':
            print('  ' + g.get('comando', shlex.join(g.get('argv', []))))
    print('Verbale: ' + str(path))
    return 1 if failed else 0


if __name__ == '__main__':
    raise SystemExit(main())
