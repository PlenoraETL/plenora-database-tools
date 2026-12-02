"""Il comando comune non nasconde un rosso e non rigenera in verifica."""
import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import qualifica


class Qualifica(unittest.TestCase):
    def test_collegamento_ai_gruppi_non_dipende_dalla_shell(self):
        from scripts.piano_gate import gruppi_invocati, GRUPPI
        self.assertEqual(gruppi_invocati('python3 scripts/qualifica.py --gruppo statici --solo-verifica'), {'statici'})
        self.assertEqual(gruppi_invocati('python scripts/qualifica.py --solo-verifica'), set(GRUPPI))
        self.assertFalse(gruppi_invocati('# python scripts/qualifica.py --solo-verifica'))
        self.assertFalse(gruppi_invocati('python scripts/qualifica.py --rigenera'))
        self.assertFalse(gruppi_invocati('echo scripts/qualifica.py --solo-verifica'))
        self.assertEqual(gruppi_invocati('python scripts/qualifica.py --solo-verifica --gruppo windows'), {'windows'})

    def test_i_gate_eseguibili_non_sono_duplicati(self):
        plan = qualifica.piano()
        identities = [(tuple(g['argv']), tuple(sorted(g['ambiente'].items()))) for g in plan if 'argv' in g]
        self.assertEqual(len(identities), len(set(identities)))

    def test_i_workflow_dichiarati_esistono(self):
        from scripts.piano_gate import AMBIENTI_CI, ROOT
        for job in AMBIENTI_CI:
            path, _, name = job.partition(':')
            text = (ROOT / path).read_text(encoding='utf-8')
            self.assertIn('\n  ' + name.split('[')[0] + ':\n', text, job)

    def test_selezione_nominata_e_gate_sconosciuto(self):
        from scripts.piano_gate import gate_invocati, gruppi_invocati
        self.assertEqual(gate_invocati('python scripts/qualifica.py --solo-verifica --gate verde'), {'verde'})
        self.assertFalse(gruppi_invocati('python scripts/qualifica.py --solo-verifica --gate verde'))
        gates = [dict(gate=name, argv=[sys.executable, '-c', f'raise SystemExit({code})'], ambiente={}, motivo=None)
                 for name, code in [('rosso', 1), ('verde', 0)]]
        with tempfile.TemporaryDirectory() as directory, patch.object(qualifica, 'ROOT', Path(directory)), \
                patch.object(qualifica, 'impronta', return_value='immutato'), \
                patch.object(qualifica, 'piano', return_value=gates), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(qualifica.main(['--solo-verifica', '--gate', 'verde']), 0)
            report = json.loads(next(Path(directory).glob('target/qualifica/*/verbale.json')).read_text())
            self.assertEqual([g['gate'] for g in report['gate']], ['verde'])
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                qualifica.main(['--solo-verifica', '--gate', 'assente'])
            self.assertEqual(error.exception.code, 2)

    def test_verifica_non_rigenera(self):
        plan = qualifica.piano(False)
        self.assertTrue(plan)
        self.assertFalse(any(g['gate'].startswith('rigenera/') for g in plan))
        self.assertTrue(any(g['gate'] == 'workspace' for g in plan))
        self.assertTrue(any(g['gate'] == 'sdk-typing' and 'MYPYPATH' in g['ambiente'] for g in plan))
        self.assertTrue(any(g['gate'] == 'deny' and g.get('motivo') for g in plan))
        self.assertTrue(any(g['gate'].startswith('self-test/tests/phase0/') for g in plan))

    def test_rosso_non_ferma_il_secondo_gate_e_il_rinvio_non_e_verde(self):
        gates = [dict(gate=str(code), argv=[sys.executable, '-c', f'raise SystemExit({code})'], ambiente={}, motivo=None)
                 for code in (1, 0)]
        gates.append(dict(gate='linux', argv=['bash', 'misura.sh'], ambiente={}, motivo='Linux'))
        with tempfile.TemporaryDirectory() as directory, patch.object(qualifica, 'ROOT', Path(directory)), \
                patch.object(qualifica, 'impronta', return_value='immutato'), \
                patch.object(qualifica, 'piano', return_value=gates), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(qualifica.main(['--solo-verifica']), 1)
            report = json.loads(next(Path(directory).glob('target/qualifica/*/verbale.json')).read_text())
            self.assertEqual([g['esito'] for g in report['gate']], ['rosso', 'verde', 'da CI/VM'])


if __name__ == '__main__':
    unittest.main()
