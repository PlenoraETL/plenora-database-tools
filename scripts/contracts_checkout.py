"""Materializza e verifica l'unica fonte dei contratti di famiglia."""
from pathlib import Path
import json
import subprocess

ROOT = Path(__file__).resolve().parents[1]
CHECKOUT = ROOT / '.plenora-contracts'


def prepare():
    """Scarica il pin se assente; non sovrascrive un checkout modificato."""
    pin = json.loads((ROOT / 'contracts/adoption-source.json').read_text('utf-8'))
    source = pin['contracts_source']
    if not CHECKOUT.exists():
        subprocess.run(['git', 'clone', source['repository'], str(CHECKOUT)], check=True)

    def git(*args):
        return subprocess.check_output(['git', '-C', str(CHECKOUT), *args])

    git('diff', '--exit-code', 'HEAD')
    if git('rev-parse', 'HEAD').decode().strip() != source['revision']:
        git('fetch', 'origin', source['revision'])
        git('checkout', '--detach', source['revision'])
    if git('rev-parse', 'HEAD').decode().strip() != source['revision']:
        raise ValueError('revisione del checkout diversa dal pin')
    return CHECKOUT


if __name__ == '__main__':
    print(prepare())
