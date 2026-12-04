"""Verifica identita del tag, versione del workspace e albero pulito."""
import os
from pathlib import Path
import subprocess
import tomllib


def main():
    root = Path(__file__).resolve().parents[1]
    def git(*args):
        return subprocess.check_output(['git', *args], cwd=root, text=True).strip()
    version = tomllib.loads((root / 'Cargo.toml').read_text(encoding='utf-8'))['workspace']['package']['version']
    # Prova a secco (workflow_dispatch): il tag e' v<versione> per costruzione
    # e non c'e' un riferimento da confrontare; il resto e' identico.
    prova = os.environ.get('PROVA_A_SECCO') == 'true'
    tag = 'v' + version if prova else os.environ['RELEASE_TAG']
    revision = git('rev-parse', 'HEAD')
    if not prova and (tag != 'v' + version or git('rev-parse', 'refs/tags/' + tag + '^{}') != revision):
        raise SystemExit('Tag, versione e checkout non coincidono')
    if git('status', '--porcelain'):
        raise SystemExit('Tag rifiutato: albero sporco')
    with open(os.environ['GITHUB_OUTPUT'], 'a', encoding='utf-8') as stream:
        stream.write(f'revisione={revision}\nversione={version}\n')


if __name__ == '__main__':
    main()
