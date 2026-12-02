"""I sub-comandi del CLI, letti dal catalogo che il binario espone."""
from __future__ import annotations
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
COMMAND_ENTRY = r'\("([a-z][a-z0-9-]+)", (?:Some\("([a-z]+)"\)|None)\)'


def cli_subcommands() -> list[tuple[str, str]]:
    """Non da tutti i rami `"..." =>` del sorgente: quella lettura prendeva
    anche gli arm che traducono il nome di un provider. `COMMAND_CATALOGUE` e'
    l'elenco che l'aiuto stampa e che il dispatch riconosce, e porta con se la
    feature che li compila.
    """
    main = (ROOT / 'crates' / 'plenora-database-cli' / 'src' / 'main.rs').read_text(encoding='utf-8')
    marker = 'const COMMAND_CATALOGUE'
    if marker not in main:
        raise RuntimeError('catalogo dei comandi del CLI non trovato')
    body = main[main.index('[', main.index(marker)):]
    body = body[: body.index('];') + 1]
    found = [(name, feature or 'sempre') for name, feature in re.findall(COMMAND_ENTRY, body)]
    if not found:
        raise RuntimeError('catalogo dei comandi del CLI vuoto')
    return sorted(found)
