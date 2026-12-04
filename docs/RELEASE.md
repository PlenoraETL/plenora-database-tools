# Avvisi Rust nella distribuzione

La licenza del prodotto resta il testo di famiglia in [`LICENSE`](../LICENSE).
Gli avvisi dei terzi sono separati, per crate e versione, con i copyright e
i NOTICE del pacchetto originale; un identificatore SPDX non li sostituisce.

Il precedente adottato e `plenora-IO-tools@9795e79`. L'inventario per profilo
(crate, testi, impronte, input Cargo) non e versionato: `scripts/avvisi_crate.py`
lo deriva dal grafo in `avvisi-crate/` e il rilascio lo passa come artefatto ai
job che confezionano e a quelli che verificano gli archivi senza Cargo. Versionate
restano le decisioni: i testi supplementari con provenienza e le ragioni dei
crate senza testo, in
[`avvisi-crate-dichiarati.json`](../assurance/registries/avvisi-crate-dichiarati.json)
(regola di famiglia del 05/12/2026: niente registri derivati dal codice).

## Raccolta e gate

```sh
python scripts/avvisi_crate.py                 # deriva in avvisi-crate/ e verifica
python scripts/avvisi_crate.py --solo-registro # verifica un inventario gia' derivato
python scripts/test_avvisi_crate.py
```

La raccolta usa esclusivamente `cargo metadata/tree --offline --locked`, la
cache Cargo e i fork del workspace. `cargo tree` seleziona il prodotto e il
target, con archi `normal,no-proc-macro`: esclude sviluppo, build e macro host.
Il grafo e quello delle feature di release definite nello script, non la
risoluzione unificata di tutto il workspace. E una copertura conservativa
dei crate runtime: non pretende di misurare quali funzioni sopravvivono a LTO.
I crate del prodotto sono riconosciuti tramite `workspace_members`; il fork
Oracle e quello ODBC, esclusi dal workspace, conservano i propri avvisi upstream.

Il fork `odbc-api` e approvato dal titolare. Motivazione e criterio di rientro
sono accanto alla dipendenza in [`Cargo.toml`](../Cargo.toml). Il delta esatto
rispetto al pacchetto 29.0.0 e dichiarato nel
[registro del fork](../assurance/registries/odbc-api-fork.json): la
[guardia](../scripts/check_odbc_fork.py) controlla ogni file, incluse aggiunte
e rimozioni, e confronta anche la cache upstream quando disponibile.
`scripts/qualifica.py` esegue la guardia e il suo self-test; il confronto con la cache
si richiede localmente con `--require-upstream`. Un nuovo vendoring richiede
la revisione del delta, non una lista di file liberamente modificabili.

La raccolta include LICENSE/LICENCE, NOTICE, COPYING, COPYRIGHT, UNLICENSE
anche nelle sottodirectory e il `license-file`. Le impronte SHA-256
normalizzano CRLF, affinche il checkout Windows non alteri il risultato.
Un aggiornamento non elimina automaticamente testi obsoleti: il gate li
segnala e richiede la revisione del delta. I testi supplementari devono avere
provenienza e impronta; quelli recuperati dal precedente locale conservano
anche commit e blob registrati li.

`missing_reason` registra una lacuna della cache, **non un'esenzione**: il
gate e il confezionamento dei profili interessati falliscono. Non viene
inventato un copyright e non si conclude che upstream non abbia una licenza
solo perche il pacchetto locale non la contiene. Per risolvere una lacuna
occorre acquisire il testo della versione precisa, registrare fonte e SHA-256
e rigenerare. Nessun comando di questi script scarica testi dalla rete.

## Confezionamento

```sh
python scripts/licenze_artefatto.py --profile cli-linux --binary "target/release/plenora-database" dist/plenora-database-linux-x86_64.zip
python scripts/licenze_artefatto.py --profile wheel-linux dist/example.whl
python scripts/check-licenze-artefatto.py --profile wheel-linux dist/example.whl
```

I nomi dei profili effettivi sono nel registro. I CLI vengono distribuiti in
zip, insieme a `LICENSE` e `LICENSES/crate-rust/`; i wheel portano gli stessi
file sotto `plenora_database/` e un RECORD ricalcolato. L'archivio sorgente
prodotto da `git archive` riceve l'unione dei profili (`--profile source`).
Il confezionamento verifica il risultato, preserva il payload nativo e
rifiuta input Cargo diversi da quelli registrati.

Il controllo legge il contenuto finale e lo confronta con il registro esterno
al pacchetto, incluse le impronte di ogni testo e la licenza del prodotto.
Eliminare insieme un crate e la sua voce di CRATE.json non aggira il gate.
Le regressioni esercitano anche NOTICE mancanti, testi alterati, RECORD,
licenza del prodotto e archivio sorgente. Le build e i gate di rilascio sono
in [`release.yml`](../.github/workflows/release.yml); la CI ordinaria
esegue lo stesso gate dopo avere popolato la cache con `cargo fetch --locked`.

Una build `maturin` invocata direttamente produce un wheel intermedio: prima
di distribuirlo va eseguito il confezionamento qui sopra. I runner SDK, Oracle
e Db2 lo eseguono prima di installare o qualificare il wheel.

## Costruzione riproducibile

Gli artefatti Linux di release (wheel manylinux_2_34 cp314-abi3 e CLI) si
costruiscono con `Dockerfile.release`: immagine `manylinux_2_34` fissata per
digest, compilatore 1.98.1, maturin 1.16.0, `SOURCE_DATE_EPOCH` dalla data del
commit, `--remap-path-prefix` e strip dei simboli. `scripts/costruzione_riproducibile.py --doppia`
costruisce due volte senza cache e pretende gli stessi nomi e gli stessi byte:
lo fa la prova a secco (`workflow_dispatch`); sul tag il job `build linux-x86_64`
costruisce una volta con la stessa immagine e gli stessi flag, quindi pubblica
byte che la prova ha gia' saputo ricostruire (regola del 05/12: la prova non si
ripaga a ogni release). La wheel
Db2 e gli artefatti Windows restano costruiti una volta sui runner e attestati:
non sono dichiarati riproducibili. Regola di famiglia (04/12/2026).

## Prova a secco del rilascio

`Rilascio dal tag` parte anche a mano (`workflow_dispatch`, dal ramo scelto):
stessi job di identita', CI, controlli e costruzione, con la versione del
workspace al posto del tag. Sul dispatch non si attesta e non si pubblica:
gli asset composti restano nell'artefatto `prova-a-secco-<versione>` del run.
E' il modo di provare il percorso di rilascio prima di spingere il tag; un
rosso qui e' un difetto del processo trovato senza bruciare un tag.
