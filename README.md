# plenora-database-tools

Toolkit database multipiattaforma in Rust, con SDK Python e CLI, per
applicazioni, pipeline dati e workload geospaziali. Un unico modello
relazionale governa query, transazioni, mapping ORM-like, streaming Arrow e
comportamento dei provider.

Il progetto è costruito attorno a tre idee:

- i valori applicativi restano separati dagli statement tramite bind;
- una capability è disponibile soltanto quando una prova riproducibile la
  sostiene;
- ciò che un provider non ha qualificato fallisce prima dell'I/O, invece di
  degradare silenziosamente.

Le capability di ogni provider si leggono a runtime (`session.capabilities`,
`database-probe`); i conteggi dei test e dei gate stanno nel verbale di
`python scripts/qualifica.py --solo-verifica`.

## Cosa offre

| superficie | ruolo |
| --- | --- |
| Core relazionale | expression language immutabile, query e DML con bind separati, risultati tipizzati e transazioni esplicite |
| ORM-like | mapping dichiarativo sync/async, identity map, unit of work, relazioni, eager loading, concorrenza ottimistica, DDL e migrazioni a DAG |
| Data plane | lettura streaming e scritture bulk basate su Arrow |
| Spatial | metadati GeoArrow, geometrie WKB/EWKB, validazione CRS e operazioni spatial qualificate per provider |
| Graph | Cypher parametrizzato, mapping tipizzato, bulk e indici/vincoli per Apache AGE su PostgreSQL |
| SDK Python | API applicativa, lifecycle engine/session provider-neutral, stub PEP 561 e binding PyO3 |
| CLI | inspect, probe, read, write e diagnostica sugli stessi contratti del core |
| Runtime | Runtime Binding 2.0 transport-neutral per l'orchestrazione, con resolver posseduti dall'applicazione ([`docs/runtime.md`](docs/runtime.md)) |
| Assurance | contratti JSON Schema, golden test, fixture reali, matrici live, benchmark e fuzzing |

Il dettaglio dell'API Python, inclusi esempi sync/async e limiti dichiarati, è
nel [`README dello SDK`](crates/plenora-database-py/README.md).

## Contratto pubblico

La selezione normativa e il commit immutabile di `plenora-contracts` adottato
dal componente sono in
[`contracts/adoption-source.json`](contracts/adoption-source.json). Gli schemi
delle operazioni possedute da questo repository sono nel
[`bundle pubblico`](contracts/v2/public-operation-contracts.schema.json); il
gate black-box li confronta con quel pin in CI.
I controlli semantici caricati dallo stesso checkout verificano le capability
del CLI e il manifest di adozione prima della pubblicazione. I vettori del pin
che il componente esegue sono copiati byte per byte in
[`contracts/upstream`](contracts/upstream/source.json), con il loro SHA-256;
il gate rifiuta una copia diversa dal checkout o un vettore del pin senza
copia. Le deviazioni dal profilo sono dichiarate in `adoption-source.json`
accanto al pin, e il manifest le riporta. Il riesame delle differenze e in
[`contracts/ADOPTION.md`](contracts/ADOPTION.md). Le regressioni
del confine sono i gate `contratti/*` di `scripts/qualifica.py`; il generatore
del manifest applica gli stessi controlli nel workflow di release.
La mappa versionata della superficie Rust e prodotta dallo stesso catalogo in
[`public_contract.rs`](crates/plenora-database-core/src/public_contract.rs) e
viene compilata da un integration test che usa soltanto export pubblici.
Per allineare i consumer Rust ai tipi pubblici, vedere
[`Tipi Arrow nell'API Rust`](docs/arrow-rust.md) e
[`Driver SQL Server nell'API Rust`](docs/sqlserver-rust.md).
La release GitHub allega anche il sorgente immutabile del workspace: il crate
core dipende dal catalogo spatial versionato nel repository e non viene
pubblicato separatamente su un package index.

Il CLI espone discovery con `--version --format json` e
`capabilities --format json`; il binding runtime con
`RuntimeBinding::capabilities`. Nel SDK, `session.capabilities` descrive
l'artefatto secondo Capability Discovery 2.0; le misure del database connesso
sono disponibili separatamente in `session.provider_capabilities`.

## Come viaggiano i dati

Plenora distingue il percorso applicativo dal percorso bulk:

- query OLTP e ORM usano parametri tipizzati e restituiscono `Result`, righe o
  oggetti mappati;
- letture e scritture ad alto volume usano stream Arrow, senza convertire ogni
  riga in un oggetto intermedio;
- le geometrie viaggiano come WKB/EWKB con frame CRS e metadati GeoArrow,
  mantenendo il payload fuori dall'AST e dai messaggi di errore.

JSON non è il formato del data plane né il contratto interno fra i layer. Lo
SDK Python espone però un adattatore di ingresso: valida mapping, documenti
JSON e JSON Lines contro uno schema chiuso, poi produce oggetti ORM o batch
Arrow. Tipi, nullability e CRS vengono dichiarati prima di leggere i dati;
non sono inferiti dal payload.

```python
import plenora_database as p

ingress = p.JsonInput(
    p.JsonSchema(
        [
            p.JsonField("id", int),
            p.JsonField("name", str),
            p.JsonField(
                "shape",
                p.JsonGeometry(
                    srid=4326,
                    geometry_type="point",
                    encoding="ewkb",
                ),
            ),
        ]
    )
)

with open("places.jsonl", encoding="utf-8") as lines:
    session.copy_from(
        "app",
        "places",
        ingress.batches(lines),
        mapping_policy="compatible",
    )
```

Il file JSON Lines viene letto incrementalmente; ogni geometria GeoJSON viene
convertita al bordo in WKB/EWKB e il batch porta i metadata GeoArrow canonici.
La conversione produce batch incrementali; `copy_from` nel binding Python
li raccoglie in un buffer IPC completo prima della scrittura.
La forma async, la conversione verso modelli e i limiti operativi sono nel
[`README dello SDK`](crates/plenora-database-py/README.md#ingresso-json-tipizzato).

## Installazione Python

Scaricare il wheel adatto dalla
[GitHub Release](https://github.com/PlenoraETL/plenora-database-tools/releases)
e installare il file locale:

```bash
python -m pip install ./plenora_database-<version>-cp314-abi3-<platform>.whl
```

Gli asset ufficiali sono distribuiti soltanto tramite GitHub Releases. Il
workflow allega anche SBOM e attestazioni; non pubblica su package index.

Lo SBOM descrive l'unione dei grafi Cargo del workspace e del fuzz, i pin
Python degli ambienti di qualifica e i componenti rilevati negli artefatti.
Non attribuisce ogni dipendenza a ogni binario e non inventaria il sistema
operativo dell'utente. Il generatore e il controllo di copertura sono in
[`scripts/render_release_sbom.py`](scripts/render_release_sbom.py); anche il
preflight del workflow li esegue. I requisiti runtime Python vengono letti
dal METADATA dei wheel, separatamente dai pacchetti usati dai test.

Da sorgenti, per lo sviluppo:

```bash
pip install -r requirements-sdk-build.txt
cd crates/plenora-database-py
maturin develop --release
python -c "import plenora_database as p; print(p.version())"
```

Versioni Python supportate, modalità di build e particolarità del wheel Db2
sono mantenute nel [`README dello SDK`](crates/plenora-database-py/README.md#install).

## Quickstart Core

L'`Engine` è longevo e condivisibile; ogni request o task apre la propria
sessione. Gli statement sono oggetti immutabili e i valori rimangono nei bind.

```python
import os

import plenora_database as p

accounts = p.table("accounts", "id", "name", schema="app")
statement = (
    p.select(accounts.c.id, accounts.c.name)
    .select_from(accounts)
    .where(accounts.c.id == p.bind("account_id", p.BindType.INTEGER))
)

engine = p.engine_from_url(os.environ["PLENORA_DATABASE_DSN"])
try:
    with engine.session() as session:
        account = session.execute(
            statement,
            {"account_id": 7},
        ).one_or_none()
finally:
    engine.close()
```

Per un esempio completo con repository e lifecycle sync/async, vedere
[`core_v3_repository.py`](crates/plenora-database-py/examples/core_v3_repository.py).

## Integrazione applicativa

La superficie applicativa mantiene l'Engine longevo e rende espliciti
configurazione, sessione per request, diagnostica e telemetria:

```python
import os

import plenora_database as p

engine = p.engine_from_url(os.environ["DATABASE_URL"])
report = p.probe_engine(engine)
assert report.healthy
```

Per ASGI/FastAPI si usa un `AsyncEngine`: `DatabaseASGIMiddleware` inserisce
una sessione in `scope["state"]["database"]`, mentre
`session_dependency(engine)` restituisce una dependency async generator. Gli
hook `instrument_engine` sono opt-in e aggiungono agli span soltanto provider,
nome operazione, durata ed esito: SQL, parametri e DSN non vengono raccolti.

Il diff schema relazionale e quello AGE sono fail-closed: un'operazione
rischiosa richiede approvazione esplicita e un'osservazione non misurata non
viene trasformata in un fatto.

## Quickstart ORM-like

Il mapping dichiarativo riusa le stesse `Table`, `Column`, espressioni e
transazioni del Core. La sessione ORM possiede una transazione: il context
manager esegue flush e commit in uscita normale e rollback in caso di errore.

```python
import os

import plenora_database as p


class Account(p.DeclarativeBase):
    __tablename__ = "accounts"
    __schema__ = "app"

    id: p.Mapped[int] = p.mapped_column(primary_key=True)
    name: p.Mapped[str] = p.mapped_column(nullable=False)
    version: p.Mapped[int] = p.mapped_column(version=True)


with p.engine_from_url(os.environ["PLENORA_DATABASE_DSN"]) as engine:
    with engine.session() as core_session:
        with p.OrmSession(core_session) as orm:
            account = orm.get(Account, 7)
            if account is None:
                orm.add(Account(id=7, name="Ada"))
            else:
                account.name = "Grace"
```

La stessa mappatura è utilizzabile con `AsyncOrmSession`. Relazioni, loader,
chiavi composite, default generati, schema lifecycle e limitazioni puntuali
sono documentati nella sezione
[`ORM-like dichiarativo sync e async`](crates/plenora-database-py/README.md#orm-like-dichiarativo-sync-e-async).

### Geometrie mappate

Una colonna ORM geometrica dichiara esplicitamente SRID, dimensioni, semantica
e, quando serve, tipo concreto:

```python
import plenora_database as p


class Place(p.DeclarativeBase):
    __tablename__ = "places"

    id: p.Mapped[int] = p.mapped_column(primary_key=True)
    shape: p.Mapped[p.SpatialReference] = p.mapped_column(
        p.Geometry(srid=4326, geometry_type="Point"),
        nullable=False,
    )
```

Il supporto spatial non viene generalizzato per somiglianza fra dialetti: la
connessione pubblica le capability effettive del server raggiunto e i percorsi
non qualificati restano chiusi.

## Architettura

```text
SDK Python / CLI / API Rust
            |
            v
    IR relazionale canonico
            |
            v
 validazione contratto + capability
            |
            v
 lowering e bind del provider
            |
            v
 PostgreSQL / MySQL / MariaDB / SQL Server / Oracle / Db2
```

L'ORM-like è un layer applicativo sopra lo stesso IR; non introduce un secondo
linguaggio SQL. Arrow resta il percorso dedicato ai flussi tabellari e
geospaziali di volume, mentre query e ORM coprono il lavoro OLTP.

Le capability dipendono anche dal server concreto, dalle estensioni installate
e dalla piattaforma. Per questo la fonte non è una tabella copiata qui:

- `session.provider_capabilities` e `database-probe` descrivono il target
  realmente raggiunto a runtime;
- `session.capabilities` descrive la superficie pubblica dell'artefatto.

## Confini intenzionali

Plenora non promette parità indistinta con SQLAlchemy. Pubblica una superficie
ORM-like verificata e lascia chiuso ciò che non possiede ancora una prova. In
particolare, l'I/O delle relazioni non è mai implicito: il caricamento avviene
con una richiesta esplicita o con un loader dichiarato nella query.

I limiti precisi e aggiornati vivono accanto all'implementazione e agli stub
nel [`README dello SDK`](crates/plenora-database-py/README.md#limitazioni).

## Orientarsi nel repository

| serve | sta in |
| --- | --- |
| guida completa dello SDK Python | [`crates/plenora-database-py/README.md`](crates/plenora-database-py/README.md) |
| contratto pubblico | [`contracts/v2/`](contracts/v2/README.md) |
| uso dei fixture e operazioni locali | [`docs/operativo.md`](docs/operativo.md) |
| benchmark e relativi harness | [`benchmarks/README.md`](benchmarks/README.md) |
| qualifica MariaDB | [`docs/mariadb/`](docs/mariadb/ARCHITETTURA.md) |
| regole non negoziabili del repository | [`AGENTS.md`](AGENTS.md) |
| motivazione storica delle decisioni | `git log` |

## Costruire

Il workspace usa la toolchain fissata in `rust-toolchain.toml`.

```powershell
cargo build --workspace --all-features
cargo build --release --package plenora-database-cli --all-features
```

Il secondo comando produce il CLI `plenora-database`. I wheel Python e gli
archivi CLI li costruisce il rilascio dal tag (`.github/workflows/release.yml`).

## Cosa fa girare le prove

Un solo comando, in locale e in CI:

```powershell
python scripts\qualifica.py --solo-verifica
```

Il piano e' dichiarato in `scripts/piano_gate.py`: suite Rust non live
(`cargo test --workspace -- --skip live_`), fmt, clippy pedantic e anti-panic,
matrice delle feature del CLI, fork Oracle e consumatore del fork, contratti
contro il pin di plenora-contracts (black-box, vettori `arrow-data-v1`,
vettori runtime), typing e suite offline dello SDK sul wheel appena costruito,
i self-test dei gate e i controlli statici (`scripts\check_docs.py`,
`scripts\check_comments.py`, pin e politica delle dipendenze, avvisi dei crate,
tetto del codice). Il verbale JSON sta in `target/qualifica/<istante>/`:
`verde`, `rosso`, oppure `da CI/VM` per i gate che qui non girano, con il
workflow che li esegue. `--gruppo rust|statici|windows` restringe la corsa,
`--gate <nome>` esegue un gate; `--rigenera` aggiorna i soli derivati ammessi.

I workflow sono quattro:

| workflow | quando | cosa |
| --- | --- | --- |
| `ci.yml` | push su `main`, pull request | `qualifica` su Linux, gruppo `windows`, riferimenti live PostgreSQL (con hardening TLS) e SQL Server |
| `notturno.yml` | settimanale, a mano | coverage (Rust, binding, SDK), fuzz, microbenchmark, `scripts\check_cargo_deny.py` (`cargo deny check` in Docker), politica delle dipendenze, campagne live AGE, MySQL, MariaDB, matrici PostgreSQL e SQL Server, sessione, sonde SRID/operandi/scritture, campagna SDK |
| `lunghe.yml` | a mano, prima di un rilascio | matrice MySQL, Db2, Oracle, sonde scritture SQL Server/Oracle/Db2, prestazioni |
| `release.yml` | tag `v<versione>` | identita' del tag, CI e controlli settimanali sul commit, wheel Linux/Windows/Db2 e CLI con avvisi, SBOM, attestazioni, GitHub Release |

I gate live avviano le proprie fixture Compose e valgono per il provider che
nominano: un risultato verde su un database non qualifica gli altri. Da locale
si lanciano uno per uno:

```powershell
python scripts\check_mysql_reference.py     # gate MySQL live
python scripts\check_postgres_reference.py  # gate PostgreSQL live
python scripts\check_age_reference.py       # gate AGE 1.7.0 / PostgreSQL 18 live
python scripts\check_sqlserver_reference.py # gate SQL Server live
python scripts\check_oracle_reference.py    # gate Oracle Database Free full live
python scripts\check_db2_reference.py       # gate IBM Db2 LUW live
python scripts\check_sdk_campaign.py        # wheel + fixture relazionali e AGE
python scripts\sonde_srid_server.py --server mariadb --riferimenti
python scripts\sonde_operandi_server.py --server oracle --riferimenti
```

I singoli runner presuppongono il proprio fixture gia' healthy; le campagne e
i workflow gestiscono l'intero ciclo di vita Compose, con un progetto e volumi
dedicati per provider.

### Coverage

Il job `coverage-rust` e il job `coverage-python` di `notturno.yml` misurano le
tre superfici indipendenti: codice Rust di prodotto con la suite workspace
non-live, binding nativo PyO3 e SDK Python, le ultime due importando la wheel
costruita dal job. `scripts/coverage_budget.json` contiene le soglie minime e i
sorgenti di ogni superficie; `scripts/check_coverage.py` le applica in modo
fail-closed. Il denominatore Rust esclude solo testkit, binding misurato a
parte, il codice vendorizzato e specifici moduli `#[cfg(test)]`. La branch
coverage e' vincolante per l'SDK Python; con la toolchain Rust fissata
richiederebbe nightly e non fa parte del gate Rust. I test live qualificano
soltanto il provider nominato dal proprio workflow.

## Regole che non cambiano

- una capability resta `false` finché non esiste una prova riproducibile che
  la sostiene; un gate saltato non è un gate passato;
- una modifica incompatibile del contratto richiede una nuova major;
- i documenti non duplicano fatti del codice: li generano oppure rimandano
  alla fonte;
- gli errori pubblici non includono valori di celle, righe, DSN, token o SQL
  bindato;
- un gate nuovo entra in un workflow che viene realmente eseguito.

Le regole complete sono in [`AGENTS.md`](AGENTS.md).

## Licenza

Software proprietario. I termini sono in [`LICENSE`](LICENSE).

Gli avvisi dei crate Rust viaggiano negli archivi CLI, nei wheel e nel
sorgente di release. Raccolta offline, confezionamento e controllo degli
artefatti sono descritti in [`docs/RELEASE.md`](docs/RELEASE.md).

## Scritture Arrow: rapporto e consenso

La 11.0.0 estende a MySQL il consenso per valore delle
superfici Rust, CLI, SDK sync/async e runtime. MariaDB resta escluso.
Strict MySQL e regola A non cambiano. Le regole e i rifiuti indipendenti sono nel
registro generato; l'apertura del percorso non attesta la qualifica live,
che richiede la matrice sul ref finale. I reader 10.0.0 non comprendono gli
ID MySQL: aggiornare producer e reader insieme alla major 11.

La 10.0.0 distingue il rischio del piano dalla perdita effettiva nei writer
PostgreSQL e SQL Server. Il rischio resta nel rapporto e, nelle policy
`compatible`, `lossy` e `native`, non richiede consenso: ogni valore consumato
viene controllato prima dell'invio. Se cambierebbe, serve consenso esplicito,
anche se la regola ha severità Warning. Il default nega: Rust puro usa
`LossConsent::Deny` (`LossConsent::Accept` per consentire), CLI `--accept-loss`,
SDK sync/async `accept_loss=True`, runtime `accept_loss: true`.
Strict, chiavi e rifiuti di formato, range, ammissione e capacità restano
vincolanti. Il consenso non apre MariaDB, Db2 o Oracle. I profili `chunk_committed`
e `best_effort_ddl` non-strict sono rifiutati senza consenso prima degli effetti;
il consenso non rende disponibile un profilo non qualificato.

PostgreSQL non tronca mai testo, neppure spazi finali oltre capacità o con
consenso. Il bulk TDS di SQL Server rifiuta testo e binario oltre capacità anche
con consenso. SQL Server Prepared, nei percorsi ammessi e con consenso,
altera i valori e dichiara le trasformazioni nel rapporto.

Nei writer migrati, WriteOutcome v3 contiene in `loss_report`
ExecutionLossReport v3 per i valori o v4 quando include soggetti metadata:
`risk` descrive il piano; `evaluation` registra i valori controllati e quelli
che cambierebbero; `effective` distingue `committed` da `uncertain`.
Le perdite confermate si pubblicano solo dopo commit confermato. Un rollback
confermato lascia `effective` vuoto e conserva `evaluation`; un esito ignoto
non diventa un commit. `basis: conservative` conta valori trattati come perdita,
non alterazioni provate. Il conteggio dei valori è per cella sorgente e regola: sommare
regole diverse non dà il numero di celle uniche. NULL e input vuoto non
richiedono consenso per il solo rischio dei valori; una perdita di metadata
può invece richiederlo anche su una tabella vuota.
Un dry-run descrive una preparazione distinta, non misura la futura scrittura.
Il perimetro è il mapping Arrow qualificato, non il confronto universale con
trigger, default, funzioni o SQL nativo.

Regole e predicati sono nella [tabella generata](docs/loss-registry.md).
Per schema, compatibilità legacy ed esempi vedere i [contratti](contracts/v2/README.md);
per invocazioni e migrazione vedere le [schede CLI](docs/cli-write.md),
il [README Python](crates/plenora-database-py/README.md#bulk-write-arrow)
e la [guida operativa](docs/operativo.md#scritture-arrow-rapporto-e-consenso).
Il binding `database.write@2` richiede adozione anche in runtime-tools:
catalogo, `accept_loss` e WriteOutcome v3; vedere [runtime](docs/runtime.md).

Il minimo Python e dichiarato in `.python-version`;
il gate `scripts/check_python_version.py` verifica packaging, CI e campagne.
