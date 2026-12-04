# Changelog

## 13.2.1 — Non rilasciata

- Rinvio del lotto 13.2.0 chiuso: nessun letterale `DatabaseError { ... }` resta
  nei cinque provider fuori dai classificatori; gli ultimi nove (transazioni,
  pool, diagnostica di riga, decodifica) costruiscono l'errore con
  `DatabaseError::classified` e un `Verdict`. Esiti pubblici identici. Il
  rilascio costruisce wheel e CLI Linux due volte nell'immagine fissata e
  confronta i byte (vedi docs/RELEASE.md, «Costruzione riproducibile»); la
  prova a secco del rilascio parte da `workflow_dispatch`.

## 13.2.0 — 2026-12-03

- Lotto libreria, seconda parte (classi 3 e 6 della raccolta del 03/12):
  - **Una forma per gli errori classificati.** In core `Verdict` (categoria, retry, effetto
    remoto, messaggio) e `DatabaseError::classified(provider, fase, verdetto)`; i classificatori
    di PostgreSQL, Oracle, SQL Server, MySQL/MariaDB e Db2 costruiscono l'errore cosi' invece che
    con il letterale a dieci campi. Esiti pubblici identici (codici, categorie, assi, messaggi).
  - **Fatti delle chiavi in una lettura (PostgreSQL).** La collation non deterministica e il
    `NULLS NOT DISTINCT` dell'indice che prova le chiavi (regola K) si leggono con una query
    (`visibility::key_facts`) invece di due, nel preflight e nella transazione della scrittura.
  - **Feature del catalogo per il replace una volta per sessione (SQL Server).** La presenza di
    `sys.tables.ledger_type` e `sys.partitions.xml_compression` dipende dal server: si legge alla
    prima `Replace` della sessione e si riusa.
  - Dichiarati, non corretti: le riletture della regola R per batch (decisione contro il DDL
    concorrente), le letture del catalogo MySQL (colonne, indici, SRS, privilegi: cataloghi
    diversi) e Db2 (SYSCAT per tipo di operando), i predicati di fase mutante dei provider
    (PostgreSQL comprende `Finalize`, gli altri no: semantica propria), i letterali d'errore
    fuori dai classificatori.

## 13.1.0 — 2026-12-03

- Lotto libreria, prima parte (raccolta in C:/pg/piani/db-raccolta-libreria-03-12.md):
  - **Verifica unica dei batch Arrow.** Un batch di scrittura si valida per
    intero una volta sola, all'ingresso della facciata `write` di ogni
    provider (`arrow_validation::validated_input`, idempotente: gli stream che
    dichiarano `BatchStream::validated`, come l'host IPC, il binding Python e
    il runtime, non si riavvolgono). Spariscono le rivalidazioni a valle: negli
    stream di guardia (`RewriteStream`, `UniqueKeyStream`), in
    `RewriteGuard::check` e `UniqueInputKeys::admit`, nei cicli dei provider e
    nei percorsi diagnostici, in `ValidatedWriteArray::new` e nell'ispezione
    EWKB. Prima erano da cinque a sette per batch, piu' una per colonna. Il
    controllo d'uscita per consumer (CLI, Python, runtime) resta uno.
    `RewriteGuard::validation_only` e' ora una guardia vuota. Il rifiuto di
    uno schema diverso da quello dichiarato ha una sola casa
    (`write_support::validate_batch_schema`): fase `write`, stesso messaggio
    per ogni provider, senza l'attribuzione al provider.
  - **Una casa per ogni corpo doppio.** In core `write_support`
    (`create_table_sql` con il tratto `DdlColumn`, `target_has_unique_key`,
    `geometry_type_is_writable`, `mutation_kind`, `committed_outcome`),
    `write_admission::keep_interruption`, `portable::hex_upper`,
    `ReadDiagnosticsTracker::reject_conversion_defect_at` con il tratto
    `NamedColumn`; nei provider gli errori di preparazione e di provider in
    `error.rs` (MySQL, Oracle), il renderer una volta (PostgreSQL, SQL Server),
    `through_domains` una volta; `provider_name` quella di core in CLI e
    binding. Tolte le copie morte (`parameter_error` in MySQL, `prepare_error`
    in SQL Server, `ensure_end_local` nella CLI).
  - **Testkit fuori dal prodotto.** `plenora-database-testkit` e' una
    dev-dependency dei cinque provider: i suoi soli usi nel prodotto stanno
    sotto `cfg(test)`.
  - **La campagna SDK dice la causa.** Uno stage fallito registra classe e
    posizione dell'eccezione nel verdetto (`RuntimeError at scripts/...:riga`)
    e salva l'output catturato, con le credenziali redatte, nella cartella di
    diagnostica caricata dall'artifact.
  - Dichiarati e non corretti in questo lotto: le riletture del catalogo per
    sessione (decisioni di correttezza sul DDL concorrente) e i classificatori
    degli errori per provider (semantica pubblica provata dalle sonde live).

## 13.0.0 — 2026-12-02

- Processo di famiglia: un solo comando di qualifica
  (`python scripts/qualifica.py --solo-verifica`, verbale JSON, gruppi `rust`,
  `statici`, `windows`) al posto di `ci_locale.py` e `sweep.py`; quattro
  workflow (`ci.yml` su push e PR con qualifica, Windows e riferimenti live
  PostgreSQL e SQL Server; `notturno.yml` settimanale con coverage, fuzz,
  microbenchmark, supply-chain, politica delle dipendenze e campagne live;
  `lunghe.yml` a richiesta; `release.yml` dal tag `v<versione>` con CI e
  controlli settimanali sul commit, artefatti, SBOM, attestazioni e GitHub
  Release) al posto di ventiquattro. Tolti gli inventari derivati dal codice e
  i loro gate: registro degli ingressi Arrow e catalogo Arrow upstream,
  `docs/STATO.md`, `docs/loss-registry.md`, layout dei test, guardie del
  runner VM; il tetto del codice resta un numero. Il tag di rilascio e'
  `v<versione>` (prima `py-v<versione>`).
- L-DB2: opzioni Create del piano Rust su connessione prestata PostgreSQL per
  geometry(tipo, srid) dal contratto Arrow con CRS risolto EPSG, chiave primaria
  BIGINT identity (nome predefinito `id`), GIST e ANALYZE dopo la COPY, nella
  stessa transazione del chiamante. Default invariati; omonimie della identity
  e chiavi primarie concorrenti rifiutate prima di ogni effetto.

- Requisito L-DB1 aggiornato: PgBouncer >= 1.21, pooling in modo transazione,
  `max_prepared_statements > 0`. Le istruzioni preparate a livello di protocollo
  sono ammesse; non occorre un fork di tokio-postgres.
- I rifiuti riconosciuti delle istruzioni preparate producono
  `InvalidConfiguration` con identificatore `PG_PREPARED_STATEMENTS_REQUIRED`,
  senza riportare il messaggio del server. I due percorsi COPY completano
  Parse prima di costruire il sink.
- Connessione prestata (L-DB1): `scrivi_arrow` sulla `Transaction` del
  chiamante e `leggi_arrow` sul suo `Client`, con i codec, i limiti e il
  rapporto delle perdite del provider. Nessuna transazione aperta o chiusa e
  nessun `SET`; `search_path` che oscura `pg_catalog` e
  `session_replication_role` diverso da `origin` si rifiutano prima di ogni
  effetto. Prova live anche tramite PgBouncer 1.26 in modo transazione nel
  gate del riferimento. Dettagli in
  [connessione prestata](docs/connessione-prestata.md).

## 12.0.0 — 2026-11-15

- Rimozioni incompatibili: eliminati `PostgresProvider::default_secure` e la
  facciata Rust `plenora_database_core::query`; usare `Default` e `relational`.
- Eliminate le note delle release anteriori alla 11.0.0. Le prove correnti
  dei provider e gli avvisi delle dipendenze restano parte della qualifica.
- Contratti adottati allineati al pin di famiglia `38d68b402389855edbcecb7ce57c31e91282cb4e`;
  copie, digest e vettori aggiornati insieme ai checkout CI.
- Decisione del titolare del 15/11/2026: nessuna compatibilita con release
  Plenora precedenti; i protocolli condivisi ancora correnti richiedono
  coordinamento con i consumatori prima del ritiro.
- Guardie dell'IR relazionale contro definizioni parallele; sonde PostgreSQL
  e inventari MariaDB allineati alle superfici correnti dopo le rimozioni (#158).
- Sicurezza temporale B1–B3 (#159): timeout, keepalive e retry condividono
  un dominio positivo limitato a un giorno e deadline con somma controllata;
  Db2 converte il timeout senza fallback.
- Decoder temporali: PostgreSQL rifiuta TIME 24:00 senza trasformarlo in
  mezzanotte; SQL Server valida i campi wire prima del decoder, evitando
  panic su smalldatetime, avvolgimenti degli orari e sostituzioni degli offset.
  Oracle rifiuta il byte di lunghezza assente invece di restituire NULL.
- MySQL: fork vendorizzati di mysql_common e mysql_async, con licenze
  upstream conservate; rifiuto InvalidData dei formati temporali non
  supportati e delle lunghezze non canoniche, senza panic o perdita di byte,
  e aritmetica controllata nella conversione delle durate. L'anno 0 resta
  valido nel dominio 0..9999; date zero e giorni inesistenti restano rifiutati.
- Guardia temporale in CI contro conversioni infallibili e bypass dei decoder;
  guardie dei moduli, registro Arrow e budget del codice riallineati al delta.

## 11.0.0 — 2026-11-14

- Qualifica giro 3: proxy MySQL raggiunto con host e porta separati sulle
  superfici SDK/CLI, provati offline col driver reale e TLS verificato;
  consenso `write` trasportato nel JSON e rapporto letto dall'envelope.
  Fixture dei target PostgreSQL esistenti validate offline prima delle
  campagne. Nessun cambio di firma SDK: `mapping_policy` resta obbligatoria.

- Giro 2 della corsa finale: MySQL `double(255,30)` rifiuta anche i valori
  non identici dopo la ricomposizione binaria del server; nessun consenso
  abilita questa perdita non qualificata. Strict anticipa anche il rifiuto
  dei non finiti. Corretta la normalizzazione della stringa `NULL` in Extra
  delle tabelle temporanee. ORM legge le annotazioni differite di Python 3.14
  e conserva i tipi dei bind. Le campagne verificano i contratti registrati
  sui target esistenti senza sostituirli implicitamente dopo TRUNCATE.
- Correzioni della corsa finale: gli input PostgreSQL scalari legacy senza
  metadati non richiedono ownership per COMMENT; staging MySQL creato prima
  della transazione e ricontrollato sotto lock; confronto Create normalizzato
  per l'assenza di Extra nelle tabelle temporanee. Il ledger usa il proprio
  indice per confermare le celle senza riscansionare l'intero batch.
- Campagne e wheel offline ricevono fixture, DSN e binari espliciti; builder
  Db2 coerente con curl-minimal di UBI e registro avvisi rigenerato.

- **Python minimo 3.14**: SDK, ABI stabile dei wheel, CI, rilascio e campagne
  usano il minimo dichiarato in `.python-version`. Rimossi i fallback precedenti.
- PostgreSQL: protocollo versionato nel commento di colonna per conservare le
  mappe Arrow di schema e campo, con digest e verifica del descrittore fisico.
  Il commento umano resta integro. Il digest rileva corruzione accidentale,
  non autentica un proprietario SQL; cancellare tutti i prefissi rende la
  colonna indistinguibile da una sorgente legacy.
- **Cambio incompatibile imposto dalla qualifica geometrica:** dimensions
  unknown con SRID rifiuta prima degli effetti; un SRID presente soltanto nei
  valori richiede prevalidazione dell'intero input entro il budget. La modalita
  che richiederebbe staging prima di quella verifica rifiuta preventivamente.
  Nessuna conversione implicita in XY. Strict rifiuta le rappresentazioni
  geometriche che non si possono attestare identiche; le permissive richiedono
  consenso alla regola `pg.geometry.representation`. La regola A resta attiva.
- `read_loss` v1 distingue lettura aperta, completata, fallita e interrotta;
  viene conservato anche negli errori. Gli stream Python espongono
  `stream_state` e gli adattatori `ArrowStreamReader`/`AsyncArrowStreamReader`
  mantengono gli errori strutturati senza interpretare il testo di ArrowInvalid.
- DB-c / B-13: reader sync e async condividono stato e rilascio; EOF, errore
  e close rilasciano lo stream conservando il primo errore e il read_loss.
  Gli adapter C registrano anche gli errori locali di decoding. `aclose()`
  attende il rilascio async. Nella major 11 la cancellazione dell'adapter
  async espone PlenoraCancelledError con assi, invece di perdere lo stato
  in asyncio.CancelledError; il reader nativo conserva lo stato anche quando
  viene annullato direttamente il suo awaitable. I consumer C esterni possono
  ancora ricevere ArrowInvalid: lo stato della sorgente resta interrogabile.
- DB-a / B-07: il piano delle 15 proprieta governa conservazione, verifiche,
  proiezioni e regole. I metadati opzionali oltre 1 MiB per colonna o 16 MiB
  per operazione vengono omessi come chiavi intere, con localizzazione redatta
  (scope, campo, proprieta, digest della chiave, motivo e hop). Strict rifiuta
  prima degli effetti; il consenso 10.0.0 viene verificato sul valore realmente
  perso, senza autorizzare sulla sola previsione. ID e vincoli GEO-009 restano
  non sacrificabili; NUL, contratto incoerente e impossibilita di rappresentare
  anche il rapporto rifiutano. Profondita massima JSON del protocollo: 16.
- Il rapporto esecutivo con soggetti metadata usa la versione 4; i rapporti
  dei soli valori mantengono la versione 3. Le omissioni persistite usano
  `read_loss` v2, anche su tabelle vuote; le letture senza omissioni puntuali
  mantengono v1. Il dry run PostgreSQL espone `execution_loss` con valutazione
  e senza perdite effettive. Queste aggiunte e i nuovi campi/varianti Rust
  appartengono alla major 11.0.0. Regola A e comportamento strict dei valori
  restano invariati salvo i nuovi rifiuti geometrici prima silenziosi descritti
  sopra. La matrice Rust/CLI/SDK sync+async/runtime e le campagne B-13 sono
  predisposte; le prove offline non attestano la qualifica live.

- Apertura del percorso MySQL non-strict con consenso per valore comune a
  Rust (`LossConsent`), CLI (`--accept-loss`), Python sync/async
  (`accept_loss=True`) e `database.write@2` (`accept_loss`). MariaDB resta
  rifiutato. Strict, regola A e capability non cambiano.
- Preparazione MySQL con rischio v3 senza consenso implicito; gli errori
  conservano evaluation/effective. Warning Python soltanto per perdite
  committed; warning-as-error conserva l'outcome e vieta retry automatici.
- CLI `write`/`database-write-ipc`: dry-run del solo piano con rapporto,
  senza effetti. **Cambio incompatibile:** il risultato puo essere anche
  `dry_run`; i reader precedenti limitati a WriteOutcome devono aggiornarsi
  alla major 11 prima di usare questa opzione.
- MySQL permissive: trasformazioni temporali e zero negativo nei percorsi
  ammessi; float/double a precisione fissa e underflow conservativo restano
  chiusi anche con consenso. Create prevalida prima del DDL; i rapporti
  distinguono rollback DML, residuo DDL ed esito incerto.
- Campagne: inventari derivati dai sorgenti e confronto con i casi eseguiti;
  la matrice PostgreSQL include anche i test ignorati di conservazione e
  perdita metadata. Raccolta completa dopo i fallimenti, senza promuovere
  skip o fixture mancanti a qualifica. Nessuna capability promossa.
- Vettori comuni offline, test live delle superfici collegati alle tre major
  MySQL. Qualifica live e rilascio restano subordinati alle campagne finali.


- **Cambio incompatibile:** estensione del vocabolario chiuso del rapporto
  esecutivo v3; i reader 10.0.0 non accettano le nuove regole. Producer e reader
  devono essere aggiornati insieme. Il rapporto legacy v2 resta invariato.
- Fondazione comune per valutazione, attribuzione e consenso; i percorsi
  esistenti PostgreSQL e SQL Server conservano la contabilita dei budget.
  L'estensione del registro non costituisce qualifica o apertura di un provider.
