//! Interfacce asincrone comuni implementate dai provider database.

use crate::arrow::{RecordBatch, SchemaRef};
use crate::capabilities::ProviderCapabilities;
use crate::loss::LossReport;
use crate::outcome::WriteOutcome;
use crate::plan::{Operation, ProviderKind, ReadOperation, WriteOperation};
use crate::relational::QueryOperation;
use crate::resource::{ResourceBudget, ResourceLease};
use crate::transaction::{TransactionOptions, TransactionScope};
use crate::CancellationToken;
use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::any::Any;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

/// Modello Oracle usato per convertire bind RFC 3339 in modo indipendente da
/// `NLS_TIMESTAMP_TZ_FORMAT`.
pub const ORACLE_TIMESTAMP_TZ_FORMAT_MODEL: &str = "YYYY-MM-DD\"T\"HH24:MI:SS.FFTZH:TZM";

pub type ProviderFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for SecretString {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SecretString([REDACTED])")
    }
}

pub trait SecretResolver: Send + Sync {
    fn resolve<'a>(&'a self, connection_ref: &'a str) -> ProviderFuture<'a, SecretString>;
}

pub trait BatchStream: Send {
    /// Snapshot della qualifica dei metadati; None significa non misurato.
    fn read_loss(&self) -> Option<crate::read_loss::ReadLossReport> {
        None
    }

    fn schema(&self) -> SchemaRef;

    /// Produce il prossimo batch, rispettando il `CancellationToken`.
    ///
    /// Il token e obbligatorio nella firma del trait. Le implementazioni
    /// devono consultarlo prima e durante l'attesa di dati
    /// dal server (tipicamente via `tokio::select!` fra la fetch e
    /// `cancellation.cancelled()`), in modo che un consumer possa
    /// interrompere read lunghi in flight.
    ///
    /// Ritorna `Ok(None)` a fine stream, `Ok(Some(batch))` per un batch,
    /// `Err(_)` per errore (incluso `ErrorCategory::Cancelled` se il token
    /// è cancellato).
    fn next_batch<'a>(
        &'a mut self,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Option<RecordBatch>>;

    /// Numero di righe sorgente che lo stream si impegna a produrre.
    ///
    /// Solo la sorgente conosce la dimensione dell'input: senza questa
    /// dichiarazione la scrittura non può partizionare l'input fra righe
    /// rifiutate, annullate e mai tentate, e non pubblica diagnostica
    /// row-scoped invece di stimarla.
    fn declared_input_rows(&self) -> Option<u64> {
        None
    }

    /// Politica di pubblicazione degli esempi row-scoped della sorgente.
    fn row_diagnostics_policy(&self) -> crate::row_diagnostics::RowDiagnosticsPolicy {
        crate::row_diagnostics::RowDiagnosticsPolicy::default()
    }

    /// `true` se ogni batch prodotto ha gia' passato
    /// [`crate::arrow_validation::validate_batch`]: lo dichiara chi valida
    /// all'ingresso (host IPC, binding Python, [`crate::arrow_validation::validated_input`])
    /// e lo propagano gli stream che incapsulano un ingresso validato. La
    /// facciata di scrittura dei provider avvolge solo gli stream che non lo
    /// dichiarano: un batch si valida una volta sola lungo il percorso.
    fn validated(&self) -> bool {
        false
    }
}

/// Valore bindato.
///
/// Viaggia nei documenti di controllo (letterali dell'AST portable,
/// `PARAMETERS.json`), quindi rifiuta le chiavi sconosciute sia accanto a
/// `type`/`value` sia dentro le varianti a struttura.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ParameterValue {
    Bool(bool),
    I32(i32),
    I64(i64),
    F64(f64),
    String(String),
    Bytes(Vec<u8>),
    Date(String),
    Timestamp(String),
    TimestampTz(String),
    Decimal(String),
    Uuid(String),
    /// Valore utente destinato al database. Ai confini JSON di CLI e SDK i
    /// membri duplicati sono rifiutati ricorsivamente prima di costruire il
    /// `Value`: anche il dato utente deve essere esatto per costruzione.
    Json(Value),
    Wkb {
        bytes: Vec<u8>,
        srid: Option<u32>,
        dimensions: crate::geometry::Dimensions,
        semantics: crate::geometry::SpatialSemantics,
    },
    /// Valore di un tipo `ENUM` provider-specific. `type_name` preserva la
    /// semantica (es. `"mood_enum"`) così il consumer può discriminare
    /// senza affidarsi al solo `label`.
    Enum {
        type_name: String,
        label: String,
    },
    Null {
        type_name: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ParameterBag(BTreeMap<String, ParameterValue>);

impl ParameterBag {
    #[must_use]
    pub const fn new(values: BTreeMap<String, ParameterValue>) -> Self {
        Self(values)
    }

    #[must_use]
    pub fn get(&self, name: &str) -> Option<&ParameterValue> {
        self.0.get(name)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &ParameterValue)> {
        self.0.iter()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionInfo {
    pub provider: ProviderKind,
    pub server_version: String,
    pub connection_identity: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub operation: String,
    pub document: Value,
}

pub struct PreparedWrite {
    pub operation: WriteOperation,
    pub input_schema: SchemaRef,
    pub loss_report: LossReport,
    pub budget: ResourceBudget,
    pub operation_lease: ResourceLease,
    pub columns_lease: ResourceLease,
    driver_state: Option<Box<dyn Any + Send>>,
    pub(crate) execution_loss: Option<crate::execution_loss::ExecutionLossReport>,
}

impl PreparedWrite {
    #[must_use]
    pub fn new(
        operation: WriteOperation,
        input_schema: SchemaRef,
        loss_report: LossReport,
        budget: ResourceBudget,
        operation_lease: ResourceLease,
        columns_lease: ResourceLease,
    ) -> Self {
        Self {
            operation,
            input_schema,
            loss_report,
            budget,
            operation_lease,
            columns_lease,
            driver_state: None,
            execution_loss: None,
        }
    }

    /// Associa al contratto pubblico il piano preparato opaco del driver.
    ///
    /// Lo stato non attraversa serializzazione o binding: vive esclusivamente
    /// tra `Provider::prepare_write` e `Provider::write`.
    #[must_use]
    pub fn with_driver_state<T: Any + Send>(mut self, state: T) -> Self {
        self.driver_state = Some(Box::new(state));
        self
    }

    /// Associa il piano esecutivo di un writer migrato; non contiene consenso.
    #[must_use]
    pub fn with_execution_loss(
        mut self,
        report: crate::execution_loss::ExecutionLossReport,
    ) -> Self {
        self.execution_loss = Some(report);
        self
    }

    /// Rischio congelato del piano, senza misura dei valori futuri.
    #[must_use]
    pub const fn execution_loss(&self) -> Option<&crate::execution_loss::ExecutionLossReport> {
        self.execution_loss.as_ref()
    }

    /// Consuma lo stato preparato se appartiene al driver atteso.
    pub fn take_driver_state<T: Any + Send>(&mut self) -> Option<T> {
        let state = self.driver_state.take()?;
        match state.downcast::<T>() {
            Ok(state) => Some(*state),
            Err(state) => {
                self.driver_state = Some(state);
                None
            }
        }
    }
}

pub trait Provider: Send + Sync {
    /// Esegue un piano con consenso separato dalla policy e conserva il rapporto.
    /// Anche il percorso a due fasi richiede un consenso esplicito.
    fn write_with_consent<'a>(
        &'a self,
        secret: &'a SecretString,
        prepared: PreparedWrite,
        input: Box<dyn BatchStream>,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,
        accept_loss: bool,
    ) -> ProviderFuture<'a, WriteOutcome> {
        Box::pin(crate::prepared_execution::execute(
            prepared,
            accept_loss,
            move |prepared, consent| {
                self.write(secret, prepared, input, budget, cancellation, consent)
            },
        ))
    }

    fn kind(&self) -> ProviderKind;

    fn test_connection<'a>(
        &'a self,
        secret: &'a SecretString,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, ConnectionInfo>;

    fn probe_capabilities<'a>(
        &'a self,
        secret: &'a SecretString,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, ProviderCapabilities>;

    fn inspect<'a>(
        &'a self,
        secret: &'a SecretString,
        operation: &'a Operation,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Inspection>;

    fn read<'a>(
        &'a self,
        secret: &'a SecretString,
        operation: &'a ReadOperation,
        parameters: &'a ParameterBag,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Box<dyn BatchStream>>;

    fn query<'a>(
        &'a self,
        _secret: &'a SecretString,
        _operation: &'a QueryOperation,
        _parameters: &'a ParameterBag,
        _budget: &'a ResourceBudget,
        _cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Box<dyn BatchStream>> {
        Box::pin(async move {
            Err(crate::DatabaseError::unsupported(
                self.kind(),
                crate::ErrorPhase::Prepare,
                "query AST non supportata dal provider",
            ))
        })
    }

    /// Prepara un bulk write plan-based su input Arrow.
    ///
    /// Coppia con [`Self::write`] per il pattern:
    /// `prepare_write` → validazione schema + preflight + lease risorse,
    /// `write` → esecuzione streaming del `BatchStream` (COPY/INSERT bulk).
    ///
    /// Caso d'uso: import massivo, ETL, materializzazione MV — quando il
    /// dato è già in `RecordBatch` Arrow e serve throughput. Per DML riga
    /// per riga (INSERT/UPDATE/DELETE con RETURNING, UPSERT) usa il path
    /// OLTP: [`TransactionScope`] +
    /// [`portable`](crate::portable) + [`facade`](crate::facade).
    fn prepare_write<'a>(
        &'a self,
        secret: &'a SecretString,
        operation: &'a WriteOperation,
        input_schema: SchemaRef,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, PreparedWrite>;

    /// Esegue il bulk write preparato via [`Self::prepare_write`].
    /// Consuma il `BatchStream` di input in streaming.
    ///
    /// Un `Ok` non e un successo: un commit senza conferma arriva come esito
    /// con `status` `outcome_unknown` e la sua `recovery`. Chi lo consegna a
    /// un'altra superficie passa da [`WriteOutcome::settle`], che lascia
    /// passare soltanto `committed`; chi lo consuma in Rust legge `status`.
    ///
    /// [`WriteOutcome::settle`]: crate::outcome::WriteOutcome::settle
    fn write<'a>(
        &'a self,
        secret: &'a SecretString,
        prepared: PreparedWrite,
        input: Box<dyn BatchStream>,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,

        consent: crate::loss::LossConsent,
    ) -> ProviderFuture<'a, WriteOutcome>;

    /// Apre una transazione applicativa multi-statement.
    ///
    /// Il default restituisce `Unsupported`: devono sovrascriverla soltanto i
    /// provider che pubblicano
    /// [`TransactionCapabilities::scope`](crate::capabilities::TransactionCapabilities::scope)
    /// pari a [`TransactionScope::Transaction`](crate::capabilities::TransactionScope::Transaction).
    ///
    /// Non esiste una capability `application_oltp`: `APPLICATION_OLTP_V1` e un
    /// *profilo di conformita* (vedi [`crate::conformance`]), cioe un insieme di
    /// capability richieste dichiarato fuori dalla libreria e verificato da
    /// [`check_profile`](crate::conformance::check_profile) su evidence live.
    /// Un profilo si supera, non si pubblica nel documento capability.
    ///
    /// Non si ridefinisce: delega a [`Self::open_transaction`] nel punto
    /// obbligato dello SQL del chiamante ([`crate::caller_sql`]), che dopo
    /// l'invio non dichiara mai `none`. Una prova d'inventario verifica che
    /// nessun adapter lo ridefinisca.
    fn begin_transaction<'a>(
        &'a self,
        secret: &'a SecretString,
        options: &'a TransactionOptions,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Box<dyn TransactionScope>> {
        self.open_transaction(secret, options, budget, cancellation)
    }

    /// Apre una transazione protetta anche per chi usa direttamente questo
    /// ingresso. Ogni adapter passa da [`crate::caller_sql::open_transaction`].
    fn open_transaction<'a>(
        &'a self,
        _secret: &'a SecretString,
        _options: &'a TransactionOptions,
        _budget: &'a ResourceBudget,
        _cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Box<dyn TransactionScope>> {
        Box::pin(async move {
            Err(crate::DatabaseError::unsupported(
                self.kind(),
                crate::ErrorPhase::Prepare,
                "transaction scope non supportato dal provider",
            ))
        })
    }

    /// Esegue una o più statement DDL **fuori transazione** (autocommit).
    ///
    /// Escape hatch per statement che il DB non consente in transazione:
    /// tipico `CREATE INDEX CONCURRENTLY` (`PostgreSQL`), `VACUUM`, alcuni
    /// `ALTER SYSTEM`. Il consumer target è un migration tool esterno
    /// (refinery, sqlx-migrate) che orchestra l'evoluzione schema.
    ///
    /// # Rischi
    ///
    /// Nessuna semantica transazionale: se lo statement fallisce a metà,
    /// il chiamante deve verificare lo stato del DB fuori banda. Un errore
    /// dopo l'invio ha effetto ignoto, mai `none` ([`crate::caller_sql`]):
    /// un batch o una procedura possono aver fatto commit prima di fallire.
    ///
    /// Non si ridefinisce: delega a [`Self::run_ddl`], gia protetto.
    ///
    /// # Governance
    ///
    /// `NativeQueryPolicy` **non si applica** a questo metodo (per
    /// definizione DDL). Il chiamante ha piena responsabilità: deve essere
    /// invocato solo da codice migration autorizzato, non dal path
    /// applicativo di dominio.
    fn execute_ddl<'a>(
        &'a self,
        secret: &'a SecretString,
        sql: &'a str,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, ()> {
        self.run_ddl(secret, sql, cancellation)
    }

    /// Esegue DDL passando da [`crate::caller_sql::run_ddl`] anche quando
    /// il chiamante usa direttamente questo ingresso pubblico.
    fn run_ddl<'a>(
        &'a self,
        _secret: &'a SecretString,
        _sql: &'a str,
        _cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, ()> {
        Box::pin(async move {
            Err(crate::DatabaseError::unsupported(
                self.kind(),
                crate::ErrorPhase::Prepare,
                "execute_ddl non supportato dal provider",
            ))
        })
    }
}

#[cfg(test)]
#[path = "provider_prepared_write_tests.rs"]
mod prepared_write_tests;
