//! Bulk write via `Provider::prepare_write` e `Provider::write`.
//!
//! Espone `Session.copy_from(schema, table, ipc_bytes, mode, transaction_profile)`
//! e la sua variante async. Internamente il consumer Python passa un
//! buffer Arrow IPC stream (schema + N record batches + EOS) e questo
//! modulo lo deserializza, costruisce un `BatchStream` in-memory e chiama
//! il pattern `prepare_write` → `write` del `PostgresProvider`.
//!
//! Il provider Postgres usa COPY internamente per il bulk (append) via
//! `plenora_db_postgres::write`. Non c'è quindi bisogno di gestire COPY
//! direttamente qui: passiamo il `BatchStream` e il provider fa il resto
//! rispettando WriteMode / TransactionProfile / budget.

#![allow(
    clippy::doc_markdown,
    clippy::missing_const_for_fn,
    clippy::needless_pass_by_value,
    clippy::future_not_send,
    clippy::significant_drop_tightening,
    clippy::redundant_pub_crate,
    clippy::too_many_arguments
)]

use crate::errors::to_py_err;
use crate::runtime;
use arrow_ipc::reader::StreamReader;
use plenora_database_core::arrow::{RecordBatch, SchemaRef};
use plenora_database_core::loss::MappingPolicy;
use plenora_database_core::outcome::{UnsettledWrite, WriteOutcome};

// Come i test ingress: extension-module collega libpython solo su Windows.
#[cfg(test)]
#[cfg(windows)]
#[path = "write_loss_tests.rs"]
mod loss_tests;
use plenora_database_core::plan::{ObjectRef, TransactionProfile, WriteMode, WriteOperation};
use plenora_database_core::provider::{BatchStream, Provider, ProviderFuture, SecretString};
use plenora_database_core::{CancellationToken, DatabaseError};
use plenora_db_postgres::PostgresProvider;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::collections::VecDeque;
use std::io::Cursor;
use std::sync::Arc;

// ------------------------------ BatchStream helper ---------------------

pub(crate) struct VecBatchStream {
    pub(crate) schema: SchemaRef,
    pub(crate) batches: VecDeque<RecordBatch>,
    pub(crate) declared_rows: u64,
}

impl BatchStream for VecBatchStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn next_batch<'a>(
        &'a mut self,
        _cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Option<RecordBatch>> {
        Box::pin(async move { Ok(self.batches.pop_front()) })
    }

    fn declared_input_rows(&self) -> Option<u64> {
        Some(self.declared_rows)
    }

    /// I batch IPC sono validati in fase `Prepare` quando si decodificano.
    fn validated(&self) -> bool {
        true
    }
}

// ------------------------------ Mode / profile parse -------------------

pub(crate) fn parse_mode(s: &str) -> Result<WriteMode, DatabaseError> {
    match s {
        "create" => Ok(WriteMode::Create),
        "append" => Ok(WriteMode::Append),
        "replace" => Ok(WriteMode::Replace),
        "truncate_insert" => Ok(WriteMode::TruncateInsert),
        "update" => Ok(WriteMode::Update),
        "upsert" => Ok(WriteMode::Upsert),
        "delete_by_keys" => Ok(WriteMode::DeleteByKeys),
        // Il valore non entra nel messaggio: un argomento fuori posto puo
        // essere SQL, una DSN o un token, e questo testo diventa un'eccezione
        // Python, un log e a volte telemetria.
        _ => Err(DatabaseError::invalid_plan(
            "mode sconosciuto: attesi create, append, replace, truncate_insert, \
             update, upsert, delete_by_keys",
        )),
    }
}

pub(crate) fn parse_profile(s: &str) -> Result<TransactionProfile, DatabaseError> {
    match s {
        "read_only" => Ok(TransactionProfile::ReadOnly),
        "single_transaction" => Ok(TransactionProfile::SingleTransaction),
        "staged_swap" => Ok(TransactionProfile::StagedSwap),
        "chunk_committed" => Ok(TransactionProfile::ChunkCommitted),
        "best_effort_ddl" => Ok(TransactionProfile::BestEffortDdl),
        _ => Err(DatabaseError::invalid_plan(
            "transaction_profile sconosciuto: attesi read_only, single_transaction, \
             staged_swap, chunk_committed, best_effort_ddl",
        )),
    }
}

pub(crate) fn parse_mapping_policy(s: &str) -> Result<MappingPolicy, DatabaseError> {
    match s {
        "strict" => Ok(MappingPolicy::Strict),
        "compatible" => Ok(MappingPolicy::Compatible),
        "lossy" => Ok(MappingPolicy::Lossy),
        "native" => Ok(MappingPolicy::Native),
        _ => Err(DatabaseError::invalid_plan(
            "mapping_policy sconosciuta: attesi strict, compatible, lossy, native",
        )),
    }
}

// ------------------------------ IPC decode -----------------------------

#[cfg(test)]
#[path = "write_ipc_tests.rs"]
mod ipc_tests;

/// L'inquadramento dello stream, prima del decoder: ogni messaggio con il
/// marcatore di continuazione e con metadati e corpo dentro l'input, la fine
/// esplicita al confine fra due messaggi e nessun byte dopo. Lo schema deve
/// dichiarare l'ordine dei byte della piattaforma: il lettore dello stream
/// di Arrow non lo confronta, e dati di un'altra endianness si leggerebbero
/// con i byte invertiti, senza errore.
///
/// Il decoder alloca la lunghezza che il prefisso e i metadati dichiarano
/// prima di leggerla: qui le lunghezze si confrontano con i byte presenti,
/// quindi nessuna allocazione supera l'input. Uno stream senza fine e
/// troncato e si rifiuta, come nella CLI, invece di leggersi piu corto.
///
/// # Errors
///
/// `invalid_plan` per un inquadramento non valido, senza i byte.
pub(crate) fn check_stream_framing(bytes: &[u8]) -> Result<(), DatabaseError> {
    let invalid = || DatabaseError::invalid_plan("Arrow IPC stream non valido");
    let mut position = 0_usize;
    loop {
        let prefix = position
            .checked_add(8)
            .and_then(|end| bytes.get(position..end))
            .ok_or_else(|| {
                DatabaseError::invalid_plan(
                    "Arrow IPC stream senza marcatore di fine: troncato o incompleto",
                )
            })?;
        if prefix[..4] != [0xFF; 4] {
            return Err(invalid());
        }
        let metadata_length = usize::try_from(u32::from_le_bytes([
            prefix[4], prefix[5], prefix[6], prefix[7],
        ]))
        .map_err(|_| invalid())?;
        position += 8;
        if metadata_length == 0 {
            break;
        }
        let metadata_end = position
            .checked_add(metadata_length)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(invalid)?;
        let message =
            arrow_ipc::root_as_message(&bytes[position..metadata_end]).map_err(|_| invalid())?;
        if message
            .header_as_schema()
            .is_some_and(|schema| !schema.endianness().equals_to_target_endianness())
        {
            return Err(DatabaseError::invalid_plan(
                "endianness dello schema Arrow IPC diversa da quella della piattaforma",
            ));
        }
        // Lo stesso limite dichiarato della CLI (`ipc_input::nests_a_dictionary`):
        // un dizionario annidato nei valori di un altro non si decodifica.
        if message.header_as_schema().is_some_and(|schema| {
            schema
                .fields()
                .into_iter()
                .flatten()
                .any(|field| nests_a_dictionary(field, false))
        }) {
            return Err(DatabaseError::invalid_plan(
                "dizionario Arrow IPC annidato nei valori di un altro dizionario: non supportato",
            ));
        }
        let body_length = usize::try_from(message.bodyLength()).map_err(|_| invalid())?;
        position = metadata_end
            .checked_add(body_length)
            .filter(|end| *end <= bytes.len())
            .ok_or_else(invalid)?;
    }
    if position != bytes.len() {
        return Err(DatabaseError::invalid_plan(
            "byte dopo la fine dello stream Arrow IPC",
        ));
    }
    Ok(())
}

/// Un campo a dizionario dentro i valori di un altro dizionario, a
/// qualunque profondita. Limite dichiarato nella CLI
/// (`ipc_input::nests_a_dictionary`): il lettore di Arrow trattiene le
/// generazioni sostituite del dizionario interno.
fn nests_a_dictionary(field: arrow_ipc::Field<'_>, inside_dictionary: bool) -> bool {
    let encoded = field.dictionary().is_some();
    if encoded && inside_dictionary {
        return true;
    }
    field
        .children()
        .into_iter()
        .flatten()
        .any(|child| nests_a_dictionary(child, inside_dictionary || encoded))
}

pub(crate) fn decode_ipc_stream(
    ipc_bytes: &[u8],
) -> Result<(SchemaRef, VecDeque<RecordBatch>, u64), DatabaseError> {
    check_stream_framing(ipc_bytes)?;
    let cursor = Cursor::new(ipc_bytes);
    // Stessa regola dei messaggi sull'AST: `DatabaseError::message` non porta
    // payload, e un errore Arrow nomina volentieri colonne e valori.
    let reader = StreamReader::try_new(cursor, None)
        .map_err(|_| DatabaseError::invalid_plan("Arrow IPC stream non valido"))?;
    let schema = reader.schema();
    let mut batches: VecDeque<RecordBatch> = VecDeque::new();
    let mut total_rows: u64 = 0;
    for batch_result in reader {
        let batch = batch_result.map_err(|_| {
            DatabaseError::invalid_plan(format!(
                "record batch Arrow IPC non valido: il {}o",
                batches.len() + 1
            ))
        })?;
        plenora_database_core::arrow_validation::validate_batch(
            &batch,
            plenora_database_core::ErrorPhase::Prepare,
        )?;
        total_rows = total_rows.saturating_add(batch.num_rows() as u64);
        batches.push_back(batch);
    }
    Ok((schema, batches, total_rows))
}

// ------------------------------ WriteOutcome → Python dict -------------

/// L'esito di una scrittura come dizionario Python, **serializzato da Serde**.
///
/// Serde mantiene il dizionario Python identico al JSON del contratto.
/// `rename_all =
/// "snake_case"` e `skip_serializing_if` sono dichiarati una volta sul tipo, e
/// da li valgono per tutte le superfici.
fn outcome_to_pydict<'py>(py: Python<'py>, outcome: &WriteOutcome) -> PyResult<Bound<'py, PyDict>> {
    let value = serde_json::to_value(outcome).map_err(|error| {
        // Il messaggio non porta il documento: un esito puo contenere
        // identificatori di esecuzione e nomi di oggetti.
        PyRuntimeError::new_err(format!(
            "esito di scrittura non serializzabile nel contratto: {}",
            error.classify() as u8
        ))
    })?;
    let converted = crate::py_convert::json_to_python(py, &value)?;
    converted
        .cast_into::<PyDict>()
        .map_err(|_| PyRuntimeError::new_err("esito di scrittura che non serializza in un oggetto"))
}

// ------------------------------ Core bulk write ------------------------

pub(crate) fn make_operation(
    schema: &str,
    table: &str,
    mode: WriteMode,
    profile: TransactionProfile,
    mapping_policy: MappingPolicy,
    keys: Vec<String>,
    update_columns: Vec<String>,
) -> Result<WriteOperation, DatabaseError> {
    // Validazione early: i mode che richiedono chiavi rifiutano input vacuo
    // (invece di produrre SQL malformato più a valle).
    let keyed = match mode {
        WriteMode::Upsert => Some("upsert"),
        WriteMode::Update => Some("update"),
        WriteMode::DeleteByKeys => Some("delete_by_keys"),
        _ => None,
    };
    if let Some(label) = keyed {
        if keys.is_empty() {
            return Err(DatabaseError::invalid_plan(format!(
                "mode '{label}' richiede almeno una key column via keys=[...]"
            )));
        }
    } else {
        if !keys.is_empty() {
            return Err(DatabaseError::invalid_plan(format!(
                "keys=[...] è supportato solo per mode upsert/update/delete_by_keys, \
                 non per '{mode:?}'"
            )));
        }
        if !update_columns.is_empty() {
            return Err(DatabaseError::invalid_plan(format!(
                "update_columns=[...] è supportato solo per mode update, \
                 non per '{mode:?}'"
            )));
        }
    }
    Ok(WriteOperation {
        target: ObjectRef {
            catalog: None,
            schema: Some(schema.to_owned()),
            object: table.to_owned(),
        },
        mode,
        mapping_policy,
        transaction_profile: profile,
        keys,
        update_columns,
        srid_policy: None,
        create_spatial_index: false,
        allow_partial: false,
    })
}

pub(crate) use crate::budget::write_bulk_budget as default_budget;

async fn do_copy_from_async(
    provider: Arc<PostgresProvider>,
    secret: SecretString,
    schema_name: String,
    table_name: String,
    mode: WriteMode,
    profile: TransactionProfile,
    mapping_policy: MappingPolicy,
    keys: Vec<String>,
    update_columns: Vec<String>,
    ipc_bytes: Vec<u8>,
    accept_loss: bool,
    cancellation: CancellationToken,
) -> Result<WriteOutcome, DatabaseError> {
    let (input_schema, batches, declared_rows) = decode_ipc_stream(&ipc_bytes)?;
    let stream = VecBatchStream {
        schema: Arc::clone(&input_schema),
        batches,
        declared_rows,
    };
    let operation = make_operation(
        &schema_name,
        &table_name,
        mode,
        profile,
        mapping_policy,
        keys,
        update_columns,
    )?;
    let budget = default_budget();
    let prepared = provider
        .prepare_write(&secret, &operation, input_schema, &budget, &cancellation)
        .await?;
    let outcome = provider
        .write_with_consent(
            &secret,
            prepared,
            Box::new(stream),
            &budget,
            &cancellation,
            accept_loss,
        )
        .await?;
    Ok(outcome)
}

// ------------------------------ Sync entrypoint ------------------------

/// Bulk write via `prepare_write` + `write`. Chiamato da `Session.copy_from`.
///
/// # Errors
///
/// `DatabaseError` in caso di IPC malformato, mode/profile invalidi o
/// errore del provider durante prepare/write.
#[allow(clippy::too_many_arguments)]
pub(crate) fn copy_from_sync(
    provider: &Arc<PostgresProvider>,
    secret: &SecretString,
    schema: &str,
    table: &str,
    ipc_bytes: &[u8],
    mode: &str,
    transaction_profile: &str,
    mapping_policy: &str,
    keys: Vec<String>,
    update_columns: Vec<String>,
    accept_loss: bool,
    cancellation: CancellationToken,
) -> Result<WriteOutcome, DatabaseError> {
    let mode_enum = parse_mode(mode)?;
    let profile_enum = parse_profile(transaction_profile)?;
    let policy_enum = parse_mapping_policy(mapping_policy)?;
    let provider_arc = Arc::clone(provider);
    let secret_owned = secret.clone();
    let schema_owned = schema.to_owned();
    let table_owned = table.to_owned();
    let ipc_owned = ipc_bytes.to_vec();
    runtime().block_on(async move {
        do_copy_from_async(
            provider_arc,
            secret_owned,
            schema_owned,
            table_owned,
            mode_enum,
            profile_enum,
            policy_enum,
            keys,
            update_columns,
            ipc_owned,
            accept_loss,
            cancellation,
        )
        .await
    })
}

// ------------------------------ Async entrypoint -----------------------

/// Bulk write async. Chiamato da `AsyncSession.acopy_from`.
///
/// # Errors
///
/// Come `copy_from_sync`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn copy_from_async(
    provider: Arc<PostgresProvider>,
    secret: SecretString,
    schema: String,
    table: String,
    ipc_bytes: Vec<u8>,
    mode: String,
    transaction_profile: String,
    mapping_policy: String,
    keys: Vec<String>,
    update_columns: Vec<String>,
    accept_loss: bool,
    cancellation: CancellationToken,
) -> Result<WriteOutcome, DatabaseError> {
    let mode_enum = parse_mode(&mode)?;
    let profile_enum = parse_profile(&transaction_profile)?;
    let policy_enum = parse_mapping_policy(&mapping_policy)?;
    do_copy_from_async(
        provider,
        secret,
        schema,
        table,
        mode_enum,
        profile_enum,
        policy_enum,
        keys,
        update_columns,
        ipc_bytes,
        accept_loss,
        cancellation,
    )
    .await
}

// ------------------------------ Python outcome converter --------------

/// Converte un `WriteOutcome` in un Python dict con la stessa struttura
/// del JSON contract del core, **solo** se la scrittura e un successo pieno.
///
/// Un esito `outcome_unknown`, `partially_committed` o `rolled_back` non e un
/// valore di ritorno: un chiamante che non legge `status` proseguirebbe su uno
/// stato remoto che nessuno ha verificato (SURF-014). Diventa l'eccezione
/// della sua categoria — `PlenoraCommitOutcomeUnknownError` per il commit
/// ignoto, come in `Transaction.commit` — con il documento dell'esito, e la
/// sua `recovery`, in `details["write_outcome"]`.
pub(crate) fn outcome_into_py<'py>(
    py: Python<'py>,
    outcome: &WriteOutcome,
) -> PyResult<Bound<'py, PyDict>> {
    match outcome.clone().settle() {
        Ok(settled) => {
            let document = outcome_to_pydict(py, &settled)?;
            warn_loss(py, &settled, &document)?;
            Ok(document)
        }
        Err(unsettled) => {
            let error = unsettled_into_py_err(py, &unsettled);
            if let Some(outcome) = unsettled.outcome() {
                if let Ok(document) = outcome_to_pydict(py, outcome) {
                    if let Err(warning) = warn_loss(py, outcome, &document) {
                        // L'errore di commit resta primario, il filtro error resta visibile.
                        error.set_cause(py, Some(warning));
                    }
                }
            }
            Err(error)
        }
    }
}

fn warn_loss(py: Python<'_>, outcome: &WriteOutcome, document: &Bound<'_, PyDict>) -> PyResult<()> {
    use plenora_database_core::execution_loss::{Basis, VersionedLossReport};
    let Some(VersionedLossReport::Execution(report)) = outcome.loss_report.as_ref() else {
        // Un rapporto legacy descrive rischi, non prova perdite committate.
        return Ok(());
    };
    if report.effective.iter().any(|entry| entry.committed > 0) {
        let conservative = report
            .effective
            .iter()
            .any(|entry| entry.committed > 0 && entry.basis == Basis::Conservative);
        let message = if conservative {
            "commit avvenuto con valori trattati conservativamente come perdita: consultare write_outcome; non ripetere automaticamente"
        } else {
            "commit avvenuto con perdite effettive: consultare write_outcome; non ripetere automaticamente"
        };
        let warning = crate::errors::MappingLossWarning::new_err(message);
        warning.value(py).setattr("write_outcome", document)?;
        py.import("warnings")?
            .call_method1("warn", (warning.value(py),))?;
    }
    Ok(())
}

fn unsettled_into_py_err(py: Python<'_>, unsettled: &UnsettledWrite) -> PyErr {
    let error = to_py_err(unsettled.error().clone());
    // Un documento fuori contratto non si inoltra: restano gli assi.
    let Some(outcome) = unsettled.outcome() else {
        return error;
    };
    let details = PyDict::new(py);
    // Se l'esito non si converte resta comunque l'eccezione con i suoi assi:
    // perdere il dettaglio e meno grave che perdere l'errore.
    if let Ok(outcome) = outcome_to_pydict(py, outcome) {
        let _ = details.set_item("write_outcome", outcome);
    }
    let _ = error.value(py).setattr("details", details);
    error
}

/// Wrapper `Result<WriteOutcome, DatabaseError>` → `PyResult<PyDict>` per
/// uso comodo dagli entrypoint Session/AsyncSession.
pub(crate) fn wrap_outcome(
    py: Python<'_>,
    result: Result<WriteOutcome, DatabaseError>,
) -> PyResult<Bound<'_, PyDict>> {
    let outcome = result.map_err(to_py_err)?;
    outcome_into_py(py, &outcome)
}
