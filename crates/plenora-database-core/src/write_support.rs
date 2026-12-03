//! Aiutanti della scrittura comuni ai provider.

use crate::arrow::{RecordBatch, SchemaRef};
use crate::outcome::{RowCounts, WriteOutcome, WriteStatus};
use crate::plan::{ProviderKind, WriteMode};
use crate::{DatabaseError, ErrorCategory, ErrorPhase, Result};
use std::collections::BTreeSet;

/// Il batch porta lo schema che lo stream ha dichiarato al prepare.
///
/// # Errors
///
/// `invalid_plan` nella fase di scrittura se lo schema diverge: e' un difetto
/// dello stream, non dei dati, e il messaggio non li porta.
pub fn validate_batch_schema(batch: &RecordBatch, declared: &SchemaRef) -> Result<()> {
    if batch.schema().as_ref() == declared.as_ref() {
        Ok(())
    } else {
        Err(DatabaseError::new(
            ErrorCategory::InvalidPlan,
            ErrorPhase::Write,
            None,
            "schema del batch diverso dallo schema dichiarato",
        ))
    }
}

/// La famiglia di righe che `mode` muta, per i conteggi dell'esito.
#[must_use]
pub const fn mutation_kind(mode: WriteMode) -> &'static str {
    match mode {
        WriteMode::Update => "updated",
        WriteMode::DeleteByKeys => "deleted",
        WriteMode::Append | WriteMode::Create | WriteMode::Replace => "inserted",
        WriteMode::Upsert | WriteMode::TruncateInsert => "mixed",
    }
}

/// I tipi geometrici che una colonna spatial dichiarata puo' scrivere.
#[must_use]
pub fn geometry_type_is_writable(value: &str) -> bool {
    [
        "Point",
        "LineString",
        "Polygon",
        "MultiPoint",
        "MultiLineString",
        "MultiPolygon",
        "GeometryCollection",
    ]
    .iter()
    .any(|candidate| candidate.eq_ignore_ascii_case(value))
}

/// Una colonna di scrittura come la vede il DDL del provider.
pub trait DdlColumn {
    /// Il nome della colonna nello schema d'ingresso.
    fn name(&self) -> &str;
    /// L'identificatore gia' quotato dal renderer del provider.
    fn quoted(&self) -> &str;
    /// Il tipo nativo del target.
    ///
    /// # Errors
    /// Un tipo Arrow senza corrispondente nativo.
    fn native_type(&self) -> Result<String>;
    /// Se la colonna ammette `NULL`.
    fn nullable(&self) -> bool;
}

/// `CREATE TABLE target (...)` con i tipi nativi e la chiave primaria sulle
/// colonne `keys`.
///
/// # Errors
/// Gli errori di [`DdlColumn::native_type`].
pub fn create_table_sql<C: DdlColumn>(
    target: &str,
    columns: &[C],
    keys: &[usize],
) -> Result<String> {
    let mut definitions = columns
        .iter()
        .map(|column| {
            Ok(format!(
                "{} {}{}",
                column.quoted(),
                column.native_type()?,
                if column.nullable() { "" } else { " NOT NULL" }
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    if !keys.is_empty() {
        definitions.push(format!(
            "PRIMARY KEY ({})",
            keys.iter()
                .map(|index| columns[*index].quoted())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(format!(
        "CREATE TABLE {target} ({})",
        definitions.join(", ")
    ))
}

/// Se fra `indexes` (unicita', colonne) ce n'e' uno unico esattamente sulle
/// colonne `keys` di `columns`.
#[must_use]
pub fn target_has_unique_key<'a, C: DdlColumn>(
    indexes: impl IntoIterator<Item = (bool, &'a [String])>,
    keys: &[usize],
    columns: &[C],
) -> bool {
    let expected = keys
        .iter()
        .map(|index| columns[*index].name())
        .collect::<BTreeSet<_>>();
    indexes.into_iter().any(|(unique, index_columns)| {
        unique
            && index_columns
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>()
                == expected
    })
}

/// L'esito di una scrittura committata dai conteggi del server.
///
/// `Replace` svuota il target con un `DELETE` le cui righe non sono
/// dell'ingresso: il conteggio delle cancellate non si pubblica (`None`),
/// come su ogni provider.
///
/// # Errors
/// Gli errori di [`WriteOutcome::validate`].
pub fn committed_outcome(
    provider: ProviderKind,
    mode: WriteMode,
    execution_id: String,
    received: u64,
    affected: u64,
) -> Result<WriteOutcome> {
    let skipped = received.saturating_sub(affected.min(received));
    let (confirmed, inserted, updated, deleted) = match mutation_kind(mode) {
        "inserted" if mode == WriteMode::Replace => (received, Some(received), Some(0), None),
        "inserted" => (received, Some(received), Some(0), Some(0)),
        "updated" => (affected, Some(0), Some(affected), Some(0)),
        "deleted" => (affected, Some(0), Some(0), Some(affected)),
        _ => (received, None, None, None),
    };
    let outcome = WriteOutcome {
        schema_version: 2,
        loss_report: None,
        status: WriteStatus::Committed,
        execution_id,
        provider,
        rows: RowCounts {
            received,
            confirmed,
            inserted,
            updated,
            deleted,
            failed: 0,
            skipped,
        },
        recovery: None,
    };
    outcome.validate()?;
    Ok(outcome)
}
