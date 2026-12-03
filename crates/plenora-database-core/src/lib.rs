//! Contratti portabili di `plenora-database-tools`.
//!
//! Questo crate non contiene client, pool, runtime async o dialect SQL.

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
compile_error!("Plenora Database supports only Linux and Windows");

pub mod admission_gate;
pub mod arrow_validation;
pub mod caller_sql;
pub mod cancellation;
pub mod capabilities;
pub mod cast_table;
pub mod checkpoint;
pub mod conformance;
pub mod crs_definition;
pub mod ddl_residue;
pub mod error;
pub mod ewkb;
pub mod execution_loss;
pub mod execution_loss_context;
pub mod facade;
pub mod field_contract;
pub mod fingerprint;
#[cfg(test)]
mod fingerprint_tests;
pub mod geometry;
pub mod geometry_value;
pub mod graph;
pub mod identifier;
pub mod limits;
pub mod loss;
pub mod loss_ledger;
pub mod loss_registry;
pub mod metadata_subject;
pub mod metrics_recorder;
pub mod native_query_policy;
pub mod operand_admission;
pub mod outcome;
pub mod parameter_fidelity;
pub mod plan;
pub mod portable;
pub mod prepared_execution;
pub mod primary_key;
pub mod protocol;
pub mod provider;
pub mod public_contract;
pub mod relational;
pub mod relational_mutation;
pub mod resource;
pub mod row;
pub mod row_diagnostics;
pub mod row_visibility;
pub mod session_context;
pub mod spatial_catalog;
pub mod spatial_operand;
pub mod spatial_policy;
pub mod spatial_predicate;
pub mod spatial_probe;
pub mod store_rewrite;
pub mod strict_json;
pub mod transaction;
pub mod typed_parameter;
pub mod write_admission;
pub mod write_keys;
pub mod write_support;

pub use cancellation::{CancellationReason, CancellationToken};
pub use checkpoint::{ReadCheckpoint, READ_CHECKPOINT_SCHEMA_VERSION};
pub use conformance::{
    check_profile, probe_application_oltp_v1, probe_pfm_core_v1, probe_pfm_gis_v1, Capability,
    CapabilityEvidence, ConformanceProfile, EvidenceKind, ProfileReport, ProfileStatus,
    APPLICATION_OLTP_V1, PFM_CORE_V1, PFM_GIS_V1,
};
pub use error::{
    interruption_category, DatabaseError, ErrorCategory, ErrorPhase, PublicDatabaseError,
    PublicErrorDetails, RemoteEffect, Result, RetryDisposition, Verdict,
};
pub use facade::{
    at_most_one_row, exactly_one_row, exactly_one_value, execute_portable,
    execute_portable_returning, execute_portable_returning_one, execute_scalar_bool,
    execute_scalar_bytes, execute_scalar_date, execute_scalar_decimal, execute_scalar_enum,
    execute_scalar_f64, execute_scalar_i32, execute_scalar_i64, execute_scalar_json,
    execute_scalar_string, execute_scalar_timestamp, execute_scalar_timestamptz,
    execute_scalar_uuid, query_one, query_optional,
};
pub use graph::{
    AgeCapabilities, GraphEdge, GraphRow, GraphStatement, GraphValue, GraphVertex,
    QUALIFIED_AGE_VERSION, QUALIFIED_POSTGRES_MAJOR,
};
pub use metrics_recorder::{
    noop_recorder, CollectRecorder, MetricEvent, MetricName, MetricTags, MetricValue,
    MetricsRecorder, NoopRecorder, OperationKind, SharedRecorder,
};
pub use native_query_policy::{enforce_policy, NativeQueryPolicy};
pub use portable::{
    and, compile_portable, eq, or, select, select_all, spatial, DeleteStatement, Direction,
    Expression, InsertStatement, Nulls, OrderBy, PortableStatement, Predicate, Projection,
    SelectStatement, TableRef, UpdateStatement, UpsertStatement,
};
pub use public_contract::{
    public_capabilities, rust_surface_bindings, PublicCapabilities, PublicInterface,
    PublicOperation, PublicPayload, PublicSurface, RustSurfaceBinding, RustSurfaceBindings,
};
pub use relational_mutation::{compile_relational_mutation, LoweredMutation};
pub use resource::{ResourceBudget, ResourceKind, ResourceLease, ResourceLimits};
pub use row::{ColumnDescriptor, Row};
pub use row_diagnostics::{
    checked_source_row_end, diagnose_row_scoped_write, into_read_rejection, ReadDiagnosticsPolicy,
    ReadDiagnosticsTracker, RejectedRow, RollbackEvidence, RowApplication, RowDiagnostics,
    RowDiagnosticsPolicy, RowRejection, RowRejectionOutcome, RowScopedWriter,
    WriteDiagnosticsTracker,
};
pub use session_context::{
    validate_context_key, validate_context_value, SessionClassification, SessionContext,
    SessionEntry, SessionValue,
};
pub use spatial_predicate::{SpatialFilter, SpatialPredicate, SpatialReference};
pub use transaction::{
    concurrent_modification_error, outcome_unknown_recovery, validate_savepoint_name, AccessMode,
    CommitOutcome, ConditionalUpdate, IsolationLevel, RowStream, Statement, TransactionOptions,
    TransactionScope,
};

/// Unico punto di versione Arrow del workspace.
pub mod arrow {
    pub use arrow_array as array;
    pub use arrow_array::RecordBatch;
    pub use arrow_schema as schema;
    pub use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
}

pub mod read_loss;

pub mod temporal;
