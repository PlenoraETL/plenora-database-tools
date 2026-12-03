use crate::catalog;
use crate::connection::probe;
use crate::read::read_operation;
use crate::Db2Config;
use plenora_database_core::arrow::SchemaRef;
use plenora_database_core::capabilities::{
    intersect_spatial_functions, ProviderCapabilities, ProviderLimits, ReadCapabilities,
    SpatialCapabilities, TransactionCapabilities, TransactionScope, WriteCapabilities,
};
use plenora_database_core::geometry::{Dimensions, SpatialSemantics};
use plenora_database_core::outcome::WriteOutcome;
use plenora_database_core::plan::{Operation, ProviderKind, ReadOperation, WriteOperation};
use plenora_database_core::provider::{
    BatchStream, ConnectionInfo, Inspection, ParameterBag, PreparedWrite, Provider, ProviderFuture,
    SecretString,
};
use plenora_database_core::relational::SpatialFunction;
use plenora_database_core::resource::ResourceBudget;
use plenora_database_core::transaction::{
    TransactionOptions, TransactionScope as TransactionScopeContract,
};
use plenora_database_core::{CancellationToken, Result};
use std::collections::BTreeMap;

#[derive(Debug)]
pub struct Db2Provider {
    config: Db2Config,
}

impl Db2Provider {
    /// Costruisce il provider dopo aver validato integralmente la configurazione.
    ///
    /// # Errors
    ///
    /// Propaga `InvalidConfiguration` senza contattare il driver Db2.
    pub fn new(config: Db2Config) -> Result<Self> {
        config.validate()?;
        Ok(Self { config })
    }

    #[must_use]
    pub const fn config(&self) -> &Db2Config {
        &self.config
    }
}

impl Provider for Db2Provider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::Db2
    }

    fn test_connection<'a>(
        &'a self,
        secret: &'a SecretString,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, ConnectionInfo> {
        Box::pin(async move {
            let observed = probe(&self.config, secret, cancellation).await?;
            Ok(ConnectionInfo {
                provider: ProviderKind::Db2,
                server_version: observed.server_version,
                connection_identity: Some(observed.database),
            })
        })
    }

    fn probe_capabilities<'a>(
        &'a self,
        secret: &'a SecretString,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, ProviderCapabilities> {
        Box::pin(async move {
            let observed = probe(&self.config, secret, cancellation).await?;
            db2_capabilities(observed.server_version, observed.spatial).published()
        })
    }

    fn inspect<'a>(
        &'a self,
        secret: &'a SecretString,
        operation: &'a Operation,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Inspection> {
        Box::pin(
            async move { catalog::inspect(&self.config, secret, operation, cancellation).await },
        )
    }

    fn read<'a>(
        &'a self,
        secret: &'a SecretString,
        operation: &'a ReadOperation,
        parameters: &'a ParameterBag,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Box<dyn BatchStream>> {
        Box::pin(async move {
            read_operation(
                &self.config,
                secret,
                operation,
                parameters,
                budget,
                cancellation,
            )
            .await
        })
    }

    fn prepare_write<'a>(
        &'a self,
        secret: &'a SecretString,
        operation: &'a WriteOperation,
        input_schema: SchemaRef,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, PreparedWrite> {
        Box::pin(async move {
            crate::write::prepare_write(
                &self.config,
                secret,
                operation,
                input_schema,
                budget,
                cancellation,
            )
            .await
        })
    }

    fn write<'a>(
        &'a self,
        secret: &'a SecretString,
        prepared: PreparedWrite,
        input: Box<dyn BatchStream>,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,

        consent: plenora_database_core::loss::LossConsent,
    ) -> ProviderFuture<'a, WriteOutcome> {
        Box::pin(
            plenora_database_core::prepared_execution::execute_with_consent(
                prepared,
                consent,
                move |prepared, _consent| async move {
                    // La validazione integrale dei batch, una volta, all'ingresso.
                    let input = plenora_database_core::arrow_validation::validated_input(input);
                    // La regola K: una chiave ripetuta nell'ingresso di una mode per
                    // chiavi rifiuta la scrittura prima del COMMIT.
                    let input = plenora_database_core::write_keys::guard_input_keys(
                        prepared.operation.mode,
                        &prepared.operation.keys,
                        input,
                        budget,
                        // Un indice unico Db2 ammette un solo `NULL` per combinazione
                        // (con `EXCLUDE NULL KEYS` le chiavi tutte `NULL` sarebbero
                        // distinte: la regola piu stretta, `plenora_database_core::write_keys`).
                        plenora_database_core::write_keys::NullKeys::Equal,
                    )?;
                    crate::write::execute_write(
                        &self.config,
                        secret,
                        prepared,
                        input,
                        budget,
                        cancellation,
                    )
                    .await
                },
            ),
        )
    }

    fn open_transaction<'a>(
        &'a self,
        secret: &'a SecretString,
        options: &'a TransactionOptions,
        budget: &'a ResourceBudget,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, Box<dyn TransactionScopeContract>> {
        plenora_database_core::caller_sql::open_transaction({
            Box::pin(async move {
                let transaction = crate::transaction::Db2Transaction::begin(
                    &self.config,
                    secret,
                    options,
                    budget,
                    cancellation,
                )
                .await?;
                Ok(Box::new(transaction) as Box<dyn TransactionScopeContract>)
            })
        })
    }

    fn run_ddl<'a>(
        &'a self,
        secret: &'a SecretString,
        sql: &'a str,
        cancellation: &'a CancellationToken,
    ) -> ProviderFuture<'a, ()> {
        plenora_database_core::caller_sql::run_ddl(self.kind(), cancellation, {
            Box::pin(async move {
                crate::transaction::execute_ddl(&self.config, secret, sql, cancellation).await
            })
        })
    }
}

pub fn db2_capabilities(provider_version: String, spatial_available: bool) -> ProviderCapabilities {
    let functions_by_semantics = if spatial_available {
        BTreeMap::from([(
            SpatialSemantics::Geometry,
            vec![
                SpatialFunction::Srid,
                SpatialFunction::Dimensions,
                SpatialFunction::Intersects,
                SpatialFunction::Contains,
                SpatialFunction::Within,
            ],
        )])
    } else {
        BTreeMap::new()
    };
    let functions = intersect_spatial_functions(&functions_by_semantics);
    ProviderCapabilities {
        schema_version: 2,
        provider: ProviderKind::Db2,
        provider_version,
        extension_versions: BTreeMap::new(),
        reads: ReadCapabilities {
            streaming: true,
            server_cursor: false,
            pagination: true,
            projection: true,
            filter: true,
            ordering: true,
            resumable: true,
        },
        writes: WriteCapabilities {
            create: true,
            append: true,
            truncate_insert: false,
            update: true,
            upsert: true,
            replace: true,
            delete_by_keys: true,
            bulk: true,
            array_binding: true,
            returning: false,
            rollback_on_failure: true,
        },
        transactions: TransactionCapabilities {
            single_transaction: true,
            savepoints: true,
            transactional_ddl: true,
            staged_swap: false,
            scope: TransactionScope::Transaction,
        },
        spatial: SpatialCapabilities {
            read_wkb: spatial_available,
            write_wkb: spatial_available,
            geometry: spatial_available,
            geography: false,
            spatial_index: false,
            mixed_geometry_types: spatial_available,
            dimensions: if spatial_available {
                vec![Dimensions::Xy, Dimensions::Xyz]
            } else {
                Vec::new()
            },
            functions,
            functions_by_semantics,
            requires_declared_crs: spatial_available,
        },
        limits: ProviderLimits {
            max_identifier_bytes: None,
            max_bind_parameters: None,
            max_statement_bytes: None,
            max_batch_rows: None,
            max_payload_bytes: None,
        },
    }
}
