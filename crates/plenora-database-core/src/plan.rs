//! Piano provider-neutral per letture, scritture e ispezioni.
//!
//! # `null` vale assente
//!
//! `plan.schema.json` non ammette `null` nei campi opzionali, e questo
//! lettore lo accetta come assenza. La deviazione dal contratto e
//! dichiarata, campo per campo, e il manifest di adozione la riporta
//! (SURF-007, `contracts/adoption-source.json`).
//!
//! - **Regola.** `catalog` e `schema` di [`ObjectRef`]; `row_limit`,
//!   `row_offset` e `filter` di [`ReadOperation`]; `srid_policy` di
//!   [`WriteOperation`]; `source` di `database.list_schemas` e
//!   `database.list_objects`; `geometry_parameter` e `distance_parameter` di
//!   [`FilterExpression::Spatial`]. Per tutti `null` si legge come assente.
//! - **Ambito.** Il piano v2, la superficie canonica della CLI (`read`,
//!   `write`, che leggono gli stessi tipi) e l'IR relazionale dello SDK, che
//!   condivide [`ObjectRef`].
//! - **Hazard.** Un documento fuori schema viene accettato. Nessuno di questi
//!   campi ha un significato per `null` diverso dall'assenza: un `filter`
//!   `null` su una lettura legge tutte le righe entro i limiti del piano, come
//!   un `filter` assente.
//! - **Perche non si rifiuta.** La CLI e lo SDK mandano `null` per i campi
//!   assenti, e lo fanno le loro prove (`test_cli_common_surface.py`,
//!   `expression.py`). Il serializzatore Rust scrive `null` per `row_limit`,
//!   `row_offset`, `filter`, `srid_policy`, `source` e i parametri spaziali,
//!   e quella forma entra nel fingerprint del piano e nello scope dei
//!   checkpoint: rifiutarla romperebbe il round-trip, ometterla cambierebbe i
//!   fingerprint gia persistiti.
//! - **Rientro.** Tipi distinti per il piano e per le superfici che mandano
//!   `null`, con una forma canonica che ometta l'assenza e una nuova versione
//!   del fingerprint: una modifica da `contracts/v3/`.
//!
//! Dove il rifiuto non rompe nessun consumatore, `null` si rifiuta:
//! [`Limits::max_rows`], la sorgente di
//! [`ReadCheckpoint`](crate::checkpoint::ReadCheckpoint) e, nella CLI,
//! `parameters_path` delle richieste canoniche.

use crate::limits::Limits;
use crate::loss::MappingPolicy;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderKind {
    Postgres,
    Mysql,
    Mariadb,
    Sqlserver,
    Oracle,
    Db2,
    Sqlite,
    Duckdb,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    pub object: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SortDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderBy {
    pub field: String,
    pub direction: SortDirection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonOperator {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum FilterExpression {
    And {
        args: Vec<Self>,
    },
    Or {
        args: Vec<Self>,
    },
    Eq {
        field: String,
        parameter: String,
    },
    Ne {
        field: String,
        parameter: String,
    },
    Lt {
        field: String,
        parameter: String,
    },
    Lte {
        field: String,
        parameter: String,
    },
    Gt {
        field: String,
        parameter: String,
    },
    Gte {
        field: String,
        parameter: String,
    },
    IsNull {
        field: String,
    },
    IsNotNull {
        field: String,
    },
    In {
        field: String,
        parameters: Vec<String>,
    },
    Between {
        field: String,
        lower_parameter: String,
        upper_parameter: String,
    },
    Like {
        field: String,
        parameter: String,
        /// Lo schema non lo elenca fra i `required`: un filtro `like` senza
        /// questo campo e un documento v2 valido, e senza `default` la
        /// deserializzazione lo rifiutava **prima** di qualunque validatore —
        /// il piano non arrivava neppure a essere giudicato. Assente vuol dire
        /// `false`, cioe il confronto sensibile alle maiuscole.
        #[serde(default)]
        case_insensitive: bool,
    },
    Spatial {
        function: crate::relational::SpatialFunction,
        field: String,
        geometry_parameter: Option<String>,
        distance_parameter: Option<String>,
    },
}

impl FilterExpression {
    /// Verifica una proprieta su ogni campo referenziato dal filtro.
    ///
    /// La visita vive accanto all'AST: i provider non devono replicare un
    /// match esaustivo ogni volta che una nuova forma di filtro viene
    /// aggiunta al contratto.
    pub fn all_fields(&self, predicate: &impl Fn(&str) -> bool) -> bool {
        match self {
            Self::And { args } | Self::Or { args } => {
                args.iter().all(|argument| argument.all_fields(predicate))
            }
            Self::Eq { field, .. }
            | Self::Ne { field, .. }
            | Self::Lt { field, .. }
            | Self::Lte { field, .. }
            | Self::Gt { field, .. }
            | Self::Gte { field, .. }
            | Self::IsNull { field }
            | Self::IsNotNull { field }
            | Self::In { field, .. }
            | Self::Between { field, .. }
            | Self::Like { field, .. }
            | Self::Spatial { field, .. } => predicate(field),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadOperation {
    pub source: ObjectRef,
    #[serde(default)]
    pub projection: Vec<String>,
    #[serde(default)]
    pub order_by: Vec<OrderBy>,
    pub row_limit: Option<u64>,
    /// Le prime righe da saltare, cioe la finestra.
    ///
    /// Un piano di lettura non poteva chiederla: il campo esisteva su
    /// `QueryOperation` e non qui, mentre `ReadCapabilities::pagination` —
    /// che sta nella sezione della **lettura** — prometteva proprio questo. Un
    /// campo del contratto che descrive una superficie che la sua operazione
    /// non espone e una promessa che nessun piano puo riscuotere, ed e
    /// esattamente cio che quella bandiera era.
    ///
    /// Additivo e opzionale: un piano che non lo dichiara si comporta come
    /// prima. Cio che cambia e che ora la bandiera ha qualcosa da governare —
    /// l'engine rifiuta un offset a un provider che non lo pubblica — e i
    /// provider hanno qualcosa da rendere.
    ///
    /// Come `row_limit`, pretende `order_by`: una finestra su un risultato
    /// non ordinato non e riproducibile, e due letture consecutive possono
    /// rendere righe diverse. La regola e quella che `QueryOperation` ha gia,
    /// e vale qui per la stessa ragione.
    #[serde(default)]
    pub row_offset: Option<u64>,
    pub filter: Option<FilterExpression>,
    /// Il CRS che il chiamante dichiara per una colonna geometrica.
    ///
    /// Esiste per i prodotti in cui il catalogo **non puo** dirlo. Su `MariaDB`
    /// il registro OGC c'e e porta una colonna `SRID`, ma vale sempre zero:
    /// nessuna DDL puo vincolare una geometry a un sistema di riferimento — ne
    /// `SRID 4326`, ne `REF_SYSTEM_ID=4326`, entrambe rifiutate con 1064 su
    /// tutte le versioni misurate. Non e che l'SRID sia sconosciuto: e
    /// **assente**, e nessuna query di catalogo lo fara comparire.
    ///
    /// Senza una dichiarazione quei provider rifiutano la colonna, ed e
    /// l'unica risposta onesta: il contratto `GeoArrow` pubblica un CRS, e
    /// pubblicarlo senza saperlo sarebbe peggio del rifiuto.
    ///
    /// La dichiarazione non e una promessa che si crede sulla parola. Un
    /// provider che l'accetta deve **verificarla valore per valore** — e
    /// `ProviderCapabilities` lo dichiara con
    /// [`crate::capabilities::SpatialCapabilities::requires_declared_crs`] —
    /// perche una colonna che nessuna DDL vincola puo contenere geometrie con
    /// SRID diversi fra loro, e credere alla dichiarazione trasformerebbe
    /// quella eterogeneita in un CRS pubblicato falso.
    ///
    /// Additivo e opzionale: un piano che non lo dichiara si comporta come
    /// prima. Una dichiarazione su una colonna che il catalogo sa gia
    /// descrivere e un errore, non un rinforzo: due fonti per lo stesso fatto
    /// sono una fonte di troppo.
    #[serde(default)]
    pub declared_crs: Vec<DeclaredCrs>,
}

/// Il CRS di una colonna, dichiarato da chi scrive il piano.
///
/// Vedi [`ReadOperation::declared_crs`] per il perche.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclaredCrs {
    pub column: String,
    /// L'identificatore del sistema di riferimento, nel registro del prodotto.
    ///
    /// Zero non e ammesso, ed e la ragione per cui questo campo esiste: zero e
    /// l'«indefinito» OGC, cioe esattamente cio che il registro di `MariaDB`
    /// gia risponde da solo. Dichiararlo non aggiungerebbe niente a cio che il
    /// catalogo dice, e darebbe l'aria di averlo fatto.
    pub srid: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    Create,
    Append,
    Replace,
    TruncateInsert,
    Update,
    Upsert,
    DeleteByKeys,
}

/// Opzioni opt-in di Create per il piano Rust della connessione prestata PostgreSQL.
/// Il default conserva la creazione ordinaria; nessuna opzione e implicita.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CreateOptions {
    /// Richiede geometry con tipo e SRID dal contratto Arrow risolto EPSG.
    pub geometry_from_contract: bool,
    /// Chiave primaria aggiunta, esclusa dalle colonne della COPY.
    pub identity: Option<IdentityColumn>,
    /// Crea gli indici GIST dopo la COPY.
    pub gist: bool,
    /// Esegue ANALYZE dopo la COPY e gli indici.
    pub analyze: bool,
}

/// Colonna BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityColumn {
    pub name: String,
}

impl Default for IdentityColumn {
    fn default() -> Self {
        Self {
            name: "id".to_owned(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionProfile {
    ReadOnly,
    SingleTransaction,
    StagedSwap,
    ChunkCommitted,
    BestEffortDdl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SridPolicy {
    RequireMatch,
    AllowUnknown,
    RejectSpatial,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteOperation {
    pub target: ObjectRef,
    pub mode: WriteMode,
    pub mapping_policy: MappingPolicy,
    pub transaction_profile: TransactionProfile,
    #[serde(default)]
    pub keys: Vec<String>,
    #[serde(default)]
    pub update_columns: Vec<String>,
    pub srid_policy: Option<SridPolicy>,
    #[serde(default)]
    pub create_spatial_index: bool,
    #[serde(default)]
    pub allow_partial: bool,
}

/// Operazione del piano.
///
/// La lettura passa da [`OperationWire`]: con il tag interno
/// `deny_unknown_fields` non raggiunge le varianti unitarie, e un
/// `database.test_connection` con chiavi estranee, che lo schema rifiuta,
/// verrebbe accettato. La forma serializzata non cambia.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "id", from = "OperationWire")]
pub enum Operation {
    #[serde(rename = "database.test_connection")]
    DatabaseTestConnection,
    #[serde(rename = "database.list_catalogs")]
    DatabaseListCatalogs,
    #[serde(rename = "database.list_schemas")]
    DatabaseListSchemas { source: Option<ObjectRef> },
    #[serde(rename = "database.list_objects")]
    DatabaseListObjects { source: Option<ObjectRef> },
    #[serde(rename = "database.describe_object")]
    DatabaseDescribeObject { source: ObjectRef },
    #[serde(rename = "database.read")]
    DatabaseRead {
        #[serde(flatten)]
        read: ReadOperation,
    },
    #[serde(rename = "database.write")]
    DatabaseWrite {
        #[serde(flatten)]
        write: WriteOperation,
    },
}

/// Forma di lettura di [`Operation`]: le varianti senza campi sono struct,
/// cosi `deny_unknown_fields` rifiuta anche le loro chiavi sconosciute.
///
/// `database.list_catalogs` ammette `source` perche lo schema lo ammette per
/// tutte le ispezioni; la variante non ha un oggetto su cui operare e il
/// valore, validato come `ObjectRef`, non viene conservato.
#[allow(clippy::enum_variant_names)] // specchio dei nomi di `Operation`
#[derive(Deserialize)]
#[serde(tag = "id", deny_unknown_fields)]
enum OperationWire {
    #[serde(rename = "database.test_connection")]
    DatabaseTestConnection {},
    #[serde(rename = "database.list_catalogs")]
    DatabaseListCatalogs {
        #[serde(default, rename = "source")]
        _source: Option<ObjectRef>,
    },
    #[serde(rename = "database.list_schemas")]
    DatabaseListSchemas { source: Option<ObjectRef> },
    #[serde(rename = "database.list_objects")]
    DatabaseListObjects { source: Option<ObjectRef> },
    #[serde(rename = "database.describe_object")]
    DatabaseDescribeObject { source: ObjectRef },
    #[serde(rename = "database.read")]
    DatabaseRead {
        #[serde(flatten)]
        read: ReadOperation,
    },
    #[serde(rename = "database.write")]
    DatabaseWrite {
        #[serde(flatten)]
        write: WriteOperation,
    },
}

impl From<OperationWire> for Operation {
    fn from(wire: OperationWire) -> Self {
        match wire {
            OperationWire::DatabaseTestConnection {} => Self::DatabaseTestConnection,
            OperationWire::DatabaseListCatalogs { .. } => Self::DatabaseListCatalogs,
            OperationWire::DatabaseListSchemas { source } => Self::DatabaseListSchemas { source },
            OperationWire::DatabaseListObjects { source } => Self::DatabaseListObjects { source },
            OperationWire::DatabaseDescribeObject { source } => {
                Self::DatabaseDescribeObject { source }
            }
            OperationWire::DatabaseRead { read } => Self::DatabaseRead { read },
            OperationWire::DatabaseWrite { write } => Self::DatabaseWrite { write },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub schema_version: u32,
    pub connection_ref: String,
    pub provider: ProviderKind,
    pub operation: Operation,
    #[serde(default)]
    pub limits: Limits,
}

#[cfg(test)]
#[path = "plan_like_default_tests.rs"]
mod like_default_tests;
