//! Envelope di errore pubblico, classificazione del retry e redazione.
//!
//! I messaggi contengono solo contesto operativo: payload, DSN, bind e valori
//! di riga non attraversano questo confine.

use crate::plan::ProviderKind;
use crate::row_diagnostics::RowDiagnostics;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub type Result<T> = std::result::Result<T, DatabaseError>;

pub const PUBLIC_MESSAGE_MAX_CHARS: usize = 2_048;
pub const PUBLIC_RETRY_DELAY_MAX_MS: u64 = 86_400_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCategory {
    InvalidPlan,
    InvalidConfiguration,
    Schema,
    DataMapping,
    Crs,
    Unsupported,
    NotFound,
    Conflict,
    /// Update ottimistico rifiutato: la versione attesa non corrisponde più
    /// allo stato corrente. Distinta da `NotFound` (chiave inesistente) e da
    /// `Conflict` (violazione integrità): il consumer deve poter reagire con
    /// una politica di retry/refresh dedicata.
    ConcurrentModification,
    Authentication,
    Authorization,
    Timeout,
    Cancelled,
    ResourceLimit,
    Io,
    Protocol,
    Transient,
    Execution,
    Internal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorPhase {
    Validate,
    Connect,
    Probe,
    Prepare,
    Read,
    Write,
    Finalize,
    Commit,
    Rollback,
    Cleanup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteEffect {
    None,
    RolledBack,
    Partial,
    Committed,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "delay_ms", rename_all = "snake_case")]
pub enum RetryDisposition {
    Never,
    /// L'operazione e la sessione che l'ha eseguita vanno messe da parte: né
    /// un retry automatico né un riuso della connessione sono autorizzati
    /// finché l'effetto remoto non è stato verificato fuori banda.
    Quarantine,
    Safe,
    RequiresIdempotencyKey,
    RequiresRecovery,
    After(u64),
}

/// Errore pubblico già redatto.
///
/// `message` deve contenere contesto operativo, mai DSN, token, SQL bindato o
/// payload. Il dettaglio vendor appartiene a un sink protetto esterno.
///
/// # Cosa conta come contesto operativo
///
/// La regola "niente payload" da sola non decide i casi di confine, e per un
/// po' e stata applicata a intuito: alcuni messaggi ricopiavano un argomento
/// qualsiasi della riga di comando, altri toglievano perfino il nome della
/// colonna che il chiamante aveva scritto nel proprio piano. Sono due cose
/// diverse, e la differenza e **da dove viene la stringa**.
///
/// Puo comparire nel messaggio cio che il chiamante ha dichiarato in uno slot
/// tipizzato: nomi di colonna, di chiave, di parametro, chiavi di session
/// context, identificatori di oggetto. Sono la sua struttura, li ha scritti
/// lui, e senza di essi l'errore non e azionabile — "una chiave non esiste nel
/// batch" non dice quale.
///
/// Non puo comparire cio che e arrivato in uno slot non ancora validato o che
/// trasporta dati: un argomento posizionale fuori posto (puo essere una DSN,
/// un token, dello SQL), una parola estratta da testo SQL libero, il valore di
/// una cella, il `Display` di un errore di libreria che nomina byte e offset
/// del dato. Li il messaggio dice **quale slot** e sbagliato e quali valori
/// sono ammessi, mai cosa e stato ricevuto.
///
/// La prova di un errore di parsing e la posizione — riga e colonna — non il
/// frammento.
///
/// `diagnostics` è il carrier row-scoped: quando l'esecuzione ha potuto
/// identificare le righe sorgente rifiutate, il documento
/// `plenora-row-diagnostics-v1` viaggia con l'errore invece di essere
/// ricostruito dal testo del messaggio.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("{category:?} during {phase:?} (effect={remote_effect:?}, retry={retry:?}): {message}")]
#[serde(deny_unknown_fields)]
pub struct DatabaseError {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_loss: Option<Box<crate::read_loss::ReadLossReport>>,
    pub category: ErrorCategory,
    pub phase: ErrorPhase,
    pub remote_effect: RemoteEffect,
    pub retry: RetryDisposition,
    pub provider: Option<ProviderKind>,
    pub execution_id: Option<String>,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<Box<RowDiagnostics>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_report: Option<Box<crate::execution_loss::VersionedLossReport>>,
}

// Keep the pre-existing diagnostic representation stable when no read report exists.
impl std::fmt::Debug for DatabaseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut value = formatter.debug_struct("DatabaseError");
        value
            .field("category", &self.category)
            .field("phase", &self.phase)
            .field("remote_effect", &self.remote_effect)
            .field("retry", &self.retry)
            .field("provider", &self.provider)
            .field("execution_id", &self.execution_id)
            .field("message", &self.message)
            .field("diagnostics", &self.diagnostics)
            .field("loss_report", &self.loss_report);
        if let Some(report) = &self.read_loss {
            value.field("read_loss", report);
        }
        value.finish()
    }
}

/// Proiezione JSON conforme a `plenora-error-v1`.
///
/// Il tipo Rust conserva l'accessore nativo `row_diagnostics`; sul filo il
/// documento completo vive in `details.row_diagnostics`, unico punto ammesso
/// dallo schema comune.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublicDatabaseError {
    pub category: ErrorCategory,
    pub phase: ErrorPhase,
    pub remote_effect: RemoteEffect,
    pub retry: RetryDisposition,
    pub provider: Option<ProviderKind>,
    pub execution_id: Option<String>,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<PublicErrorDetails>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublicErrorDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_loss: Option<crate::read_loss::ReadLossReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_diagnostics: Option<RowDiagnostics>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loss_report: Option<crate::execution_loss::VersionedLossReport>,
}

/// La categoria pubblica di un'interruzione, secondo la causa che l'ha
/// prodotta.
///
/// Sta nel core perche provider e retry engine classifichino la stessa causa
/// nello stesso modo.
#[must_use]
pub fn interruption_category(cancellation: &crate::CancellationToken) -> ErrorCategory {
    if cancellation.reason() == Some(crate::CancellationReason::Deadline) {
        ErrorCategory::Timeout
    } else {
        ErrorCategory::Cancelled
    }
}

/// Le quattro coordinate pubbliche che un classificatore assegna a un errore
/// del driver, prima che la regola di fase le completi: la forma unica dei
/// cinque provider. Il messaggio e' gia' redatto.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    /// La categoria pubblica.
    pub category: ErrorCategory,
    /// La disposizione sul retry.
    pub retry: RetryDisposition,
    /// L'effetto remoto provato.
    pub remote_effect: RemoteEffect,
    /// Il messaggio pubblico, gia' redatto.
    pub message: String,
}

impl Verdict {
    /// Un verdetto con le quattro coordinate.
    pub fn new(
        category: ErrorCategory,
        retry: RetryDisposition,
        remote_effect: RemoteEffect,
        message: impl Into<String>,
    ) -> Self {
        Self {
            category,
            retry,
            remote_effect,
            message: message.into(),
        }
    }

    /// Un canale compromesso in una fase mutante: l'effetto resta ignoto e il
    /// retry richiede recovery (ERR-004, ERR-014). Categoria e messaggio restano.
    #[must_use]
    pub const fn ambiguous(mut self) -> Self {
        self.remote_effect = RemoteEffect::Unknown;
        self.retry = RetryDisposition::RequiresRecovery;
        self
    }
}

impl DatabaseError {
    /// L'errore pubblico di un verdetto, attribuito a un provider e a una
    /// fase: la sola forma con cui i classificatori costruiscono un errore.
    #[must_use]
    #[allow(
        clippy::missing_const_for_fn,
        reason = "il distruttore di Verdict (String) non si valuta a compile-time"
    )]
    pub fn classified(
        provider: Option<crate::plan::ProviderKind>,
        phase: ErrorPhase,
        verdict: Verdict,
    ) -> Self {
        Self {
            read_loss: None,
            category: verdict.category,
            phase,
            remote_effect: verdict.remote_effect,
            retry: verdict.retry,
            provider,
            execution_id: None,
            message: verdict.message,
            loss_report: None,
            diagnostics: None,
        }
    }

    /// Costruisce un errore locale non ritentabile e senza effetto remoto.
    ///
    /// `message` deve essere gia redatto secondo il contratto di
    /// [`DatabaseError`]: il costruttore centralizza l'inviluppo sicuro, non
    /// rende pubblicabile un dettaglio del driver o un payload.
    #[must_use]
    pub fn new(
        category: ErrorCategory,
        phase: ErrorPhase,
        provider: Option<ProviderKind>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            category,
            phase,
            remote_effect: RemoteEffect::None,
            retry: RetryDisposition::Never,
            provider,
            execution_id: None,
            message: message.into(),
            loss_report: None,
            diagnostics: None,
            read_loss: None,
        }
    }

    /// Gli assi di un errore dopo un rollback **non confermato**.
    ///
    /// L'ultima fase avviata e il rollback (ERR-003), e senza la sua conferma
    /// l'effetto delle scritture della transazione non e provato (ERR-014):
    /// effetto ignoto e recovery obbligatoria. Una `quarantine` gia decisa
    /// resta, perche e ammessa con un effetto ignoto ed e piu severa.
    /// Categoria e messaggio restano quelli di cio che e fallito.
    #[must_use]
    pub fn after_unconfirmed_rollback(mut self) -> Self {
        self.phase = ErrorPhase::Rollback;
        self.remote_effect = RemoteEffect::Unknown;
        if self.retry != RetryDisposition::Quarantine {
            self.retry = RetryDisposition::RequiresRecovery;
        }
        self
    }

    /// Gli assi di un'interruzione (timeout o cancellazione) arrivata
    /// **dopo l'invio** di un comando.
    ///
    /// Regola unica per tutti gli adapter (ERR-004, ERR-014): con un comando
    /// mutante in volo l'interruzione non prova nulla. Un rollback interrotto
    /// e un rollback non confermato ([`Self::after_unconfirmed_rollback`]);
    /// una scrittura o un commit interrotti hanno effetto ignoto e
    /// richiedono recovery. Le altre fasi restano come sono. Categoria e
    /// messaggio restano quelli dell'interruzione; una `quarantine` gia
    /// decisa resta.
    #[must_use]
    pub fn after_interrupted_send(self) -> Self {
        match self.phase {
            ErrorPhase::Rollback => self.after_unconfirmed_rollback(),
            ErrorPhase::Write | ErrorPhase::Commit => {
                let retry = if self.retry == RetryDisposition::Quarantine {
                    RetryDisposition::Quarantine
                } else {
                    RetryDisposition::RequiresRecovery
                };
                Self {
                    remote_effect: RemoteEffect::Unknown,
                    retry,
                    ..self
                }
            }
            _ => self,
        }
    }

    /// Gli assi di un errore arrivato dopo l'invio di **SQL del chiamante**.
    ///
    /// Il contesto non prova che il comando sia rimasto senza effetto: un DDL
    /// Oracle fa commit implicito di cio che lo precede, una procedura o un
    /// trigger con transazione autonoma fa commit da solo, un batch T-SQL
    /// puo contenere piu istruzioni senza separatori. Stabilirlo
    /// richiederebbe di analizzare l'SQL, e la libreria non lo fa: un
    /// effetto `none` diventa ignoto con recovery, in ogni fase. Un effetto
    /// gia diverso (rollback confermato, parziale) resta; una `quarantine`
    /// gia decisa resta.
    #[must_use]
    pub fn after_unproven_send(self) -> Self {
        if self.remote_effect != RemoteEffect::None {
            return self;
        }
        let retry = if self.retry == RetryDisposition::Quarantine {
            RetryDisposition::Quarantine
        } else {
            RetryDisposition::RequiresRecovery
        };
        Self {
            remote_effect: RemoteEffect::Unknown,
            retry,
            ..self
        }
    }

    #[must_use]
    pub fn invalid_plan(message: impl Into<String>) -> Self {
        Self::new(
            ErrorCategory::InvalidPlan,
            ErrorPhase::Validate,
            None,
            message,
        )
    }

    #[must_use]
    pub fn unsupported(
        provider: ProviderKind,
        phase: ErrorPhase,
        message: impl Into<String>,
    ) -> Self {
        Self::new(ErrorCategory::Unsupported, phase, Some(provider), message)
    }

    #[must_use]
    /// L'errore di un'operazione interrotta, con la **causa** che l'ha
    /// interrotta.
    ///
    /// Una deadline scaduta e un `Timeout`, tutto il resto una `Cancelled`.
    /// La classificazione centralizzata impedisce che provider e retry engine
    /// attribuiscano categorie diverse allo stesso token.
    ///
    /// Gli assi sono quelli di un'interruzione **prima dell'invio**: nessun
    /// effetto. Con il comando gia in volo il chiamante applica
    /// [`Self::after_interrupted_send`].
    pub fn interrupted(
        cancellation: &crate::CancellationToken,
        provider: Option<ProviderKind>,
        phase: ErrorPhase,
        message: impl Into<String>,
    ) -> Self {
        Self {
            category: interruption_category(cancellation),
            ..Self::cancelled(provider, phase, message)
        }
    }

    pub fn cancelled(
        provider: Option<ProviderKind>,
        phase: ErrorPhase,
        message: impl Into<String>,
    ) -> Self {
        Self::new(ErrorCategory::Cancelled, phase, provider, message)
    }

    #[must_use]
    pub fn resource_limit(message: impl Into<String>) -> Self {
        Self::new(
            ErrorCategory::ResourceLimit,
            ErrorPhase::Validate,
            None,
            message,
        )
    }

    /// Un retry **automatico** e autorizzato, senza intervento fuori banda.
    ///
    /// Solo `Safe` e `After` lo sono. `RequiresRecovery` e
    /// `RequiresIdempotencyKey` descrivono un esito che un tentativo cieco
    /// duplicherebbe: il chiamante deve prima verificare l'effetto remoto o
    /// procurarsi una chiave di idempotenza. Consumer come `retry_with_policy`
    /// propagano queste disposizioni al chiamante senza trasformarle in retry
    /// automatici, per evitare di duplicare una scrittura.
    ///
    /// Chi deve distinguere «non ritentabile mai» da «ritentabile dopo
    /// recovery» usa [`Self::requires_manual_recovery`].
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(
            self.retry,
            RetryDisposition::Safe | RetryDisposition::After(_)
        )
    }

    /// Il retry e possibile, ma soltanto dopo un intervento fuori banda.
    ///
    /// Vero per `RequiresRecovery` e `RequiresIdempotencyKey`: l'operazione
    /// non e persa, ma nessun automatismo puo riprenderla da solo.
    #[must_use]
    pub const fn requires_manual_recovery(&self) -> bool {
        matches!(
            self.retry,
            RetryDisposition::RequiresRecovery | RetryDisposition::RequiresIdempotencyKey
        )
    }

    /// Allega la diagnostica row-scoped dopo averne verificato le invarianti.
    ///
    /// # Errors
    ///
    /// Propaga `InvalidPlan` quando il documento non supera la validazione del
    /// contratto: un errore non può trasportare una diagnostica non valida.
    pub fn with_row_diagnostics(mut self, diagnostics: RowDiagnostics) -> Result<Self> {
        diagnostics.validate()?;
        self.diagnostics = Some(Box::new(diagnostics));
        Ok(self)
    }

    #[must_use]
    pub fn row_diagnostics(&self) -> Option<&RowDiagnostics> {
        self.diagnostics.as_deref()
    }

    /// Crea la forma serializzabile comune applicando limiti e retry
    /// conservativi anche ai valori costruiti direttamente dai consumer Rust.
    #[must_use]
    pub fn public_projection(&self) -> PublicDatabaseError {
        let retry = match (self.remote_effect, self.retry) {
            (
                RemoteEffect::Unknown,
                RetryDisposition::Safe
                | RetryDisposition::After(_)
                | RetryDisposition::RequiresIdempotencyKey,
            ) => RetryDisposition::RequiresRecovery,
            (_, RetryDisposition::After(delay)) if delay > PUBLIC_RETRY_DELAY_MAX_MS => {
                RetryDisposition::Never
            }
            (_, retry) => retry,
        };
        PublicDatabaseError {
            category: self.category,
            phase: self.phase,
            remote_effect: self.remote_effect,
            retry,
            provider: self.provider,
            execution_id: self.execution_id.clone(),
            message: bounded_message(&self.message),
            details: (self.diagnostics.is_some()
                || self.loss_report.is_some()
                || self.read_loss.is_some())
            .then(|| PublicErrorDetails {
                read_loss: self.read_loss.as_deref().cloned(),
                row_diagnostics: self.diagnostics.as_deref().cloned(),
                loss_report: self.loss_report.as_deref().cloned(),
            }),
        }
    }
}

fn bounded_message(message: &str) -> String {
    let bounded = message
        .chars()
        .take(PUBLIC_MESSAGE_MAX_CHARS)
        .collect::<String>();
    if bounded.is_empty() {
        "errore database".to_owned()
    } else {
        bounded
    }
}

impl From<arrow_schema::ArrowError> for DatabaseError {
    fn from(_: arrow_schema::ArrowError) -> Self {
        Self::new(
            ErrorCategory::DataMapping,
            ErrorPhase::Read,
            None,
            "schema Arrow non valido",
        )
    }
}

#[cfg(test)]
#[path = "error_tests.rs"]
mod tests;
