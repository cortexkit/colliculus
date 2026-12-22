//! Whether Model Catalog still stands behind the data it served.
//!
//! Model Catalog writes a trust file. Each time its trust changes the file gets
//! a new id, and data read under an older id must be read again. When a signing
//! key is found to be compromised, the state is `withdrawn` and nothing the
//! catalog ever served may be used. That holds until trust is seen verified
//! again, whatever happens to the file in the meantime.

use super::{result_payload, CatalogError, READ_TIMEOUT};
use crate::peers::{PeerTransport, SubcPeerTransport};
use async_trait::async_trait;
use colliculus_core::catalog::TrustSeen;
use fusiform_protocol::{
    catalog_trust::{CatalogTrustState, CatalogUse},
    catalog_trust_path, read_catalog_trust, CatalogTrust, CatalogTrustStatus,
};
use serde_json::{json, Value};
use std::{
    io,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::{CallOptions, SubcConsumer};
use subc_protocol::BindIdentity;
use tokio::{sync::watch, time::Instant};

/// How long one look at the file, or one status answer, may be used again.
pub(super) const CACHE: Duration = Duration::from_secs(1);

#[async_trait]
pub trait TrustSource: Send + Sync {
    /// The trust file as it is now. `NotFound` means there is no file; any
    /// other error means that the file can't be read or understood.
    fn file(&self) -> io::Result<CatalogTrust>;

    /// The trust `catalog.status` reports, for when there is no file. `None`
    /// is an answer without trust, which comes from an older Model Catalog.
    async fn status(&self) -> Result<Option<CatalogTrust>, CatalogError>;
}

/// Reads the file Model Catalog writes, and asks its status tool.
pub struct TrustReader {
    path: PathBuf,
    transport: Arc<dyn PeerTransport>,
}

impl TrustReader {
    /// `data_dir` is the CortexKit data folder that holds every module's folder.
    pub fn new(data_dir: &std::path::Path, transport: Arc<dyn PeerTransport>) -> Self {
        Self {
            path: catalog_trust_path(data_dir),
            transport,
        }
    }

    pub fn with_consumer(
        data_dir: &std::path::Path,
        consumer: Arc<SubcConsumer>,
        options: CallOptions,
    ) -> Self {
        Self::new(
            data_dir,
            Arc::new(SubcPeerTransport::tool(
                consumer,
                "fusiform",
                BindIdentity::new("colliculus", "peers"),
                options,
            )),
        )
    }
}

#[async_trait]
impl TrustSource for TrustReader {
    fn file(&self) -> io::Result<CatalogTrust> {
        use tokio::runtime::{Handle, RuntimeFlavor};

        // The read blocks, and on Windows it can wait up to 100 ms for a file
        // that is being replaced. Other tasks move off this thread meanwhile.
        match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
            Ok(RuntimeFlavor::MultiThread) => {
                tokio::task::block_in_place(|| read_catalog_trust(&self.path))
            }
            _ => read_catalog_trust(&self.path),
        }
    }

    async fn status(&self) -> Result<Option<CatalogTrust>, CatalogError> {
        let bytes = self
            .transport
            .call("catalog.status", json!({}))
            .await
            .map_err(|_| CatalogError::Unavailable)?;
        let body: Value = serde_json::from_slice(&bytes).map_err(|_| CatalogError::InvalidReply)?;
        let body = result_payload(body);
        // Only a real status answer may count as one without trust; every
        // Model Catalog names its source in it.
        if !body.get("source").is_some_and(Value::is_string) {
            return Err(CatalogError::InvalidReply);
        }
        body.get("trust")
            .map(|trust| {
                serde_json::from_value::<CatalogTrustStatus>(trust.clone())
                    .map(|status| status.trust)
                    .map_err(|_| CatalogError::InvalidReply)
            })
            .transpose()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrustCheck {
    Known(CatalogTrust),
    /// An older Model Catalog, which has no trust to withdraw.
    NotServed,
    /// Trust was last seen withdrawn, and nothing since has said verified.
    Held,
    /// The check can't be made. That is an outage, not a withdrawal.
    Unknown,
}

impl TrustCheck {
    /// Whether data read under `held_id` may be used for a new request.
    pub fn permits(&self, held_id: Option<&str>) -> Result<(), CatalogError> {
        match self {
            Self::Known(trust) => match trust.permits(held_id) {
                CatalogUse::Current => Ok(()),
                CatalogUse::Refresh => Err(CatalogError::Outdated),
                CatalogUse::Withdrawn => Err(CatalogError::Withdrawn),
            },
            Self::NotServed => Ok(()),
            Self::Held => Err(CatalogError::Withdrawn),
            Self::Unknown => Err(CatalogError::TrustUnknown),
        }
    }

    pub fn is_withdrawn(&self) -> bool {
        match self {
            Self::Known(trust) => trust.state == CatalogTrustState::Withdrawn,
            Self::Held => true,
            Self::NotServed | Self::Unknown => false,
        }
    }

    /// The id a verified catalog serves under now.
    pub fn verified_id(&self) -> Option<&str> {
        match self {
            Self::Known(trust) if trust.state == CatalogTrustState::Verified => Some(&trust.id),
            _ => None,
        }
    }

    pub(super) fn id(&self) -> Option<&str> {
        match self {
            Self::Known(trust) => Some(&trust.id),
            _ => None,
        }
    }

    /// The parts that decide what may be used; the others only explain them.
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Known(a), Self::Known(b)) => a.state == b.state && a.id == b.id,
            _ => self == other,
        }
    }
}

#[derive(Clone)]
enum File {
    Trust(CatalogTrust),
    Missing,
    Unreadable,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    Withdrawn,
    Unknown,
}

struct State {
    file: Option<(Instant, File)>,
    /// The last answer about trust while there was no file.
    status: Option<(Instant, TrustCheck)>,
    seen: Option<TrustSeen>,
    /// What the store holds for `seen`.
    saved: Option<TrustSeen>,
    /// The fault last logged, until trust is verified again.
    fault: Option<Fault>,
}

impl State {
    fn known(&mut self, trust: CatalogTrust) -> TrustCheck {
        self.seen = Some(match trust.state {
            CatalogTrustState::Verified => TrustSeen::Verified,
            CatalogTrustState::Withdrawn => TrustSeen::Withdrawn,
            // A catalog waiting for its first release vouches for nothing yet.
            CatalogTrustState::FirstReleasePending if self.held() => return TrustCheck::Held,
            CatalogTrustState::FirstReleasePending => TrustSeen::FirstReleasePending,
        });
        TrustCheck::Known(trust)
    }

    fn unknown(&self) -> TrustCheck {
        if self.held() {
            TrustCheck::Held
        } else {
            TrustCheck::Unknown
        }
    }

    fn held(&self) -> bool {
        self.seen == Some(TrustSeen::Withdrawn)
    }
}

/// One look at trust from what is known without waiting.
pub(super) struct Look {
    pub(super) check: TrustCheck,
    /// There is no file and no recent status answer, so status must be asked.
    pub(super) ask: bool,
}

pub(super) struct Trust {
    source: Arc<dyn TrustSource>,
    state: Mutex<State>,
    asking: tokio::sync::Mutex<()>,
    changes: watch::Sender<TrustCheck>,
}

impl Trust {
    pub(super) fn new(source: Arc<dyn TrustSource>, seen: Option<TrustSeen>) -> Self {
        Self {
            source,
            state: Mutex::new(State {
                file: None,
                status: None,
                seen,
                saved: seen,
                fault: None,
            }),
            asking: tokio::sync::Mutex::new(()),
            changes: watch::channel(TrustCheck::Unknown).0,
        }
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<TrustCheck> {
        self.changes.subscribe()
    }

    /// Looks at the file unless the last look is younger than `max_age`.
    pub(super) fn look(&self, max_age: Duration) -> Look {
        let mut state = self.state.lock().expect("catalog trust poisoned");
        let cached = state
            .file
            .as_ref()
            .filter(|(at, _)| at.elapsed() < max_age)
            .map(|(_, file)| file.clone());
        let file = cached.unwrap_or_else(|| {
            let file = match self.source.file() {
                Ok(trust) => File::Trust(trust),
                Err(error) if error.kind() == io::ErrorKind::NotFound => File::Missing,
                Err(_) => File::Unreadable,
            };
            state.file = Some((Instant::now(), file.clone()));
            file
        });
        let check = match file {
            File::Trust(trust) => {
                state.status = None;
                state.known(trust)
            }
            File::Unreadable => state.unknown(),
            File::Missing if state.seen == Some(TrustSeen::NotServed) => TrustCheck::NotServed,
            File::Missing => {
                let (check, ask) = match &state.status {
                    Some((at, check)) => (check.clone(), at.elapsed() >= CACHE),
                    None => (state.unknown(), true),
                };
                if check == TrustCheck::Held {
                    self.report(&mut state, &check);
                }
                // An unknown is not reported as a change here: whether the
                // check can be made is only known once status was asked.
                return Look { check, ask };
            }
        };
        self.report(&mut state, &check);
        Look { check, ask: false }
    }

    /// The check for a send: a new look at the file, and status when there is
    /// none. An older catalog seen before is used without asking, so an older
    /// catalog that is down does not hold up a send.
    pub(super) async fn check(&self) -> TrustCheck {
        let look = self.look(Duration::ZERO);
        if look.ask {
            self.ask().await
        } else {
            look.check
        }
    }

    /// Like `check`, but asks status again even if an older catalog answered
    /// before, so that its replacement is noticed.
    pub(super) async fn recheck(&self) -> TrustCheck {
        let look = self.look(Duration::ZERO);
        if look.ask || look.check == TrustCheck::NotServed {
            self.ask().await
        } else {
            look.check
        }
    }

    async fn ask(&self) -> TrustCheck {
        let _asking = self.asking.lock().await;
        {
            // Another caller may have asked while this one waited.
            let state = self.state.lock().expect("catalog trust poisoned");
            if let Some((_, check)) = state.status.as_ref().filter(|(at, _)| at.elapsed() < CACHE) {
                return check.clone();
            }
        }
        let answer = tokio::time::timeout(READ_TIMEOUT, self.source.status())
            .await
            .unwrap_or(Err(CatalogError::Timeout));
        // The file wins over status if it appeared in the meantime.
        let wrote_file =
            !matches!(self.source.file(), Err(error) if error.kind() == io::ErrorKind::NotFound);
        if wrote_file {
            return self.look(Duration::ZERO).check;
        }
        let mut state = self.state.lock().expect("catalog trust poisoned");
        let check = match answer {
            Ok(Some(trust)) => state.known(trust),
            // Rolling Model Catalog back to a version without trust, or
            // removing its file, does not undo a withdrawal.
            Ok(None) if state.held() => TrustCheck::Held,
            Ok(None) => {
                state.seen = Some(TrustSeen::NotServed);
                TrustCheck::NotServed
            }
            Err(_) if state.seen == Some(TrustSeen::NotServed) => TrustCheck::NotServed,
            Err(_) => state.unknown(),
        };
        state.status = Some((Instant::now(), check.clone()));
        self.report(&mut state, &check);
        check
    }

    /// A data read was refused as withdrawn. The file normally says so too and
    /// decides then. Without one, the refusal is the only sign of a withdrawal,
    /// and must be remembered before the catalog can be replaced or restarted.
    pub(super) fn refused_as_withdrawn(&self) {
        self.look(Duration::ZERO);
        let mut state = self.state.lock().expect("catalog trust poisoned");
        if matches!(state.file, Some((_, File::Missing))) {
            state.seen = Some(TrustSeen::Withdrawn);
            state.status = Some((Instant::now(), TrustCheck::Held));
            self.report(&mut state, &TrustCheck::Held);
        }
    }

    /// Hands `save` what was last seen if the store does not hold it yet.
    /// A failed save is tried again after the next look.
    pub(super) fn save(&self, save: impl FnOnce(TrustSeen) -> bool) {
        let seen = {
            let state = self.state.lock().expect("catalog trust poisoned");
            if state.seen == state.saved {
                return;
            }
            state.seen
        };
        if seen.is_some_and(save) {
            self.state.lock().expect("catalog trust poisoned").saved = seen;
        }
    }

    fn report(&self, state: &mut State, check: &TrustCheck) {
        let fault = match check {
            TrustCheck::Unknown => Some(Fault::Unknown),
            check if check.is_withdrawn() => Some(Fault::Withdrawn),
            TrustCheck::Known(trust) if trust.state == CatalogTrustState::FirstReleasePending => {
                // Neither a fault nor verified again: nothing to log yet.
                state.fault
            }
            _ => None,
        };
        if fault != state.fault {
            state.fault = fault;
            let trust_id = check.id().unwrap_or_default();
            match fault {
                Some(Fault::Withdrawn) => {
                    tracing::warn!(
                        trust_id,
                        code = "catalog_withdrawn",
                        "model catalog withdrawn"
                    );
                }
                Some(Fault::Unknown) => tracing::warn!(
                    code = super::UNCHECKED_REASON,
                    "model catalog trust can't be checked"
                ),
                None => tracing::info!(trust_id, "model catalog trust verified again"),
            }
        }
        self.changes.send_if_modified(|current| {
            let changed = !current.same(check);
            current.clone_from(check);
            changed
        });
    }
}
