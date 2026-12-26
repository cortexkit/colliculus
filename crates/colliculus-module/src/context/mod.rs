//! Consumer-facing context seam; input peer clients are supplied by module startup.

pub use colliculus_core::context::{ContextService, StubContext};
use colliculus_core::{
    clock::Clock,
    context::{ContextConfig, PackContextService, FRONT_SUMMARY_TOKENS},
    store::Migration,
};
use std::sync::Arc;
use subc_client_rs::consumer::{CallOptions, SubcConsumer};

mod clients;
mod inputs;
mod usage_reader;
pub use clients::SubcContextInputs;
pub use inputs::DirectoryInputs;
pub(crate) use usage_reader::UsageReaderCatalog;

/// All that GPT-Live's instructions can hold. OpenAI bills a call by its minutes,
/// so there is no reason to ask for less. The call leaves out the oldest summaries
/// that don't fit beside its prompt and the board.
const GPT_LIVE_SUMMARY_TOKENS: u64 = 16_384;

/// Build live context clients on the module's existing consumer. The caller passes
/// `service::lifecycle::launch_call_options()` unchanged so peer calls retain the
/// supervised module's reserved identity. The consumer remains owned by startup.
pub fn service(
    consumer: Arc<SubcConsumer>,
    options: CallOptions,
    clock: Arc<dyn Clock>,
    config: &crate::config::Config,
) -> PackContextService {
    with_inputs(
        Arc::new(SubcContextInputs::new(
            consumer,
            options,
            std::time::Duration::from_secs(config.vendor_timeout_s),
        )),
        clock,
        config,
    )
}

/// Inject the same raw peer boundary used by the live clients and test harness.
pub fn with_inputs(
    inputs: Arc<dyn crate::peers::ContextInputs>,
    clock: Arc<dyn Clock>,
    config: &crate::config::Config,
) -> PackContextService {
    with_directory(Arc::new(DirectoryInputs::new(inputs)), clock, config)
}

pub fn with_directory(
    inputs: Arc<dyn colliculus_core::context::ContextInputs>,
    clock: Arc<dyn Clock>,
    config: &crate::config::Config,
) -> PackContextService {
    PackContextService::new(
        inputs,
        clock,
        ContextConfig {
            privacy: config.privacy.clone(),
            pack_max_bytes: config.pack_max_bytes,
            front_summary_tokens: if config.call_model == crate::config::GPT_LIVE_CALL_MODEL {
                GPT_LIVE_SUMMARY_TOKENS
            } else {
                FRONT_SUMMARY_TOKENS
            },
        },
    )
}

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[cfg(all(test, feature = "test-fakes"))]
mod tests;
