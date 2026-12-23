//! Gemini fixture vendor: one interaction, fresh passes and the fixture usage envelopes.

use super::*;
use colliculus_engines::{engine::EngineFailure, gemini_live::*};
use cortexkit_role_media::{
    describe::Kind,
    realtime::CallReportBody,
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};

pub fn is_live(engine: &Engine) -> bool {
    engine.kind == Kind::Realtime && LiveModel::from_name(&engine.model).is_some()
}

pub const SAMPLE_CONNECT_URL: &str = "https://example.invalid/gemini-live/connect";
pub const SAMPLE_INTERACTION: &str = "example-gemini-interaction";
pub const SAMPLE_PASS: &str = "invented-fixed-gemini-pass";
const SAMPLE_REVOKE_SUFFIX: &str =
    "1111111111111111111111111111111111111111111111111111111111111111";

#[derive(Default)]
pub struct Adapter {
    sample: bool,
}

impl Adapter {
    pub fn sample() -> Self {
        Self { sample: true }
    }
}

#[async_trait]
impl GeminiLiveEngine for Adapter {
    fn usage_reader(&self, reader: UsageReader) -> UsageReader {
        if self.sample {
            reader
        } else {
            read_usage
        }
    }

    async fn create(&self, _: CreateRequest<'_>) -> Result<String, CreateError> {
        Ok(if self.sample {
            SAMPLE_INTERACTION.into()
        } else {
            format!("invented-interaction-{}", uuid::Uuid::new_v4())
        })
    }

    async fn mint(
        &self,
        _: InteractionRequest<'_>,
        lifetime: PassLifetime,
    ) -> Result<MintedPass, EngineFailure> {
        let suffix = if self.sample {
            SAMPLE_REVOKE_SUFFIX.into()
        } else {
            format!(
                "{:032x}{:032x}",
                uuid::Uuid::new_v4().as_u128(),
                uuid::Uuid::new_v4().as_u128()
            )
        };
        let expires_at_ms = lifetime.bound_ms.min(
            lifetime
                .issued_at_ms
                .saturating_add(lifetime.token_max_ttl_ms),
        );
        Ok(MintedPass {
            pass: PhoneSecret::new(if self.sample {
                SAMPLE_PASS.into()
            } else {
                format!("invented-pass/{suffix}")
            }),
            connect_url: PhoneSecret::new(if self.sample {
                SAMPLE_CONNECT_URL.into()
            } else {
                "https://127.0.0.1/invented-connect".into()
            }),
            revoke_id: RevokeId::from_suffix(&suffix).unwrap(),
            expires_at_ms,
            vendor_expires_at_ms: expires_at_ms.div_ceil(1000) * 1000,
        })
    }

    async fn revoke(&self, _: InteractionRequest<'_>, _: &RevokeId) -> Result<(), EngineFailure> {
        Ok(())
    }

    async fn cancel(&self, _: InteractionRequest<'_>) -> Result<CancelOutcome, EngineFailure> {
        Ok(CancelOutcome::Cancelled)
    }
}

fn read_usage(reports: &[CallReportBody]) -> (Vec<Measurement>, bool) {
    let mut turns = 0_u64;
    let mut total = None;
    for report in reports {
        for event in &report.usage {
            let Some(input) = event["input_tokens"].as_u64() else {
                continue;
            };
            match event["type"].as_str() {
                Some("kit_turn") => turns = turns.saturating_add(input),
                Some("kit_totals") if total.is_none_or(|(seq, _)| report.seq >= seq) => {
                    total = Some((report.seq, input));
                }
                _ => {}
            }
        }
    }
    let count = total.map_or(turns, |(_, input)| input);
    let measurements = (count != 0)
        .then(|| {
            Measurement::new(
                MeasurementRole::Input,
                Unit::Token,
                count.to_string(),
                Measure::Billed,
                Source::VendorReply,
            )
        })
        .into_iter()
        .collect();
    (measurements, total.is_none())
}
