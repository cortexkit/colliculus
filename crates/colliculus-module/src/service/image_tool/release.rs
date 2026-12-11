use std::time::Duration;

pub(super) const PREFLIGHT: Duration = Duration::from_secs(10);
pub(super) const CARD_EXPIRY: Duration = Duration::from_secs(300);
pub(super) const JOB_BUDGET: Duration = Duration::from_secs(120);
const REPLY_MARGIN: Duration = Duration::from_secs(10);
pub(super) const REPLY_MS: u64 = (PREFLIGHT.as_secs()
    + CARD_EXPIRY.as_secs()
    + JOB_BUDGET.as_secs()
    + super::artifacts::STORAGE_BUDGET.as_secs()
    + REPLY_MARGIN.as_secs())
    * 1_000;

// The role validator needs headroom below its ceiling, independently of framing.
const ROLE_BODY_MAX: usize = cortexkit_role_tool_provider::result::MAX_RESULT_BYTES - 1;
const FRAME_BODY_MAX: usize = subc_protocol::MAX_DELIVERED_FRAME_LEN - subc_protocol::HEADER_LEN;
pub(super) const REPLY_BODY_MAX: usize = if ROLE_BODY_MAX < FRAME_BODY_MAX {
    ROLE_BODY_MAX
} else {
    FRAME_BODY_MAX
};

// Confirm Model Runner's scoped tool call and that existing Locked installs
// receive the new approval setting before serving images.
const MODEL_RUNNER_HEAD_CALL_PINNED: bool = false;
const LOCKED_UPGRADE_PINNED: bool = false;

const _: () = assert!(
    !super::super::IMAGE_TOOLS_ENABLED || (MODEL_RUNNER_HEAD_CALL_PINNED && LOCKED_UPGRADE_PINNED)
);

const _: () =
    assert!(CARD_EXPIRY.as_secs() >= 60 && REPLY_MS >= (CARD_EXPIRY.as_secs() + 200) * 1_000);
