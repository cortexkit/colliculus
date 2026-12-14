use std::time::Duration;

pub(super) const PREFLIGHT: Duration = Duration::from_secs(10);
pub(super) const JOB_BUDGET: Duration = Duration::from_secs(120);
// Keep the advertised reply window stable for callers of the synchronous tool.
pub(super) const REPLY_MS: u64 = 500_000;

// The role validator needs headroom below its ceiling, independently of framing.
const ROLE_BODY_MAX: usize = cortexkit_role_tool_provider::result::MAX_RESULT_BYTES - 1;
const FRAME_BODY_MAX: usize = subc_protocol::MAX_DELIVERED_FRAME_LEN - subc_protocol::HEADER_LEN;
pub(super) const REPLY_BODY_MAX: usize = if ROLE_BODY_MAX < FRAME_BODY_MAX {
    ROLE_BODY_MAX
} else {
    FRAME_BODY_MAX
};
