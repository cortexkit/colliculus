//! The person's choice of what may leave their devices, enforced before remote work.

use cortexkit_role_media::{
    bias::{MediaPrivacy, Privacy},
    describe::Kind,
    errors::{Refusal, RefusalClass, RefusalDetail},
};

/// Refuse media the person keeps on their devices, unless a local engine runs it.
///
/// A kind without a rule may go to a cloud engine, as the settings page says for
/// images and calls. Don't use the media contract's `privacy_for` here: it reads a
/// missing rule as "keep local", for apps that receive the rules from this module
/// and must not send media when a rule is absent.
pub fn check_media(privacy: &Privacy, kind: &Kind, local: bool) -> Result<(), Refusal> {
    if !local
        && privacy
            .get(kind)
            .is_some_and(|rule| rule.media == MediaPrivacy::LocalOnly)
    {
        return Err(Refusal::new(
            "privacy_local_only".into(),
            "this media must stay on the person's devices".into(),
            RefusalDetail::new(RefusalClass::Permanent),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_media::bias::PrivacyRule;
    use serde_json::json;

    #[test]
    fn only_a_present_local_only_rule_for_the_same_kind_refuses_a_remote_engine() {
        let mut privacy = Privacy::from([(
            Kind::Transcribe,
            PrivacyRule::new(MediaPrivacy::LocalOnly, true),
        )]);
        let refusal = check_media(&privacy, &Kind::Transcribe, false).unwrap_err();
        assert_eq!(
            serde_json::to_value(refusal).unwrap(),
            json!({"code":"privacy_local_only",
                "message":"this media must stay on the person's devices",
                "detail":{"class":"permanent"}})
        );
        check_media(&privacy, &Kind::Transcribe, true).unwrap();
        check_media(&privacy, &Kind::StreamTranscribe, false).unwrap();
        privacy.insert(
            Kind::Transcribe,
            PrivacyRule::new(MediaPrivacy::RemoteAllowed, false),
        );
        check_media(&privacy, &Kind::Transcribe, false).unwrap();
    }
}
