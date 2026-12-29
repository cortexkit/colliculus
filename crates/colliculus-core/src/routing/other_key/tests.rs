use super::*;
use crate::objects::not_implemented;
use cortexkit_role_media::errors::{Refusal, RefusalClass, RefusalDetail};
use serde_json::json;
use std::{collections::VecDeque, sync::Mutex};

#[test]
fn routing_other_key_contract_vector_decodes_only_for_an_advertised_group() {
    use cortexkit_role_routing::account::{
        parse_account_for_request, parse_account_for_request_serving,
    };
    // The routing role crate's spending-limit-rules.json uses the same question
    // for a runner changing keys and for a media job that hasn't started.
    let wire = json!({
        "provider":"example-metered","model":"example-model","conversation_key":"example-chat",
        "admission_id":"example-new-admission","decision_id":"example-decision",
        "other_key":{"admission_id":"example-present-admission","limited_keys":["example-key-a"]}
    });
    assert!(parse_account_for_request(&wire).is_err());
    let parsed = parse_account_for_request_serving(&wire, &[MEDIA_OTHER_KEY]).unwrap();
    assert_eq!(
        parsed.other_key.as_ref().unwrap().limited_keys,
        ["example-key-a"]
    );
    assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
}

struct TestClock(Instant);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.elapsed().as_millis() as u64
    }
}

fn grant(id: &str, credential: &str) -> AccountForAnswer {
    serde_json::from_value(json!({
        "admission":{"id":id,"state":"active"},
        "account":{"provider":"fictional","account_id":"account","credential_id":credential,"method":"api_key"},
        "pin":{"id":"pin","generation":1,"affinity_expires_at_ms":1000,"admission_valid_until_ms":1000,"lease_valid_until_ms":1000,"mode":"admit"},
        "reason":{"code":"headroom","decision_id":"decision","policy_version":"1","quota_age_band":"fresh"}
    })).unwrap()
}

enum Reply {
    Key(&'static str),
    Silent,
    Refusal,
    Lost,
}

struct Router {
    supported: bool,
    replies: Mutex<VecDeque<Reply>>,
    questions: Mutex<Vec<AccountForRequest>>,
    releases: Mutex<Vec<String>>,
}

#[async_trait]
impl RoutingService for Router {
    async fn capability_groups(&self) -> Option<Vec<String>> {
        Some(if self.supported {
            vec![MEDIA_OTHER_KEY.into(), ACCOUNT_RELEASE.into()]
        } else {
            vec![]
        })
    }

    async fn account_for(&self, question: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.questions.lock().unwrap().push(question.clone());
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Reply::Refusal);
        match reply {
            Reply::Key(key) => Ok(grant(&question.admission_id, key)),
            Reply::Silent => std::future::pending().await,
            Reply::Refusal => Err(not_implemented("fixture refused another admission")),
            Reply::Lost => Err(Refusal::new(
                "routing_unavailable".into(),
                "fixture lost reply".into(),
                RefusalDetail::new(RefusalClass::Transient),
            )),
        }
    }

    async fn account_release(&self, request: AccountReleaseRequest) -> Result<(), Refusal> {
        self.releases.lock().unwrap().push(request.admission_id);
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Verdict {
    Room,
    Own(&'static str),
    Other(&'static str),
}

struct Spending {
    verdicts: VecDeque<Verdict>,
    checked: Vec<String>,
    deadlines: Vec<Instant>,
}

#[async_trait]
impl PayingKeyCheck for Spending {
    type Allowed = ();
    type Error = &'static str;

    async fn paying_key_check(
        &mut self,
        key: &str,
        until: Instant,
    ) -> Result<(), KeyRefusal<Self::Error>> {
        self.checked.push(key.into());
        self.deadlines.push(until);
        match self.verdicts.pop_front().unwrap() {
            Verdict::Room => Ok(()),
            Verdict::Own(error) => Err(KeyRefusal {
                error,
                own_limit: true,
            }),
            Verdict::Other(error) => Err(KeyRefusal::terminal(error)),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn routing_key_search_preserves_the_refusal_and_uses_one_deadline() {
    use Reply::*;
    use Verdict::*;
    for (supported, replies, verdicts, expected, questions, released, final_key) in [
        (
            false,
            vec![],
            vec![Own("first refusal")],
            Err("first refusal"),
            0,
            0,
            "first",
        ),
        (
            true,
            vec![Refusal],
            vec![Own("first refusal")],
            Err("first refusal"),
            1,
            0,
            "first",
        ),
        (
            true,
            vec![Silent],
            vec![Own("first refusal")],
            Err("first refusal"),
            1,
            0,
            "first",
        ),
        (
            true,
            vec![Key("first")],
            vec![Own("first refusal")],
            Err("first refusal"),
            1,
            1,
            "first",
        ),
        (
            true,
            vec![],
            vec![Other("pending")],
            Err("pending"),
            0,
            0,
            "first",
        ),
        (
            true,
            vec![Lost, Key("second")],
            vec![Own("first refusal"), Room],
            Ok(()),
            2,
            1,
            "second",
        ),
        (
            true,
            vec![Key("second"), Refusal],
            vec![Own("first refusal"), Own("second refusal")],
            Err("first refusal"),
            2,
            1,
            "second",
        ),
        (
            true,
            vec![Key("second")],
            vec![Own("first refusal"), Other("wider refusal")],
            Err("wider refusal"),
            1,
            1,
            "second",
        ),
        (
            true,
            vec![Key("second")],
            vec![Own("first refusal"), Other("unanswered")],
            Err("unanswered"),
            1,
            1,
            "second",
        ),
    ] {
        let asked = verdicts.len();
        let router = Router {
            supported,
            replies: Mutex::new(replies.into()),
            questions: Mutex::default(),
            releases: Mutex::default(),
        };
        let clock = TestClock(Instant::now());
        let until = Instant::now() + Duration::from_millis(10);
        let route = AccountForRequest::new("fictional", "engine", "conversation", "initial")
            .with_decision_id("decision")
            .with_hold_wait_max_s(0);
        let mut current = grant("initial", "first");
        let mut spending = Spending {
            verdicts: verdicts.into(),
            checked: vec![],
            deadlines: vec![],
        };
        let mut last_release = None;
        let result = check(
            &mut spending,
            &router,
            &clock,
            &mut current,
            until,
            |r| replace_live_key(&router, &clock, &route, r),
            |release, allowed, _| {
                last_release = Some((release, allowed));
                std::future::ready(())
            },
        )
        .await;
        if let Some((old, allowed)) = last_release {
            release(&router, allowed, &old.admission.id).await;
        }
        assert_eq!(result, expected);
        assert_eq!(spending.checked, ["first", "second"][..asked]);
        assert_eq!(spending.deadlines, vec![until; asked]);
        assert_eq!(router.releases.lock().unwrap().len(), released);
        assert_eq!(current.account.credential_id, final_key);
        let requests = router.questions.lock().unwrap();
        assert_eq!(requests.len(), questions);
        if let Some(next) = requests.first() {
            let other = next.other_key.as_ref().unwrap();
            assert_ne!(next.admission_id, route.admission_id);
            assert_eq!(other.admission_id, route.admission_id);
            assert_eq!(other.limited_keys, ["first"]);
            let mut original = next.clone();
            original.other_key = None;
            original.admission_id.clone_from(&route.admission_id);
            assert_eq!(original, route);
        }
        if let [first, second] = requests.as_slice() {
            if expected.is_ok() {
                assert_eq!(first, second);
            } else {
                let other = second.other_key.as_ref().unwrap();
                assert_eq!(other.admission_id, first.admission_id);
                assert_eq!(other.limited_keys, ["first", "second"]);
            }
        }
    }
}
