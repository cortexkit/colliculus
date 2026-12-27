use super::*;
use crate::{
    peers::fake::{RecordingVault, VaultCall, VaultListReply, VaultWatchReply},
    vault::ScopedVault,
};
use cortexkit_claustrum_client::CredentialErrorClass;

fn key(provider: Option<&str>, usable: bool) -> ListedKey {
    ListedKey {
        credential_id: "invented-inventory-credential".into(),
        provider_ids: provider.into_iter().map(str::to_owned).collect(),
        fusiform_provider_id: None,
        usable,
        hosts: None,
    }
}

async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

fn count(recording: &RecordingVault, call: VaultCall) -> usize {
    recording
        .calls()
        .iter()
        .filter(|value| **value == call)
        .count()
}

#[test]
fn provider_keys_distinguishes_unread_absent_unusable_and_usable() {
    assert_eq!(
        InventorySnapshot::Unknown.provider_keys("openai"),
        ProviderKeys::Unread
    );
    let mut keys = vec![
        key(None, true),
        key(Some("openai"), false),
        key(Some("google"), true),
        ListedKey {
            fusiform_provider_id: Some("openai".into()),
            ..key(Some("openai-platform"), false)
        },
    ];
    let inventory = InventorySnapshot::Known(keys.clone());
    assert_eq!(
        inventory.provider_keys("invented-provider"),
        ProviderKeys::None
    );
    assert_eq!(inventory.provider_keys("google"), ProviderKeys::Usable);
    assert_eq!(
        inventory.provider_keys("openai-platform"),
        ProviderKeys::None
    );
    assert_eq!(
        inventory.provider_keys("openai"),
        ProviderKeys::Unusable(["openai", "openai-platform"].into()),
    );
    keys.push(key(Some("openai"), true));
    assert_eq!(
        InventorySnapshot::Known(keys).provider_keys("openai"),
        ProviderKeys::Usable
    );
}

#[test]
fn a_key_is_the_only_one_if_its_account_has_no_other_usable_key() {
    let listed = |id: &str, account: &str, usable| ListedKey {
        credential_id: id.into(),
        provider_ids: vec![account.into()],
        fusiform_provider_id: Some("openai".into()),
        usable,
        hosts: None,
    };
    let only = |keys| {
        let inventory = VaultInventory::default();
        inventory.state.send_replace(keys);
        inventory.only_key("openai", "openai-platform")
    };
    assert_eq!(only(InventorySnapshot::Unknown), None);
    let mut keys = vec![
        listed("spent-key", "openai-platform", false),
        listed("other-account", "openai-codex", true),
    ];
    assert_eq!(only(InventorySnapshot::Known(keys.clone())), None);
    keys.push(listed("paying-key", "openai-platform", true));
    assert_eq!(
        only(InventorySnapshot::Known(keys.clone())).as_deref(),
        Some("paying-key")
    );
    keys.push(listed("second-key", "openai-platform", true));
    assert_eq!(only(InventorySnapshot::Known(keys)), None);
}

#[tokio::test(start_paused = true)]
async fn timed_out_change_read_keeps_inventory_and_retries_without_another_notice() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list(vec![
        VaultListReply::Entries(vec![key(Some("openai"), true)]),
        VaultListReply::Pending,
        VaultListReply::Entries(vec![key(Some("google"), true)]),
    ]);
    let (notices, watch) = RecordingVault::watch_channel();
    recording.script_watch(vec![watch]);
    let inventory = VaultInventory::default();
    let mut updates = inventory.subscribe();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = Arc::new(ScopedVault::new(recording.clone()));
        async move { inventory.run(vault).await }
    });
    settle().await;
    assert!(inventory.snapshot().has_usable_key("openai"));
    updates.borrow_and_update();
    notices.send(()).unwrap();
    settle().await;
    tokio::time::advance(Duration::from_secs(9)).await;
    settle().await;
    assert_eq!(count(&recording, VaultCall::List), 2);
    assert!(inventory.snapshot().has_usable_key("openai"));
    assert!(!updates.has_changed().unwrap());
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    assert!(inventory.snapshot().has_usable_key("openai"));
    tokio::time::advance(Duration::from_secs(4)).await;
    settle().await;
    assert_eq!(count(&recording, VaultCall::List), 2);
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    assert_eq!(count(&recording, VaultCall::List), 3);
    assert_eq!(count(&recording, VaultCall::Watch), 1);
    assert!(updates.has_changed().unwrap());
    assert!(updates.borrow_and_update().has_usable_key("google"));
    assert!(!inventory.snapshot().has_usable_key("openai"));
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn closed_watch_reopens_after_backoff_and_rereads_without_a_notice() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list(vec![
        VaultListReply::Entries(vec![key(Some("openai"), true)]),
        VaultListReply::Entries(vec![]),
    ]);
    let (first, watch1) = RecordingVault::watch_channel();
    let (_second, watch2) = RecordingVault::watch_channel();
    recording.script_watch(vec![watch1, watch2]);
    let inventory = VaultInventory::default();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = Arc::new(ScopedVault::new(recording.clone()));
        async move { inventory.run(vault).await }
    });
    settle().await;
    drop(first);
    settle().await;
    tokio::time::advance(Duration::from_secs(4)).await;
    settle().await;
    assert!(inventory.snapshot().has_usable_key("openai"));
    assert_eq!(count(&recording, VaultCall::Watch), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    assert_eq!(count(&recording, VaultCall::Watch), 2);
    assert_eq!(count(&recording, VaultCall::List), 2);
    assert_eq!(inventory.snapshot(), InventorySnapshot::Known(vec![]));
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn failed_lists_retry_from_five_seconds_doubling_to_sixty_while_unknown() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list(
        (0..6)
            .map(|_| VaultListReply::Error(CredentialErrorClass::Transport))
            .chain([VaultListReply::Entries(vec![])])
            .collect(),
    );
    let (_notices, watch) = RecordingVault::watch_channel();
    recording.script_watch(vec![watch]);
    let inventory = VaultInventory::default();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = Arc::new(ScopedVault::new(recording.clone()));
        async move { inventory.run(vault).await }
    });
    settle().await;
    for (index, seconds) in [5, 10, 20, 40, 60, 60].into_iter().enumerate() {
        assert_eq!(inventory.snapshot(), InventorySnapshot::Unknown);
        tokio::time::advance(Duration::from_secs(seconds - 1)).await;
        settle().await;
        assert_eq!(count(&recording, VaultCall::List), index + 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        settle().await;
        assert_eq!(count(&recording, VaultCall::List), index + 2);
    }
    assert_eq!(inventory.snapshot(), InventorySnapshot::Known(vec![]));
    assert_eq!(count(&recording, VaultCall::Watch), 1);
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn failed_watch_opens_back_off_independently_and_success_rereads_inventory() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list(vec![
        VaultListReply::Entries(vec![key(Some("openai"), true)]),
        VaultListReply::Entries(vec![]),
    ]);
    let (_notices, watch) = RecordingVault::watch_channel();
    recording.script_watch(
        (0..6)
            .map(|_| VaultWatchReply::Error(CredentialErrorClass::Transport))
            .chain([watch])
            .collect(),
    );
    let inventory = VaultInventory::default();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = Arc::new(ScopedVault::new(recording.clone()));
        async move { inventory.run(vault).await }
    });
    settle().await;
    for (index, seconds) in [5, 10, 20, 40, 60, 60].into_iter().enumerate() {
        assert!(inventory.snapshot().has_usable_key("openai"));
        tokio::time::advance(Duration::from_secs(seconds - 1)).await;
        settle().await;
        assert_eq!(count(&recording, VaultCall::Watch), index + 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        settle().await;
        assert_eq!(count(&recording, VaultCall::Watch), index + 2);
    }
    assert_eq!(count(&recording, VaultCall::List), 2);
    assert_eq!(inventory.snapshot(), InventorySnapshot::Known(vec![]));
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn startup_list_is_bounded_and_failure_never_publishes_an_empty_inventory() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list(vec![VaultListReply::Pending]);
    let inventory = VaultInventory::default();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = ScopedVault::new(recording.clone());
        async move { inventory.refresh(&vault).await }
    });
    settle().await;
    tokio::time::advance(Duration::from_secs(9)).await;
    settle().await;
    assert!(!task.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    settle().await;
    assert!(!task.await.unwrap());
    assert_eq!(inventory.snapshot(), InventorySnapshot::Unknown);
    assert_eq!(recording.calls(), vec![VaultCall::List]);
}

#[tokio::test(start_paused = true)]
async fn hung_watch_open_does_not_delay_the_list_retry() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list(vec![
        VaultListReply::Error(CredentialErrorClass::Transport),
        VaultListReply::Entries(vec![]),
    ]);
    recording.script_watch(vec![VaultWatchReply::Pending]);
    let inventory = VaultInventory::default();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = Arc::new(ScopedVault::new(recording.clone()));
        async move { inventory.run(vault).await }
    });
    settle().await;
    assert_eq!(recording.calls(), vec![VaultCall::Watch, VaultCall::List]);
    assert_eq!(inventory.snapshot(), InventorySnapshot::Unknown);
    tokio::time::advance(Duration::from_secs(5)).await;
    settle().await;
    assert_eq!(count(&recording, VaultCall::List), 2);
    assert_eq!(count(&recording, VaultCall::Watch), 1);
    assert_eq!(inventory.snapshot(), InventorySnapshot::Known(vec![]));
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn changes_during_a_read_coalesce_without_starting_overlapping_reads() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list(vec![
        VaultListReply::Pending,
        VaultListReply::Entries(vec![]),
    ]);
    let (notices, watch) = RecordingVault::watch_channel();
    recording.script_watch(vec![watch]);
    let inventory = VaultInventory::default();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = Arc::new(ScopedVault::new(recording.clone()));
        async move { inventory.run(vault).await }
    });
    settle().await;
    notices.send(()).unwrap();
    notices.send(()).unwrap();
    settle().await;
    assert_eq!(count(&recording, VaultCall::List), 1);
    tokio::time::advance(Duration::from_secs(10)).await;
    settle().await;
    assert_eq!(count(&recording, VaultCall::List), 2);
    assert_eq!(inventory.snapshot(), InventorySnapshot::Known(vec![]));
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn watches_that_close_without_notices_keep_the_exponential_reopen_backoff() {
    let recording = Arc::new(RecordingVault::new());
    recording.script_list((0..7).map(|_| VaultListReply::Entries(vec![])).collect());
    recording.script_watch(
        (0..7)
            .map(|_| VaultWatchReply::Notices(Box::pin(futures_util::stream::empty())))
            .collect(),
    );
    let inventory = VaultInventory::default();
    let task = tokio::spawn({
        let inventory = inventory.clone();
        let vault = Arc::new(ScopedVault::new(recording.clone()));
        async move { inventory.run(vault).await }
    });
    settle().await;
    for (index, seconds) in [5, 10, 20, 40, 60, 60].into_iter().enumerate() {
        tokio::time::advance(Duration::from_secs(seconds - 1)).await;
        settle().await;
        assert_eq!(count(&recording, VaultCall::Watch), index + 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        settle().await;
        assert_eq!(count(&recording, VaultCall::Watch), index + 2);
        assert_eq!(count(&recording, VaultCall::List), index + 2);
    }
    task.abort();
}
