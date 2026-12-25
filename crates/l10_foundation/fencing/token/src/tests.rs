use uuid::Uuid;

use super::*;

fn key(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

#[tokio::test]
async fn there_is_no_token_outside_a_scope() {
    assert_eq!(current(), None);
    assert_eq!(current_for(key(1)), None);
}

#[tokio::test]
async fn a_scope_gives_its_token_to_its_own_key_only() {
    let token = Token::new(key(1), 7);
    scope(Some(token), async {
        assert_eq!(current(), Some(token));
        assert_eq!(current_for(key(1)), Some(7));
        assert_eq!(current_for(key(2)), None);
    })
    .await;
    assert_eq!(current(), None);
}

#[tokio::test]
async fn an_inner_scope_replaces_the_outer_one_until_it_ends() {
    let outer = Token::new(key(1), 3);
    let inner = Token::new(key(1), 4);
    scope(Some(outer), async {
        scope(Some(inner), async {
            assert_eq!(current_for(key(1)), Some(4));
        })
        .await;
        scope(None, async {
            assert_eq!(current_for(key(1)), None);
        })
        .await;
        assert_eq!(current_for(key(1)), Some(3));
    })
    .await;
}

#[tokio::test]
async fn spawned_work_is_unfenced_unless_it_re_enters_the_scope() {
    let token = Token::new(key(1), 9);
    scope(Some(token), async {
        let detached = tokio::spawn(async { current() }).await.unwrap();
        assert_eq!(detached, None);
        let carried = current();
        let re_entered = tokio::spawn(scope(carried, async { current() }))
            .await
            .unwrap();
        assert_eq!(re_entered, Some(token));
    })
    .await;
}

#[test]
fn the_display_form_parses_back_and_nothing_else_does() {
    let token = Token::new(key(0xabc), 42);
    assert_eq!(Token::parse(&token.to_string()), Some(token));
    assert_eq!(Token::parse(&format!(" {token} ")), Some(token));
    for raw in [
        "",
        "42",
        "not-a-uuid:1",
        "00000000-0000-0000-0000-000000000abc",
        "00000000-0000-0000-0000-000000000abc:",
        "00000000-0000-0000-0000-000000000abc:-1",
        "00000000-0000-0000-0000-000000000abc:1:2",
    ] {
        assert_eq!(Token::parse(raw), None, "{raw:?}");
    }
}

#[tokio::test]
async fn a_claimant_is_scoped_and_independent_of_the_token() {
    assert_eq!(claimant(), None);
    claimant_scope(Some("op-1".to_owned()), async {
        assert_eq!(claimant().as_deref(), Some("op-1"));
        assert_eq!(current(), None);
        scope(Some(Token::new(key(1), 2)), async {
            assert_eq!(claimant().as_deref(), Some("op-1"));
        })
        .await;
        claimant_scope(None, async { assert_eq!(claimant(), None) }).await;
    })
    .await;
    assert_eq!(claimant(), None);
}

#[tokio::test]
async fn a_token_set_later_fences_every_task_that_re_entered_the_scope() {
    let token = Token::new(key(1), 5);
    let attachment: Arc<dyn Any + Send + Sync> = Arc::new(7_u32);
    scope_attached(attachment, async {
        assert_eq!(current(), None);
        let found = attachment_value();
        assert_eq!(found, Some(7));
        let (ready, wait) = tokio::sync::oneshot::channel::<()>();
        let detached = tokio::spawn(enter(handle(), async move {
            wait.await.unwrap();
            current()
        }));
        assert!(set(token));
        ready.send(()).unwrap();
        assert_eq!(detached.await.unwrap(), Some(token));
        assert_eq!(current(), Some(token));
        let copied = tokio::spawn(scope(None, async { current() }))
            .await
            .unwrap();
        assert_eq!(copied, None);
    })
    .await;
    assert!(!set(token));
    assert_eq!(current(), None);
}

fn attachment_value() -> Option<u32> {
    attachment().and_then(|value| value.downcast_ref::<u32>().copied())
}

#[tokio::test]
async fn entering_no_handle_runs_unfenced() {
    let token = Token::new(key(1), 2);
    scope(Some(token), async {
        assert_eq!(enter(None, async { current() }).await, None);
        let (inside, released) = enter_releasing(handle(), async {
            mark_released();
            current()
        })
        .await;
        assert_eq!((inside, released), (Some(token), true));
    })
    .await;
}
