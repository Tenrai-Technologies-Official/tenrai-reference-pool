use super::*;

fn state(value: serde_json::Value) -> Option<BlockState> {
    Some(serde_json::from_value(value).unwrap())
}

#[test]
fn only_unknown_or_purely_pooled_work_expires_and_progress_or_rewards_are_kept() {
    let id = Hash384([1; 48]);
    let mut findings = Findings::default();
    assert_eq!(findings.note(id, None, 50), Some(UNKNOWN));
    let pooled = serde_json::json!({"state":"pooled","registration_height":null,
        "execution_height":null,"reward":null});
    assert_eq!(findings.note(id, state(pooled), 50), Some(UNREGISTERED));
    for kept in [
        serde_json::json!({"state":"pooled","registration_height":null,"execution_height":null,
            "reward":{"state":"queued","fees":"0","subsidy":"1","payable_from_height":9}}),
        serde_json::json!({"state":"registered","registration_height":6,"execution_height":null}),
        serde_json::json!({"state":"pooled","registration_height":6,"execution_height":null}),
        serde_json::json!({"state":"orphaned","registration_height":null,"execution_height":null}),
        serde_json::json!({"state":"executed","registration_height":6,"execution_height":7,
            "reward":{"state":"paid","fees":"x","subsidy":"1","payable_from_height":9}}),
    ] {
        assert_eq!(findings.note(id, state(kept.clone()), 50), None, "{kept}");
    }
    let paid = serde_json::json!({"state":"executed","registration_height":6,"execution_height":7,
        "reward":{"state":"paid","fees":"5","subsidy":"10","payable_from_height":null}});
    assert_eq!(findings.note(id, state(paid), 50), None);
    assert_eq!(
        findings.stages,
        [
            (id, Stage::Registered),
            (id, Stage::Registered),
            (id, Stage::Executed),
            (id, Stage::Executed)
        ]
    );
    assert_eq!(findings.rewards, [(id, 15, 7)]);
}
