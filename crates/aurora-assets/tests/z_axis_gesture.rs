use aurora_assets::gesture::{Gesture, Step};

fn check_asset(bytes: &[u8], key: u8, command: &str) {
    let gesture = Gesture::decode(bytes).expect("valid LLMultiGesture asset");
    assert_eq!(gesture.key, key);
    assert_eq!(gesture.mask, 1, "Ctrl modifier");
    assert!(gesture.trigger.is_empty());
    assert!(gesture.replacement.is_empty());
    assert_eq!(
        gesture.steps,
        [Step::Chat {
            text: command.to_owned(),
            flags: 0,
        }]
    );
}

#[test]
fn ctrl_pageup_gesture_runs_local_z_up_command() {
    check_asset(include_bytes!("../../../support/gestures/Aurora-Z-Up.gesture"), 0x8e, "/zoffset_up");
}

#[test]
fn ctrl_pagedown_gesture_runs_local_z_down_command() {
    check_asset(
        include_bytes!("../../../support/gestures/Aurora-Z-Down.gesture"),
        0x8f,
        "/zoffset_down",
    );
}
