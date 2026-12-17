//! 员工测试推送的文案：固定的标题正文，按目标绑定的语言出，不看载荷。

use super::{AlertCopy, BodyCopy, CopyKind, PushPlan, Shown, TitleCopy, alert};
use flare_im_core_contracts::domain::push_task::{PushDisposition, PushTask};
use flare_im_notify_rules::text::Lang;

pub(super) fn title(lang: Lang) -> &'static str {
    match lang {
        Lang::Zh => "测试通知",
        Lang::En => "Test notification",
    }
}

pub(super) fn body(lang: Lang) -> &'static str {
    match lang {
        Lang::Zh => "这是一条来自控制台的测试推送。",
        Lang::En => "This is a test push from the console.",
    }
}

/// 测试任务的计划：照处置提示，没有发送者、点击目标和点名。
pub(super) fn plan(envelope: &PushTask, disposition: PushDisposition) -> PushPlan {
    let copy = AlertCopy {
        title: TitleCopy::Test,
        body: BodyCopy::Test,
        mention: false,
        sender: None,
        count: 0,
    };
    PushPlan::Alert(alert(
        envelope,
        disposition,
        copy,
        &Shown::generic(CopyKind::Notice),
    ))
}

#[cfg(test)]
mod tests {
    use super::super::push_plan;
    use super::*;
    use flare_im_core_contracts::domain::push_task::{
        AlertClass, PushTaskPayloadKind, TEST_TASK_HEADER,
    };

    fn test_task() -> PushTask {
        PushTask {
            user_id: "u-1".into(),
            message_id: "push-test-1".into(),
            app_id: "app-1".into(),
            // 载荷里业务写什么都不展示。
            push_payload: b"not a notification".to_vec(),
            payload_kind: PushTaskPayloadKind::Notification,
            device_id: "d-1".into(),
            disposition: PushDisposition::Loud,
            alert_class: AlertClass::Normal,
            headers: [(TEST_TASK_HEADER.to_string(), "1".to_string())].into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_test_task_alerts_with_fixed_copy_in_the_binding_language() {
        let PushPlan::Alert(alert) = push_plan(&test_task()).expect("plan") else {
            panic!("a test task alerts");
        };
        let zh = alert.text(Lang::Zh);
        assert_eq!(zh.title, "测试通知");
        assert_eq!(zh.body, "这是一条来自控制台的测试推送。");
        let en = alert.text(Lang::from_locale("en-US"));
        assert_eq!(en.title, "Test notification");
        assert_eq!(en.body, "This is a test push from the console.");
        assert!(alert.play_sound && alert.high_priority);
        assert!(alert.route.is_none() && alert.origin.sender_id.is_empty());
    }

    #[test]
    fn without_the_marker_the_same_task_is_an_ordinary_notification() {
        let mut task = test_task();
        task.headers.clear();
        let PushPlan::Alert(alert) = push_plan(&task).expect("plan") else {
            panic!("a notification alerts");
        };
        assert_ne!(alert.text(Lang::Zh).title, "测试通知");
    }
}
