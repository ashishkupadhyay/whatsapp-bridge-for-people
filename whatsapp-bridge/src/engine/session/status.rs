//! Where the connection stands. It changes only on what WhatsApp and the library say, never on a
//! timer (REL-SYNC-01).

use std::time::Duration;
use whatsapp_rust::types::events::{Event, EventInterest, EventKind};

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) struct Status {
    pub(crate) phase: Phase,
    /// The messages that waited on the server, while they come in. 0 when all are here.
    pub(crate) catching_up: u32,
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) enum Phase {
    /// Not connected, or not any more. The library keeps trying.
    Connecting,
    /// This PC isn't linked yet: the phone has to scan this code, which is valid for so long.
    /// Whoever has the code can link, so it goes nowhere but on the screen.
    Linking { code: String, valid: Duration },
    Connected,
    /// No more tries in this session.
    Ended(End),
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(crate) enum End {
    /// Nobody scanned the codes in time, or linking failed. A new session gives new codes.
    NotLinked,
    /// Unlinked on the phone. This PC has to be linked again.
    LoggedOut(Logout),
    /// Another program connected as this device.
    Replaced,
    /// WhatsApp blocked the account for so long.
    Banned(Duration),
    /// WhatsApp doesn't accept this version of the library any more.
    Outdated,
    /// WhatsApp refused the connection for another reason.
    Refused,
}

/// Why WhatsApp ended the link, for the app's log (C3a test: the reason wasn't kept). Codes only,
/// nothing of the account (SEC-LOG-01).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Logout {
    /// The server's code: 401 logged out, 403 locked, 406 unknown, 516 or another for a removal.
    pub(crate) code: i32,
    /// Refused while connecting, rather than ended while connected.
    pub(crate) on_connect: bool,
    /// A `<conflict type="device_removed">`: the phone, or another linked device, removed this one.
    pub(crate) device_removed: bool,
}

impl Logout {
    fn of(event: &whatsapp_rust::types::events::LoggedOut) -> Self {
        let device_removed = event.raw.as_ref().is_some_and(|raw| {
            raw.get_children_by_tag("conflict").any(|conflict| conflict.attrs().optional_string("type").as_deref() == Some("device_removed"))
        });
        Self { code: event.reason.code(), on_connect: event.on_connect, device_removed }
    }
}

impl Status {
    pub(super) const START: Self = Self { phase: Phase::Connecting, catching_up: 0 };

    pub(super) fn interest() -> EventInterest {
        EventInterest::of(&[
            EventKind::Connected,
            EventKind::Disconnected,
            EventKind::OfflineSyncPreview,
            EventKind::OfflineSyncCompleted,
            EventKind::OfflineSyncInterrupted,
            EventKind::PairingQrCode,
            EventKind::PairingQrCodesExhausted,
            EventKind::PairSuccess,
            EventKind::PairError,
            EventKind::LoggedOut,
            EventKind::StreamReplaced,
            EventKind::TemporaryBan,
            EventKind::ClientOutdated,
            EventKind::ConnectFailure,
        ])
    }

    /// Takes in one event. `false`: it changed nothing.
    pub(super) fn update(&mut self, event: &Event) -> bool {
        if matches!(self.phase, Phase::Ended(_)) {
            return false;
        }
        let before = self.clone();
        match event {
            Event::Connected(_) => self.phase = Phase::Connected,
            // The count can come before `Connected`, and after it.
            Event::OfflineSyncPreview(e) => self.catching_up = u32::try_from(e.messages).unwrap_or_default(),
            // After an interruption the next connection begins with a new count.
            Event::OfflineSyncCompleted(_) | Event::OfflineSyncInterrupted(_) => self.catching_up = 0,
            Event::Disconnected(_) => *self = Self::START,
            Event::PairingQrCode(e) => self.phase = Phase::Linking { code: e.code.clone(), valid: e.timeout },
            // Linked. The library connects again, as this device.
            Event::PairSuccess(_) => self.phase = Phase::Connecting,
            Event::PairError(_) | Event::PairingQrCodesExhausted(_) => self.end(End::NotLinked),
            Event::LoggedOut(e) => self.end(End::LoggedOut(Logout::of(e))),
            Event::StreamReplaced(_) => self.end(End::Replaced),
            Event::TemporaryBan(e) => self.end(End::Banned(e.expire.to_std().unwrap_or_default())),
            Event::ClientOutdated(_) => self.end(End::Outdated),
            Event::ConnectFailure(e) if !e.reason.should_reconnect() => self.end(End::Refused),
            _ => {}
        }
        *self != before
    }

    fn end(&mut self, end: End) {
        *self = Self { phase: Phase::Ended(end), catching_up: 0 };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use whatsapp_rust::types::events as e;

    fn after(events: &[Event]) -> Status {
        let mut status = Status::START;
        for event in events {
            assert!(Status::interest().wants(event.kind()), "{:?} never gets here", event.kind());
            status.update(event);
        }
        status
    }

    fn preview(messages: i32) -> Event {
        let preview = e::OfflineSyncPreview::builder().total(messages + 3).messages(messages).app_data_changes(0);
        Event::OfflineSyncPreview(preview.notifications(3).receipts(0).calls(0).statuses(0).build())
    }

    fn connected() -> Event {
        Event::Connected(e::Connected::builder().build())
    }

    fn refused(reason: e::ConnectFailureReason) -> Event {
        Event::ConnectFailure(e::ConnectFailure::builder().reason(reason).build())
    }

    #[test]
    fn messages_that_waited_are_counted_until_all_are_here() {
        let both = Status { phase: Phase::Connected, catching_up: 240 };
        assert_eq!(after(&[preview(240), connected()]), both);
        assert_eq!(after(&[connected(), preview(240)]), both);
        let done = Event::OfflineSyncCompleted(e::OfflineSyncCompleted::builder().count(243).build());
        assert_eq!(after(&[preview(240), connected(), done]).catching_up, 0);
        let lost = Event::OfflineSyncInterrupted(e::OfflineSyncInterrupted::builder().total(243).delivered(5).build());
        assert_eq!(after(&[connected(), preview(240), lost]).catching_up, 0);
    }

    #[test]
    fn linking_shows_each_code_and_then_connects() {
        let code = |code: &str| {
            let code = e::PairingQrCode::builder().code(code.into()).timeout(Duration::from_secs(20)).build();
            Event::PairingQrCode(code)
        };
        let second = Phase::Linking { code: "2".into(), valid: Duration::from_secs(20) };
        assert_eq!(after(&[code("1"), code("2")]).phase, second);
        let pair = e::PairSuccess::builder().id("1@s.whatsapp.net".parse().expect("ID")).lid("2@lid".parse().expect("ID"));
        let linked = Event::PairSuccess(pair.business_name(String::new()).platform(String::new()).build());
        assert_eq!(after(&[code("1"), linked.clone()]).phase, Phase::Connecting);
        assert_eq!(after(&[code("1"), linked, connected()]).phase, Phase::Connected);
        let nobody = Event::PairingQrCodesExhausted(e::PairingQrCodesExhausted::builder().disconnected(true).build());
        assert_eq!(after(&[code("1"), nobody]).phase, Phase::Ended(End::NotLinked));
    }

    #[test]
    fn only_a_final_no_ends_the_session() {
        use e::ConnectFailureReason as Reason;
        assert_eq!(after(&[refused(Reason::ServiceUnavailable)]), Status::START);
        assert_eq!(after(&[refused(Reason::BadUserAgent)]).phase, Phase::Ended(End::Refused));
        let logged_out = e::LoggedOut::builder().on_connect(false).reason(Reason::LoggedOut).build();
        let logged_out = Event::LoggedOut(Box::new(logged_out));
        let ended = after(&[connected(), logged_out.clone()]);
        assert_eq!(ended.phase, Phase::Ended(End::LoggedOut(Logout { code: 401, on_connect: false, device_removed: false })));
        // What still comes afterwards says nothing new.
        assert_eq!(after(&[connected(), logged_out, preview(1), connected()]), ended);
    }
}
