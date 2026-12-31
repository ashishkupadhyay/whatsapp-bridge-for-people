//! The new WhatsApp core (plan-09). The app uses it when "Use the new engine (preview)" is on
//! (stage C1), through the `pe_` exports in `ffi`.

mod batch;
mod ffi;
mod identity;
pub(crate) mod media;
mod names;
#[cfg(test)]
mod names_tests;
mod outbox;
mod links;
#[cfg(test)]
mod links_tests;
mod replies;
#[cfg(test)]
mod replies_tests;
mod changes;
#[cfg(test)]
mod changes_tests;
mod chat_changes;
#[cfg(test)]
mod chat_changes_tests;
mod keeps;
#[cfg(test)]
mod keeps_tests;
#[cfg(test)]
mod deleted_rows_tests;
mod sends;
mod forward;
mod members;
#[cfg(test)]
mod forward_tests;
pub(crate) mod outgoing;
#[cfg(test)]
mod outgoing_tests;
#[cfg(test)]
mod sends_tests;
#[cfg(test)]
mod outbox_tests;
pub(crate) mod ingest;
pub(crate) mod query;
pub(crate) mod session;
pub(crate) mod store;
#[cfg(test)]
mod testing;
