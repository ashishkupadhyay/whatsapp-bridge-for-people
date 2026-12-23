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
#[cfg(test)]
mod outbox_tests;
pub(crate) mod ingest;
pub(crate) mod query;
pub(crate) mod session;
pub(crate) mod store;
#[cfg(test)]
mod testing;
