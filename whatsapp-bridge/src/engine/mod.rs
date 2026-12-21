//! The new WhatsApp core (plan-09 phase B). Nothing in the app uses it yet.

mod batch;
mod identity;
pub(crate) mod ingest;
pub(crate) mod query;
pub(crate) mod session;
pub(crate) mod store;
#[cfg(test)]
mod testing;
