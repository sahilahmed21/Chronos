//! Production interpreter: performs the `Effect`s of `chronos-protocol` with real files, sockets and
//! timers. `server` runs one node of a cluster, `client` talks to it.
//! Spec: `docs/02-architecture.md` § Production node.

mod bases;
pub mod client;
pub mod disk;
mod hint;
mod net;
mod queue;
mod record;
pub mod server;
mod timer;
mod wire;
mod workers;
