#![doc = include_str!("../README.md")]

mod app;
pub mod assets;
pub mod downloads;
mod http;
pub mod input;
mod macros;
mod path;
pub mod relay;
mod route;
mod supervisor;
pub mod writer;

pub use ::http::Method;
pub use app::{App, AppBuilder, BuildErrors, Endpoint, Next, ResponseBody};
pub use http::{serve, serve_until};
#[doc(hidden)]
pub use path::route_indices as __route_indices;
pub use path::{PathError, Prefix};
pub use route::{Action, Codec, Route};
#[doc(hidden)]
pub use seda_macros::route as __route;
pub use supervisor::HandlerExit;
pub use writer::{Html, LiveLimits, LiveStats, WriteError, Writer};
