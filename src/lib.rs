#![doc = include_str!("../README.md")]

mod app;
pub mod assets;
pub mod downloads;
mod http;
pub mod input;
pub mod relay;
mod route;
mod supervisor;

pub use ::http::Method;
pub use app::{App, AppBuilder, BuildErrors, Endpoint, Next, ResponseBody};
pub use http::{serve, serve_until};
pub use route::{Action, Codec, Route};
pub use seda_macros::route;
pub use seda_path::{PathError, Prefix};
pub use seda_writer::{Html, LiveLimits, LiveStats, WriteError, Writer};
pub use supervisor::HandlerExit;
