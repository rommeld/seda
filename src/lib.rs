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
#[doc(hidden)]
pub use seda_macros::route as __route;

#[macro_export]
macro_rules! route {
    ($($tokens:tt)*) => { $crate::__route!($crate, $($tokens)*); };
}
pub use seda_path::{PathError, Prefix};
pub use seda_writer::{Html, LiveLimits, LiveStats, WriteError, Writer};
pub use supervisor::HandlerExit;
