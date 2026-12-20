#![forbid(unsafe_code)]

mod app;
mod auth;
mod config;
mod db;
mod error;
mod extract;
mod files;
mod rag;
mod state;
mod storage;

pub use app::run;
