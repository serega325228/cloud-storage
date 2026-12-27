use std::sync::Arc;

use sqlx::PgPool;
use tokio::sync::{Notify, Semaphore};

use crate::{
    auth::Tokens,
    error::{Result, ServiceError},
    files::links::Links,
    rag::Rag,
    storage::Storage,
};

pub type Shared = Arc<AppState>;

pub struct AppState {
    pub pool: PgPool,
    pub storage: Storage,
    pub tokens: Tokens,
    pub links: Links,
    pub rag: Option<Rag>,
    pub work: Notify,
    pub password_slots: Arc<Semaphore>,
}

impl AppState {
    pub fn rag(&self) -> Result<&Rag> {
        self.rag.as_ref().ok_or(ServiceError::AiDisabled)
    }
}
