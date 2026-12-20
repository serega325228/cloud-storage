use std::sync::Arc;

use sqlx::PgPool;
use tokio::sync::{Notify, Semaphore};

use crate::{rag::Rag, storage::Storage};

pub type Shared = Arc<AppState>;

pub struct AppState {
    pub pool: PgPool,
    pub storage: Storage,
    pub rag: Rag,
    pub work: Notify,
    pub password_slots: Arc<Semaphore>,
}
