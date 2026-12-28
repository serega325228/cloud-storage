use axum::{Json, extract::State};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Hit, Turn, inference::Budget, recheck, v2::Retrieval, validate_history};
use crate::{
    auth::User,
    error::{Result, ServiceError as Error},
    state::Shared,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Chat {
    query: String,
    #[serde(default, deserialize_with = "super::v2::present")]
    file_id: Option<Uuid>,
    #[serde(default)]
    source_limit: super::v2::SourceLimit,
    #[serde(default)]
    history: Vec<HistoryTurn>,
}

// Keep /chat permissive about additional fields inside a history turn.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryTurn {
    question: String,
    answer: String,
}

#[derive(Serialize)]
pub(super) struct Reply {
    answer: String,
    sources: Vec<Hit>,
    context_limited: bool,
}

pub(super) async fn chat(
    State(state): State<Shared>,
    user: User,
    Json(input): Json<Chat>,
) -> Result<Json<Reply>, crate::error::RetrievalError> {
    let rag = state.rag()?;
    let history: Vec<_> = input
        .history
        .into_iter()
        .map(|turn| Turn {
            question: turn.question,
            answer: turn.answer,
        })
        .collect();
    validate_history(&history)?;
    let mut budget = Budget::new(rag.chat_context_tokens, &input.query, history)?;
    let mut retrieval = Retrieval::new(
        &state,
        user.id,
        &input.query,
        input.file_id,
        None,
        input.source_limit,
        None,
    )
    .await?;
    let mut sources = Vec::new();
    let context_limited = 'pages: loop {
        let (page, more) = retrieval.page(&state).await?;
        for hit in page {
            if !budget
                .include(&hit, sources.is_empty())
                .map_err(Error::Internal)?
            {
                break 'pages true;
            }
            sources.push(hit);
        }
        if !more {
            break false;
        }
    };
    let answer = rag
        .answer(&input.query, budget.history(), &sources)
        .await
        .map_err(Error::Provider)?;
    recheck(&state, user.id, &sources).await?;
    Ok(Json(Reply {
        answer,
        sources,
        context_limited,
    }))
}
