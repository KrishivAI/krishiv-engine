// SPDX-License-Identifier: Apache-2.0
//! Tests of the AI functions in SQL, from the text of a query to its rows, against a provider in this process that
//! keeps every text it is asked about.

use arrow_cast::display::{ArrayFormatter, FormatOptions};
use krishiv_ai_sdk::{
    CallContext, Capabilities, CompleteBatch, Completion, EmbedBatch, Embedding, ModelRef, Outcome,
    ProviderErrorKind, TokenBatch, TokenUsage,
};

use super::*;
use crate::Session;

/// Answers a prompt with its upper case, or with an object when it starts with `{`; refuses `refuse`.
#[derive(Default)]
struct Echo {
    asked: Mutex<Vec<String>>,
}

impl Echo {
    fn ask(&self, texts: &[String]) {
        lock(&self.asked).extend(texts.iter().cloned());
    }

    /// The texts asked about since the last call, sorted: requests run side by side.
    fn take(&self) -> Vec<String> {
        let mut asked = std::mem::take(&mut *lock(&self.asked));
        asked.sort_unstable();
        asked
    }
}

#[async_trait::async_trait]
impl ModelProvider for Echo {
    fn id(&self) -> &str {
        "local"
    }

    fn capabilities(&self, _: &ModelRef) -> Capabilities {
        let mut all = Capabilities::default();
        all.complete = true;
        all.embed = true;
        all.count_tokens = true;
        all.json_schema = true;
        all
    }

    async fn complete(
        &self,
        batch: CompleteBatch,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        self.ask(&batch.prompts);
        let answer = |prompt: &String| match prompt.as_str() {
            "refuse" => Err(ProviderError::new(
                ProviderErrorKind::InvalidRequest,
                "refused",
                &[],
            )),
            json if json.starts_with('{') => {
                Ok(Completion::new(json.to_owned(), TokenUsage::default()))
            }
            text => Ok(Completion::new(text.to_uppercase(), TokenUsage::default())),
        };
        Ok(batch.prompts.iter().map(answer).collect())
    }

    async fn embed(
        &self,
        batch: EmbedBatch,
        _: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        self.ask(&batch.texts);
        let vector = |_: &String| Ok(Embedding::new(vec![1.0, 0.5], TokenUsage::default()));
        Ok(batch.texts.iter().map(vector).collect())
    }

    async fn count_tokens(
        &self,
        batch: TokenBatch,
        _: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        self.ask(&batch.texts);
        let words = |text: &String| u32::try_from(text.split_whitespace().count()).unwrap();
        Ok(batch.texts.iter().map(words).collect())
    }
}

/// A session with the default model `m` of an [`Echo`].
async fn session() -> (Session, Arc<Echo>) {
    let session = Session::new().unwrap();
    let echo = Arc::new(Echo::default());
    session.state.ai.insert_provider(Arc::<Echo>::clone(&echo));
    for setting in [
        // No request goes there: the provider above answers.
        "krishiv.ai.provider.local.url=http://127.0.0.1:1",
        "krishiv.ai.models.m.provider=local",
        "krishiv.ai.models.m.model=small",
        "krishiv.ai.models.m.dimension=2",
        "krishiv.ai.model.default=m",
    ] {
        session.sql(&format!("SET {setting}")).await.unwrap();
    }
    (session, echo)
}

/// The rows of `query`, each with its columns joined by `|`.
async fn rows(session: &Session, query: &str) -> Result<Vec<String>, KrishivError> {
    let batches = session.sql(query).await?.collect().await?;
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for batch in &batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| ArrayFormatter::try_new(column.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            let cells: Vec<_> = columns.iter().map(|c| c.value(row).to_string()).collect();
            rows.push(cells.join("|"));
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn answers_keep_the_order_of_the_rows_and_null_asks_nothing() {
    let (session, echo) = session().await;
    let query =
        "SELECT id, ai_complete(t) FROM VALUES (1, 'a'), (2, NULL), (3, 'b'), (4, 'a') AS v(id, t)";
    assert_eq!(
        rows(&session, query).await.unwrap(),
        ["1|A", "2|NULL", "3|B", "4|A"]
    );
    assert_eq!(echo.take(), ["a", "b"], "equal prompts are one request");
}

#[tokio::test]
async fn the_cache_setting_decides_whether_the_next_query_asks_again() {
    let (session, echo) = session().await;
    let query = "SELECT ai_complete('a')";
    assert_eq!(rows(&session, query).await.unwrap(), ["A"]);
    assert_eq!(echo.take(), ["a"]);
    assert_eq!(rows(&session, query).await.unwrap(), ["A"]);
    assert_eq!(echo.take(), [""; 0], "the session keeps the answer");

    session.sql("SET krishiv.ai.cache=query").await.unwrap();
    for _ in 0..2 {
        assert_eq!(rows(&session, query).await.unwrap(), ["A"]);
        assert_eq!(echo.take(), ["a"], "each query asks");
    }
}

#[tokio::test]
async fn only_the_rows_that_need_an_answer_are_asked() {
    let (session, echo) = session().await;
    let filter = "SELECT id FROM VALUES (1, 'a'), (2, 'b') AS v(id, t) WHERE ai_complete(t) = 'A' AND id = 1";
    assert_eq!(rows(&session, filter).await.unwrap(), ["1"]);
    assert_eq!(echo.take(), ["a"], "the cheap condition runs first");

    let case = "SELECT CASE WHEN id = 1 THEN 'no' ELSE ai_complete(t) END FROM VALUES (1, 'c'), (2, 'd') AS v(id, t)";
    assert_eq!(rows(&session, case).await.unwrap(), ["no", "D"]);
    assert_eq!(echo.take(), ["d"], "the branch not taken asks nothing");
}

#[tokio::test]
async fn a_response_format_gives_the_answer_its_type() {
    let (session, _) = session().await;
    let query = r#"SELECT r.label, r.score + 1 FROM
        (SELECT ai_complete('{"label": "x", "score": 2}', response_format => 'label STRING, score INT') AS r)"#;
    assert_eq!(rows(&session, query).await.unwrap(), ["x|3"]);
}

#[tokio::test]
async fn an_empty_model_and_format_stand_for_those_left_out() {
    let (session, _) = session().await;
    let query = "SELECT ai_complete('a', '', '', map('temperature', '0'))";
    assert_eq!(rows(&session, query).await.unwrap(), ["A"]);
}

#[tokio::test]
async fn a_refused_prompt_fails_the_query_and_the_try_form_reports_it() {
    let (session, _) = session().await;
    let error = rows(&session, "SELECT ai_complete('refuse')")
        .await
        .unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_AI_FUNCTION_CALL_FAILED"
    );
    let query = "SELECT id, r.result, r.error.class FROM
        (SELECT id, try_ai_complete(t) AS r FROM VALUES (1, 'a'), (2, 'refuse') AS v(id, t))";
    assert_eq!(
        rows(&session, query).await.unwrap(),
        ["1|A|NULL", "2|NULL|KRISHIV_AI_FUNCTION_CALL_FAILED"]
    );
}

#[tokio::test]
async fn embeddings_and_token_counts_come_back_typed() {
    let (session, echo) = session().await;
    let query = "SELECT ai_embed('a b'), size(ai_embed('a b')), ai_count_tokens('a b c') + 1";
    assert_eq!(rows(&session, query).await.unwrap(), ["[1.0, 0.5]|2|4"]);
    assert!(echo.take().contains(&"a b c".to_owned()));
}

#[tokio::test]
async fn an_unknown_model_fails_without_a_request() {
    let (session, echo) = session().await;
    let error = rows(&session, "SELECT ai_complete('a', 'other')")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("other"), "{error}");
    assert_eq!(echo.take(), [""; 0]);
}
