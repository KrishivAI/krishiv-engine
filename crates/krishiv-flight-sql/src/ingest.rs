// SPDX-License-Identifier: Apache-2.0
//! Bulk ingestion: `DoPut(CommandStatementIngest)` loads the stream's rows into a table through
//! `Session::ingest` and answers `DoPutUpdateResult{record_count}`.

use std::sync::{Arc, Mutex, PoisonError};

use arrow_flight::FlightData;
use arrow_flight::decode::{
    DecodedFlightData, DecodedPayload, FlightDataDecoder, FlightRecordBatchStream,
};
use arrow_flight::error::FlightError;
use arrow_flight::sql::{CommandStatementIngest, TableExistsOption, TableNotExistOption};
use futures::StreamExt as _;
use futures::stream::Peekable;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature, OperationCanceled};
use krishiv_session::auth::Authenticated;
use krishiv_session::{IfTableExists, IfTableMissing, IngestTarget};
use tonic::metadata::MetadataMap;
use tonic::{Response, Status, Streaming};

use crate::cookies::{SessionCookie, session_cookie};
use crate::server::FlightSqlServer;
use crate::statement::{OpGuard, op_failed};
use crate::status::flight_status;
use crate::update::{DoPutStream, ipc_messages, update_result};

/// What a client is told of a stream that failed: the transport's own status, or
/// `INVALID_ARGUMENT` for bytes that are not Arrow IPC.
fn not_ipc(e: FlightError) -> Status {
    match e {
        FlightError::Tonic(s) => *s,
        other => Status::invalid_argument(format!("the ingested rows are not Arrow IPC ({other})")),
    }
}

/// The load `command` asks for, or why it is refused. Nothing of the stream is read first.
fn target_of(command: CommandStatementIngest) -> Result<IngestTarget, Status> {
    let refused = |feature: String| flight_status(&KrishivUnsupportedFeature { feature }.into());
    if command.transaction_id.is_some() {
        return Err(refused("a bulk load in a transaction".to_owned()));
    }
    if let Some(key) = command.options.keys().min() {
        return Err(refused(format!("the bulk load option {key:?}")));
    }
    let definition = command
        .table_definition_options
        .ok_or_else(|| Status::invalid_argument("table_definition_options is not set"))?;
    let if_missing = match TableNotExistOption::try_from(definition.if_not_exist) {
        Ok(TableNotExistOption::Create) => IfTableMissing::Create,
        Ok(TableNotExistOption::Fail) => IfTableMissing::Fail,
        _ => return Err(Status::invalid_argument("if_not_exist is not specified")),
    };
    let if_exists = match TableExistsOption::try_from(definition.if_exists) {
        Ok(TableExistsOption::Fail) => IfTableExists::Fail,
        Ok(TableExistsOption::Append) => IfTableExists::Append,
        Ok(TableExistsOption::Replace) => IfTableExists::Replace,
        _ => return Err(Status::invalid_argument("if_exists is not specified")),
    };
    let named = |part: Option<String>| part.filter(|p| !p.is_empty());
    Ok(IngestTarget {
        catalog: named(command.catalog),
        schema: named(command.schema),
        table: command.table,
        temporary: command.temporary,
        if_missing,
        if_exists,
    })
}

impl FlightSqlServer {
    /// `DoPut(CommandStatementIngest)`.
    pub(crate) async fn statement_ingest(
        &self,
        command: CommandStatementIngest,
        data: Peekable<Streaming<FlightData>>,
        metadata: &MetadataMap,
        caller: &Authenticated,
    ) -> Result<Response<DoPutStream>, Status> {
        let target = target_of(command)?;
        let temporary = target.temporary;
        let cookieless = matches!(session_cookie(metadata), SessionCookie::Absent);
        let mut call = self.call_session(metadata, caller)?;
        let entry = Arc::clone(&call.entry);
        let text = format!("bulk ingest into {}", target.table);
        let op = OpGuard::register(
            &entry,
            &Arc::default(),
            &text,
            self.inner.config.max_operations_per_session,
        )
        .map_err(|e| flight_status(&e))?;

        // The transport's own failure is what the client is told, not the load's.
        let broken: Arc<Mutex<Option<Status>>> = Arc::default();
        let mut decoder = FlightDataDecoder::new(ipc_messages(data));
        let failed = {
            let broken = Arc::clone(&broken);
            move |e: FlightError| -> KrishivError {
                *broken.lock().unwrap_or_else(PoisonError::into_inner) = Some(not_ipc(e));
                OperationCanceled {}.into()
            }
        };
        // Only the schema message is read here (no batch is decoded): the batches decode as
        // `Session::ingest` reads them, after its read-only refusal and its write check (0.3.2
        // release security review, finding 1). A batch before the schema is not Arrow IPC.
        let schema = loop {
            match decoder.next().await {
                Some(Ok(DecodedFlightData {
                    payload: DecodedPayload::Schema(schema),
                    ..
                })) => break schema,
                Some(Ok(DecodedFlightData {
                    payload: DecodedPayload::None,
                    ..
                })) => {}
                Some(Err(e)) => return Err(not_ipc(e)),
                Some(Ok(_)) | None => {
                    return Err(Status::invalid_argument("the stream sent no Arrow schema"));
                }
            }
        };
        // A second schema message is refused here, as before.
        let batches =
            FlightRecordBatchStream::new(decoder).map(move |batch| batch.map_err(&failed));

        if temporary {
            call.mark_changed();
        }
        let gate = entry.shared().await;
        let loaded = entry.session().ingest(target, schema, batches).await;
        drop(gate);
        let rows = loaded.map_err(|e| {
            let transport = broken.lock().unwrap_or_else(PoisonError::into_inner).take();
            let status = op_failed(&op, &e);
            transport.unwrap_or(status)
        })?;
        op.finish();
        let mut response = Response::new(update_result(i64::try_from(rows).unwrap_or(i64::MAX)));
        // A cookie-less load of a permanent table leaves no session state, as an update does.
        if !cookieless || temporary {
            call.cookie_on(&mut response);
            call.kept();
        }
        Ok(response)
    }
}
