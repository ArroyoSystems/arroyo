// https://github.com/rust-lang/rust-clippy/issues/12908
#![allow(clippy::needless_lifetimes)]

use axum::Json;
use axum::response::IntoResponse;
use cornucopia_async::DatabaseSource;
use http::StatusCode;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use time::OffsetDateTime;
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tower_http::compression::predicate::NotForContentType;
use tower_http::compression::{CompressionLayer, DefaultPredicate, Predicate};
use tracing::{error, info};
use utoipa::OpenApi;

use crate::connection_profiles::{
    __path_create_connection_profile, __path_delete_connection_profile,
    __path_get_connection_profile_autocomplete, __path_get_connection_profiles,
    __path_test_connection_profile,
};
use crate::connection_tables::{
    __path_create_connection_table, __path_delete_connection_table, __path_get_connection_tables,
    __path_patch_connection_table, __path_test_connection_table, __path_test_schema,
    ConnectionTablePatch,
};
use crate::connectors::__path_get_connectors;
use crate::jobs::{
    __path_get_checkpoint_details, __path_get_job_checkpoints, __path_get_job_errors,
    __path_get_job_output, __path_get_jobs,
};
use crate::metrics::__path_get_operator_metric_groups;
use crate::pipelines::__path_get_pipelines;
use crate::pipelines::{
    __path_create_pipeline, __path_create_preview_pipeline, __path_delete_pipeline,
    __path_get_pipeline, __path_get_pipeline_jobs, __path_patch_pipeline, __path_put_pipeline,
    __path_restart_pipeline, __path_validate_query,
};
use crate::rest::{__path_get_configs, __path_ping};
use crate::rest_utils::{ErrorResp, service_unavailable};
use crate::udfs::{__path_create_udf, __path_delete_udf, __path_get_udfs, __path_validate_udf};
use arroyo_rpc::api_types::{checkpoints::*, connections::*, metrics::*, pipelines::*, udfs::*, *};
use arroyo_rpc::config::{ApiAuthMode, config};
use arroyo_rpc::errors::ErrorDomain;
use arroyo_rpc::formats::*;
use arroyo_rpc::grpc::rpc::compiler_grpc_client::CompilerGrpcClient;
use arroyo_server_common::shutdown::ShutdownGuard;
use arroyo_server_common::wrap_start;

mod cloud;
mod connection_profiles;
mod connection_tables;
mod connectors;
mod jobs;
mod metrics;
mod pipelines;
pub mod rest;
mod rest_utils;
pub mod sql;
mod udfs;

include!(concat!(env!("OUT_DIR"), "/api-sql.rs"));

fn default_max_nexmark_qps() -> f64 {
    1000.0
}
fn default_max_impulse_qps() -> f64 {
    1000.0
}
fn default_max_parallelism() -> u32 {
    32
}
fn default_max_operators() -> u32 {
    30
}
fn default_max_running_jobs() -> u32 {
    10
}
fn default_kafka_qps() -> u32 {
    10_000
}

pub const DEFAULT_ORG: &str = "org";

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct OrgMetadata {
    #[serde(default)]
    can_create_programs: bool,

    #[serde(default = "default_max_nexmark_qps")]
    max_nexmark_qps: f64,

    #[serde(default = "default_max_impulse_qps")]
    max_impulse_qps: f64,

    #[serde(default = "default_max_parallelism")]
    max_parallelism: u32,

    #[serde(default = "default_max_operators")]
    max_operators: u32,

    #[serde(default = "default_max_running_jobs")]
    max_running_jobs: u32,

    #[serde(default = "default_kafka_qps")]
    kafka_qps: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AuthData {
    pub user_id: String,
    pub organization_id: String,
    pub role: String,
    pub org_metadata: OrgMetadata,
}

pub(crate) fn to_micros(dt: OffsetDateTime) -> u64 {
    (dt.unix_timestamp_nanos() / 1_000) as u64
}

pub async fn compiler_service() -> Result<CompilerGrpcClient<Channel>, ErrorResp> {
    // TODO: cache this
    let config = config();
    let endpoint = config.compiler_endpoint();

    let channel = arroyo_rpc::connect_grpc(
        "api",
        endpoint,
        &config.api.tls,
        &config.compiler.tls,
        None,
        None,
    )
    .await
    .map_err(|e| {
        error!("Failed to connect to compiler service: {}", e);
        service_unavailable("compiler-service")
    })?;

    Ok(CompilerGrpcClient::new(channel)
        .max_decoding_message_size(arroyo_rpc::grpc_max_message_size()))
}

pub async fn start_server(database: DatabaseSource, guard: ShutdownGuard) -> anyhow::Result<u16> {
    let config = config();
    let addr = SocketAddr::new(config.api.bind_address, config.api.http_port);

    let mut app = rest::create_rest_app(database)?.layer(
        CompressionLayer::new().zstd(true).compress_when(
            DefaultPredicate::new()
                // compression doesn't work for server-sent events
                // (https://github.com/tokio-rs/axum/discussions/2034)
                .and(NotForContentType::new("text/event-stream")),
        ),
    );

    if let ApiAuthMode::StaticApiKey { api_key } = &config.api.auth_mode {
        app = app.layer(arroyo_server_common::static_api_key_layer(api_key));
    };

    let tls_config =
        arroyo_server_common::tls::create_http_tls_config(&config.api.auth_mode, &config.api.tls)
            .await?;

    if let Some(tls_config) = tls_config {
        info!("Starting HTTPS API server on {:?}", addr);

        guard.into_spawn_task(wrap_start("api", addr, async move {
            axum_server::bind_rustls(addr, tls_config)
                .serve(app.into_make_service())
                .await
        }));
    } else {
        let listener = TcpListener::bind(addr).await?;
        let local_addr = listener.local_addr()?;
        info!("Starting HTTP API server on {:?}", local_addr);

        guard.into_spawn_task(wrap_start("api", local_addr, async {
            axum::serve(listener, app.into_make_service()).await
        }));

        return Ok(local_addr.port());
    }

    Ok(addr.port())
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SessionInfo {
    email: String,
    organization_id: String,
    organization_name: String,
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
pub enum HttpErrorCode {
    Unauthorized,
    InvalidCredentials,
    ServerError,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct HttpError {
    code: HttpErrorCode,
    message: String,
}

impl HttpError {
    pub fn new(code: HttpErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn login_error() -> Self {
        Self::new(
            HttpErrorCode::InvalidCredentials,
            "The username or password was incorrect",
        )
    }

    pub fn unauthorized_error() -> Self {
        Self::new(
            HttpErrorCode::Unauthorized,
            "You are not authorized to access this endpoint",
        )
    }

    pub fn server_error() -> Self {
        Self::new(HttpErrorCode::ServerError, "Something went wrong")
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> axum::response::Response {
        let status = match self.code {
            HttpErrorCode::InvalidCredentials | HttpErrorCode::Unauthorized => {
                StatusCode::UNAUTHORIZED
            }
            HttpErrorCode::ServerError => StatusCode::INTERNAL_SERVER_ERROR,
        };

        let mut resp = Json(self).into_response();
        *resp.status_mut() = status;
        resp
    }
}

#[derive(OpenApi)]
#[openapi(
    info(title = "Arroyo REST API", version = "1.0.0"),
    servers((url = "/api/")),
    paths(
        ping,
        get_configs,
        validate_query,
        validate_udf,
        create_pipeline,
        create_preview_pipeline,
        put_pipeline,
        patch_pipeline,
        restart_pipeline,
        get_pipeline,
        delete_pipeline,
        get_pipelines,
        get_jobs,
        get_pipeline_jobs,
        get_job_errors,
        get_job_checkpoints,
        get_job_output,
        get_operator_metric_groups,
        get_connectors,
        get_connection_profiles,
        test_connection_profile,
        delete_connection_profile,
        get_connection_profile_autocomplete,
        get_connection_tables,
        create_connection_table,
        patch_connection_table,
        create_connection_profile,
        delete_connection_table,
        test_connection_table,
        test_schema,
        get_checkpoint_details,
        create_udf,
        get_udfs,
        delete_udf
    ),
    components(schemas(
        ErrorResp,
        PipelinePost,
        PreviewPost,
        PipelinePatch,
        PipelineRestart,
        Pipeline,
        PipelineGraph,
        PipelineNode,
        PipelineEdge,
        Job,
        FailureReason,
        ErrorDomain,
        StopType,
        PipelineCollection,
        JobCollection,
        JobLogMessage,
        JobLogMessageCollection,
        JobLogLevel,
        Checkpoint,
        CheckpointType,
        CheckpointCollection,
        OutputData,
        MetricName,
        Metric,
        SubtaskMetrics,
        MetricGroup,
        OperatorMetricGroup,
        ConnectorCollection,
        Connector,
        ConnectionProfile,
        ConnectionProfilePost,
        ConnectionAutocompleteResp,
        ConnectionProfileCollection,
        ConnectionTable,
        ConnectionTablePatch,
        ConnectionTablePost,
        ConnectionTableCollection,
        ConnectionSchema,
        ConnectionType,
        SourceField,
        Format,
        FieldType,
        StructField,
        ListField,
        ListFieldItem,
        DecimalField,
        TimestampField,
        TimestampUnit,
        SchemaDefinition,
        TestSourceMessage,
        JsonFormat,
        JsonCompression,
        AvroFormat,
        ProtobufFormat,
        ParquetFormat,
        ParquetCompression,
        RawStringFormat,
        RawBytesFormat,
        TimestampFormat,
        DecimalEncoding,
        Framing,
        NewlineDelimitedFraming,
        PaginationQueryParams,
        CheckpointEventSpan,
        OperatorCheckpointGroupCollection,
        SubtaskCheckpointGroup,
        OperatorCheckpointGroup,
        ValidateQueryPost,
        QueryValidationResult,
        ValidateUdfPost,
        UdfValidationResult,
        Udf,
        UdfLanguage,
        UdfPost,
        GlobalUdf,
        GlobalUdfCollection,
        BadData,
        SqlDiagnostic,
        SqlSpan,
        SqlLocation
    )),
    tags(
        (name = "ping", description = "Ping endpoint"),
        (name = "configs", description = "Controller configuration endpoint"),
        (name = "connection_profiles", description = "Connection profiles management endpoints"),
        (name = "connection_tables", description = "Connection tables management endpoints"),
        (name = "pipelines", description = "Pipeline management endpoints"),
        (name = "jobs", description = "Job management endpoints"),
        (name = "connectors", description = "Connector management endpoints"),
    )
)]
pub struct ApiDoc;

#[cfg(test)]
mod tests {
    use super::ApiDoc;
    use serde_json::Value;
    use std::{env, fs};
    use utoipa::OpenApi;

    /// The client in arroyo-openapi is generated from a checked-in copy of the API spec. After
    /// changing the API, run `pnpm openapi` in webui to update the spec and the console's types,
    /// or run this test with UPDATE_API_SPEC=1 to update just the spec.
    #[test]
    fn api_spec_is_up_to_date() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../arroyo-openapi/api-spec.json"
        );
        let expected = ApiDoc::openapi().to_pretty_json().unwrap() + "\n";

        if env::var_os("UPDATE_API_SPEC").is_some() {
            fs::write(path, expected).unwrap();
            return;
        }

        let checked_in = fs::read_to_string(path).unwrap();
        // compare parsed values, as key order can depend on which serde_json features are enabled
        assert!(
            serde_json::from_str::<Value>(&checked_in).unwrap()
                == serde_json::from_str::<Value>(&expected).unwrap(),
            "crates/arroyo-openapi/api-spec.json is out of date; to update it, run \
             `UPDATE_API_SPEC=1 cargo test -p arroyo-api --lib api_spec_is_up_to_date`"
        );
    }
}
