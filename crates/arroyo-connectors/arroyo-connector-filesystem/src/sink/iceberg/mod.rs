pub mod metadata;
pub mod schema;
mod storage;
pub mod transforms;

use crate::config::{IcebergCatalog, IcebergPartitioning, IcebergSink};
use crate::sink::FinishedFile;
use crate::sink::iceberg::metadata::build_datafile_from_meta;
use crate::sink::iceberg::schema::add_parquet_field_ids;
use anyhow::anyhow;
use arrow::datatypes::Schema;
use arroyo_rpc::connector_err;
use arroyo_rpc::errors::{DataflowError, DataflowResult, ErrorDomain, RetryHint};
use arroyo_storage::StorageProvider;
use arroyo_types::TaskInfo;
use iceberg::spec::ManifestFile;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, ErrorKind, TableCreation, TableIdent};
use iceberg_catalog_rest::{RestCatalog, RestCatalogBuilder};
use itertools::Itertools;
use regex::Regex;
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::error::Error;
use std::future::Future;
use std::iter::once;
use std::sync::Arc;
use std::time::Duration;
use storage::ArroyoStorageFactory;
use tracing::{debug, info};
use uuid::Uuid;

const CONFIG_MAPPINGS: [(&str, &str); 5] = [
    ("s3.region", "aws_region"),
    ("s3.endpoint", "aws_endpoint"),
    ("s3.access-key-id", "aws_access_key_id"),
    ("s3.secret-access-key", "aws_secret_access_key"),
    ("s3.session-token", "aws_session_token"),
];

const REGION_KEYS: [&str; 2] = ["aws_region", "region"];
const ENDPOINT_KEYS: [&str; 4] = [
    "aws_endpoint",
    "aws_endpoint_url",
    "endpoint",
    "endpoint_url",
];
const ACCESS_KEY_ID_KEYS: [&str; 2] = ["aws_access_key_id", "access_key_id"];
const SECRET_ACCESS_KEY_KEYS: [&str; 2] = ["aws_secret_access_key", "secret_access_key"];
const SESSION_TOKEN_KEYS: [&str; 4] = ["aws_session_token", "aws_token", "session_token", "token"];
const VIRTUAL_HOSTED_STYLE_KEYS: [&str; 2] = [
    "virtual_hosted_style_request",
    "aws_virtual_hosted_style_request",
];

fn first_option<'a>(options: &'a HashMap<String, String>, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|k| options.get(*k).map(String::as_str))
}

fn should_strip_catalog_session_token(storage_options: &HashMap<String, String>) -> bool {
    let user_sets_access_key = first_option(storage_options, &ACCESS_KEY_ID_KEYS).is_some();
    let user_sets_session_token = first_option(storage_options, &SESSION_TOKEN_KEYS).is_some();
    user_sets_access_key && !user_sets_session_token
}

fn catalog_storage_props(storage_options: &HashMap<String, String>) -> HashMap<String, String> {
    let mut props = HashMap::new();
    for (iceberg_key, object_store_keys) in [
        ("s3.region", REGION_KEYS.as_slice()),
        ("s3.endpoint", ENDPOINT_KEYS.as_slice()),
        ("s3.access-key-id", ACCESS_KEY_ID_KEYS.as_slice()),
        ("s3.secret-access-key", SECRET_ACCESS_KEY_KEYS.as_slice()),
        ("s3.session-token", SESSION_TOKEN_KEYS.as_slice()),
    ] {
        if let Some(v) = first_option(storage_options, object_store_keys) {
            props.insert(iceberg_key.to_string(), v.to_string());
        }
    }
    props
}

fn merge_storage_provider_config(
    mut catalog_config: HashMap<String, String>,
    mut storage_options: HashMap<String, String>,
) -> HashMap<String, String> {
    let mut our_config = HashMap::new();
    for (from, to) in CONFIG_MAPPINGS {
        if let Some(v) = catalog_config.remove(from) {
            our_config.insert(to.to_string(), v);
        }
    }

    if let Some(path_style) = catalog_config.remove("s3.path-style-access") {
        let path_style = path_style.to_lowercase();
        let enabled = matches!(path_style.as_str(), "true" | "t" | "1" | "on");
        our_config.insert(
            "virtual_hosted_style_request".to_string(),
            (!enabled).to_string(),
        );
    }

    if should_strip_catalog_session_token(&storage_options) {
        // Do not pair user-supplied static credentials with a catalog-vended STS token.
        our_config.remove("aws_session_token");
    }

    for keys in [
        REGION_KEYS.as_slice(),
        ENDPOINT_KEYS.as_slice(),
        ACCESS_KEY_ID_KEYS.as_slice(),
        SECRET_ACCESS_KEY_KEYS.as_slice(),
        SESSION_TOKEN_KEYS.as_slice(),
        VIRTUAL_HOSTED_STYLE_KEYS.as_slice(),
    ] {
        let canonical = keys[0];
        let value = first_option(&storage_options, keys).map(str::to_string);
        for key in keys {
            storage_options.remove(*key);
        }
        if let Some(v) = value {
            our_config.insert(canonical.to_string(), v);
        }
    }

    storage_options.into_iter().for_each(|(k, v)| {
        our_config.insert(k, v);
    });

    our_config
}

const ARROYO_COMMIT_ID: &str = "arroyo.commit-id";
const ICEBERG_COMMIT_TIMEOUT: Duration = Duration::from_secs(5 * 60);

#[derive(Debug)]
pub struct IcebergTable {
    pub task_info: Option<Arc<TaskInfo>>,
    catalog: Option<RestCatalog>,
    catalog_config: IcebergCatalog,
    pub storage_options: HashMap<String, String>,
    pub table_ident: TableIdent,
    pub location_path: Option<String>,
    pub table: Option<Table>,
    pub manifest_files: Vec<ManifestFile>,
    pub partitioning: IcebergPartitioning,
}

pub fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

/// Unique transaction ID per epoch so we can always determine if we've already committed for
/// this epoch without needing to scan files
fn transaction_id(task_info: &TaskInfo, epoch: u32, table_uuid: Uuid) -> String {
    let mut h = Sha256::new();
    h.update("arroyo-txid-v1");
    h.update([0]);
    h.update(&task_info.job_id);
    h.update([0]);
    h.update(&task_info.operator_id);
    h.update([0]);
    h.update(epoch.to_be_bytes());
    h.update([0]);
    h.update(table_uuid.as_bytes());

    let digest = h.finalize();
    let short = &digest[..16]; // 16 bytes is enough

    format!("tx-{}", to_hex(short))
}

fn extract_catalog_status(display: &str) -> Option<u16> {
    let re = Regex::new(r"status: (\d{3})").unwrap();
    re.captures(display).and_then(|c| c[1].parse().ok())
}

fn extract_catalog_message(display: &str) -> Option<String> {
    // Capture the full JSON string value, such as `NoSuchBucket`
    let re = Regex::new(r#""message"\s*:\s*"((?:[^"\\]|\\.)*)""#).unwrap();
    re.captures(display).map(|c| c[1].to_string())
}

fn map_iceberg_error(error: iceberg::Error) -> DataflowError {
    debug!(error = ?error, "iceberg catalog error");

    let (domain, retry, msg) = match error.kind() {
        ErrorKind::PreconditionFailed => (
            ErrorDomain::Internal,
            RetryHint::WithBackoff,
            error.to_string(),
        ),
        ErrorKind::DataInvalid | ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound => {
            (ErrorDomain::User, RetryHint::NoRetry, error.to_string())
        }
        ErrorKind::Unexpected => {
            // For Unexpected errors from iceberg-catalog-rest, the HTTP status and response
            // body are embedded in the error's Display output as context fields. Extract the
            // status to determine the domain, and try to pull out a clean error message.
            let display = error.to_string();
            let status = extract_catalog_status(&display).or_else(|| {
                error
                    .source()
                    .and_then(|source| source.downcast_ref::<reqwest::Error>())
                    .and_then(|source| source.status())
                    .map(|status| status.as_u16())
            });

            let (domain, retry) = match status {
                // We have seen spurious 409s from upstream intermediaries, so allow a few
                // retries before failing with a user error.
                Some(409) => (
                    ErrorDomain::User,
                    RetryHint::WithBackoffLimited(super::MAX_CONFLICT_RETRIES),
                ),
                // Rate limiting is a transient failure in the external service, not a user error.
                Some(429) => (ErrorDomain::External, RetryHint::WithBackoff),
                Some(400..=499) => (ErrorDomain::User, RetryHint::NoRetry),
                _ => (ErrorDomain::External, RetryHint::WithBackoff),
            };

            let msg = if let Some(catalog_msg) = extract_catalog_message(&display) {
                format!("Iceberg catalog error: {catalog_msg}")
            } else {
                format!("Iceberg catalog error: {error}")
            };

            (domain, retry, msg)
        }
        _ => (
            ErrorDomain::External,
            RetryHint::WithBackoff,
            error.to_string(),
        ),
    };

    DataflowError::ConnectorError {
        domain,
        retry,
        error: msg,
        source: error.source().map(|e| anyhow!("{}", e)),
    }
}

async fn run_with_iceberg_timeout<T>(
    timeout: Duration,
    operation: &'static str,
    future: impl Future<Output = iceberg::Result<T>>,
) -> DataflowResult<T> {
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|_| {
            connector_err!(
                External,
                WithBackoff,
                "timed out after {:?} while {}",
                timeout,
                operation
            )
        })?
        .map_err(map_iceberg_error)
}

impl IcebergTable {
    pub fn new(catalog: &IcebergCatalog, sink: &IcebergSink) -> anyhow::Result<Self> {
        let table_ident = TableIdent::from_strs(
            sink.namespace
                .as_str()
                .split(".")
                .chain(once(sink.table_name.as_str())),
        )?;

        Ok(Self {
            task_info: None,
            catalog: None,
            catalog_config: catalog.clone(),
            location_path: sink.location_path.clone(),
            storage_options: sink.storage_options.clone(),
            table_ident,
            table: None,
            manifest_files: vec![],
            partitioning: sink.partitioning.clone(),
        })
    }

    pub(crate) async fn initialize_catalog(&mut self) -> DataflowResult<()> {
        if self.catalog.is_none() {
            let IcebergCatalog::Rest(rest) = &self.catalog_config;
            let mut props = HashMap::from([("uri".to_string(), rest.url.clone())]);
            if let Some(warehouse) = &rest.warehouse {
                props.insert("warehouse".to_string(), warehouse.clone());
            }
            if let Some(token) = &rest.token {
                props.insert(
                    "token".to_string(),
                    token.sub_env_vars().map_err(|e| {
                        connector_err!(
                            User,
                            NoRetry,
                            source: e,
                            "failed to resolve Iceberg catalog token"
                        )
                    })?,
                );
            }

            props.extend(catalog_storage_props(&self.storage_options));
            let strip_session_token = should_strip_catalog_session_token(&self.storage_options);

            let client = Client::builder()
                .timeout(ICEBERG_COMMIT_TIMEOUT)
                .build()
                .map_err(|e| {
                    connector_err!(
                        Internal,
                        NoRetry,
                        source: e.into(),
                        "failed to construct Iceberg catalog client"
                    )
                })?;

            self.catalog = Some(
                RestCatalogBuilder::default()
                    .with_client(client)
                    .with_storage_factory(Arc::new(ArroyoStorageFactory::new(strip_session_token)))
                    .load("arroyo", props)
                    .await
                    .map_err(map_iceberg_error)?,
            );
        }
        Ok(())
    }

    pub(crate) fn catalog(&self) -> &RestCatalog {
        self.catalog
            .as_ref()
            .expect("Iceberg catalog must be initialized")
    }

    pub async fn load_or_create(
        &mut self,
        task_info: Arc<TaskInfo>,
        schema: &Schema,
    ) -> Result<&Table, DataflowError> {
        if let Some(ref table) = self.table {
            return Ok(table);
        }

        self.initialize_catalog().await?;
        self.task_info = Some(task_info);

        if !self
            .catalog()
            .namespace_exists(self.table_ident.namespace())
            .await
            .map_err(map_iceberg_error)?
            && let Err(e) = self
                .catalog()
                .create_namespace(self.table_ident.namespace(), HashMap::new())
                .await
            && e.kind() != iceberg::ErrorKind::NamespaceAlreadyExists
        {
            return Err(map_iceberg_error(e));
        }

        let table = if !self
            .catalog()
            .table_exists(&self.table_ident)
            .await
            .map_err(map_iceberg_error)?
        {
            let schema_with_ids = add_parquet_field_ids(schema);
            let iceberg_schema = iceberg::arrow::arrow_schema_to_schema(&schema_with_ids)
                .map_err(map_iceberg_error)?;

            let partition_spec = self
                .partitioning
                .as_partition_spec(Arc::new(iceberg_schema.clone()))
                .map_err(map_iceberg_error)?;

            match self
                .catalog()
                .create_table(
                    self.table_ident.namespace(),
                    TableCreation::builder()
                        .location_opt(self.location_path.clone())
                        .schema(iceberg_schema)
                        .partition_spec(partition_spec)
                        .name(self.table_ident.name.clone())
                        .build(),
                )
                .await
            {
                Ok(table) => table,
                Err(e) if e.kind() == iceberg::ErrorKind::TableAlreadyExists => self
                    .catalog()
                    .load_table(&self.table_ident)
                    .await
                    .map_err(map_iceberg_error)?,
                Err(e) => {
                    return Err(map_iceberg_error(e));
                }
            }
        } else {
            self.catalog()
                .load_table(&self.table_ident)
                .await
                .map_err(map_iceberg_error)?
        };

        self.table = Some(table);

        Ok(self.table.as_ref().unwrap())
    }

    pub async fn get_storage_provider(
        &mut self,
        task_info: Arc<TaskInfo>,
        schema: &Schema,
    ) -> Result<StorageProvider, DataflowError> {
        let storage_options = self.storage_options.clone();
        let table = self.load_or_create(task_info, schema).await?;
        let config = table.file_io().config().props().clone();
        let our_config = merge_storage_provider_config(config, storage_options);

        let mut location = table.metadata().location().to_string();
        if !location.ends_with('/') {
            location.push('/');
        }
        location.push_str("data/");

        StorageProvider::for_url_with_options(&location, our_config).await.map_err(|e| {
            connector_err!(User, NoRetry, source: e.into(), "failed to construct storage provider")
        })
    }

    async fn refresh_table(&mut self, operation: &'static str) -> DataflowResult<()> {
        self.table = Some(
            run_with_iceberg_timeout(
                ICEBERG_COMMIT_TIMEOUT,
                operation,
                self.catalog().load_table(&self.table_ident),
            )
            .await?,
        );
        Ok(())
    }

    pub async fn commit(
        &mut self,
        epoch: u32,
        finished_files: &[FinishedFile],
    ) -> DataflowResult<()> {
        if finished_files.is_empty() {
            debug!("no new files, skipping commit");
            return Ok(());
        }

        self.refresh_table("loading latest Iceberg table metadata before commit")
            .await?;
        let table = self.table.as_ref().expect("table must have been loaded");

        let tx_id = transaction_id(
            self.task_info.as_ref().unwrap(),
            epoch,
            table.metadata().uuid(),
        );

        if let Some(current_snapshot) = table.metadata().current_snapshot()
            && let Some(existing_tx_id) = current_snapshot
                .summary()
                .additional_properties
                .get(ARROYO_COMMIT_ID)
            && *existing_tx_id == tx_id
        {
            // we've already committed this epoch (but crashed before it could be records), so we're good
            info!("epoch {epoch} already committed to iceberg, skipping");
            return Ok(());
        }

        let partition_spec_id = table.metadata().default_partition_spec_id();
        let files: Vec<_> = finished_files
            .iter()
            .map(|f| {
                build_datafile_from_meta(
                    table.metadata().current_schema(),
                    f.metadata
                        .as_ref()
                        .expect("metadata not set for Iceberg write"),
                    &self.partitioning,
                    format!(
                        "{}/data/{}",
                        table.metadata().location(),
                        f.filename.clone()
                    ),
                    f.size as u64,
                    partition_spec_id,
                )
            })
            .try_collect()?;

        // commit the transaction in the rest catalog
        debug!(
            message = "starting iceberg commit",
            files = files.len(),
            manifest_files = self.manifest_files.len()
        );
        let tx = Transaction::new(table);
        let tx = tx
            .fast_append()
            .set_snapshot_properties(
                [(ARROYO_COMMIT_ID.to_string(), tx_id)]
                    .into_iter()
                    .collect(),
            )
            .add_data_files(files)
            .with_check_duplicate(false)
            .apply(tx)
            .map_err(map_iceberg_error)?;

        run_with_iceberg_timeout(
            ICEBERG_COMMIT_TIMEOUT,
            "committing to the Iceberg catalog",
            tx.commit(self.catalog()),
        )
        .await?;
        debug!("finished iceberg catalog commit");
        // the tx.commit call returns the table but the FileIO somehow ends up misconfigured in such
        // a way that breaks future IO operations
        debug!("reloading iceberg table after commit");
        self.refresh_table("reloading Iceberg table metadata after commit")
            .await?;
        debug!("finished iceberg commit");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_map_iceberg_error_catalog_424() {
        let error = iceberg::Error::new(
            ErrorKind::Unexpected,
            "Received response with unexpected status code",
        )
        .with_context("status", "424 Failed Dependency")
        .with_context("headers", r#"{"date": "Tue, 24 Feb 2026 17:27:50 GMT"}"#)
        .with_context(
            "json",
            r#"{"error":{"message":"Failed to list files in location. Please check the storage credentials.","type":"List","code":424}}"#,
        );

        match map_iceberg_error(error) {
            DataflowError::ConnectorError {
                domain, error: msg, ..
            } => {
                assert_eq!(domain, ErrorDomain::User);
                assert_eq!(
                    msg,
                    "Iceberg catalog error: Failed to list files in location. Please check the storage credentials."
                );
            }
            other => panic!("expected ConnectorError, got: {other:?}"),
        }
    }

    #[test]
    fn test_map_iceberg_error_catalog_403_bare_body() {
        // Simulates a 403 from the catalog with a bare string body (no JSON structure)
        let error = iceberg::Error::new(
            ErrorKind::Unexpected,
            "Received response with unexpected status code",
        )
        .with_context("status", "403 Forbidden")
        .with_context("headers", r#"{"date": "Wed, 25 Feb 2026 16:16:50 GMT"}"#)
        .with_context("json", "Unauthenticated");

        match map_iceberg_error(error) {
            DataflowError::ConnectorError {
                domain, error: msg, ..
            } => {
                assert_eq!(domain, ErrorDomain::User);
                // Falls back to error.message() since no JSON "message" field
                assert!(
                    msg.contains("Received response with unexpected status code"),
                    "{msg}"
                );
            }
            other => panic!("expected ConnectorError, got: {other:?}"),
        }
    }

    #[test]
    fn test_map_iceberg_error_catalog_500() {
        let error = iceberg::Error::new(
            ErrorKind::Unexpected,
            "Received response with unexpected status code",
        )
        .with_context("status", "500 Internal Server Error")
        .with_context(
            "json",
            r#"{"error":{"message":"Internal server error","type":"ServerError","code":500}}"#,
        );

        match map_iceberg_error(error) {
            DataflowError::ConnectorError { domain, .. } => {
                assert_eq!(domain, ErrorDomain::External);
            }
            other => panic!("expected ConnectorError, got: {other:?}"),
        }
    }

    #[test]
    fn test_map_iceberg_error_object_store_429() {
        let error = iceberg::Error::new(ErrorKind::Unexpected, "Failure in doing io operation")
            .with_source(anyhow::Error::msg(
                r#"Unexpected (persistent) at read, context: { uri: https://account.r2.cloudflarestorage.com/bucket/metadata/snapshot.avro, response: Parts { status: 429, version: HTTP/1.1, headers: {"retry-after": "5"} }, service: s3, path: metadata/snapshot.avro, range: 0- } => S3Error { code: "ServiceUnavailable", message: "Reduce your rate of simultaneous reads on the same object." }"#
            ));

        match map_iceberg_error(error) {
            DataflowError::ConnectorError {
                domain,
                retry,
                error,
                ..
            } => {
                assert_eq!(domain, ErrorDomain::External);
                assert_eq!(retry, RetryHint::WithBackoff);
                assert!(error.contains("status: 429"), "{error}");
            }
            other => panic!("expected ConnectorError, got: {other:?}"),
        }
    }

    #[test]
    fn test_map_iceberg_error_no_status_falls_back() {
        let error = iceberg::Error::new(ErrorKind::Unexpected, "some opaque error");

        match map_iceberg_error(error) {
            DataflowError::ConnectorError { domain, .. } => {
                assert_eq!(domain, ErrorDomain::External);
            }
            other => panic!("expected ConnectorError, got: {other:?}"),
        }
    }

    fn string_map(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn test_merge_storage_provider_config_reads_path_style_access() {
        for truthy in ["true", "True", "t", "1", "on", "ON"] {
            let merged = merge_storage_provider_config(
                string_map(&[("s3.path-style-access", truthy)]),
                HashMap::new(),
            );
            assert_eq!(
                merged
                    .get("virtual_hosted_style_request")
                    .map(String::as_str),
                Some("false"),
                "expected virtual_hosted_style_request=false for s3.path-style-access={truthy}"
            );
        }

        for falsy in ["false", "0"] {
            let merged = merge_storage_provider_config(
                string_map(&[("s3.path-style-access", falsy)]),
                HashMap::new(),
            );
            assert_eq!(
                merged
                    .get("virtual_hosted_style_request")
                    .map(String::as_str),
                Some("true"),
                "expected virtual_hosted_style_request=true for s3.path-style-access={falsy}"
            );
        }

        let absent = merge_storage_provider_config(HashMap::new(), HashMap::new());
        assert!(!absent.contains_key("virtual_hosted_style_request"));

        // Explicit user override takes precedence over catalog s3.path-style-access
        // and is normalized to canonical virtual_hosted_style_request.
        let overridden = merge_storage_provider_config(
            string_map(&[("s3.path-style-access", "true")]),
            string_map(&[("aws_virtual_hosted_style_request", "true")]),
        );
        assert_eq!(
            overridden
                .get("virtual_hosted_style_request")
                .map(String::as_str),
            Some("true")
        );
        assert!(!overridden.contains_key("aws_virtual_hosted_style_request"));
    }

    #[test]
    fn test_static_credentials_without_token_strips_catalog_session_token() {
        let catalog_config = string_map(&[
            ("s3.region", "us-east-1"),
            ("s3.endpoint", "http://rustfs:9000"),
            ("s3.access-key-id", "sts-key"),
            ("s3.secret-access-key", "sts-secret"),
            ("s3.session-token", "sts-token"),
            ("s3.path-style-access", "true"),
        ]);
        let user_options = string_map(&[
            ("aws_access_key_id", "static-key"),
            ("aws_secret_access_key", "static-secret"),
        ]);

        let merged = merge_storage_provider_config(catalog_config.clone(), user_options.clone());
        assert_eq!(
            merged.get("aws_access_key_id").map(String::as_str),
            Some("static-key")
        );
        assert_eq!(
            merged.get("aws_secret_access_key").map(String::as_str),
            Some("static-secret")
        );
        assert!(!merged.contains_key("aws_session_token"));
        assert_eq!(
            merged.get("aws_endpoint").map(String::as_str),
            Some("http://rustfs:9000")
        );
        assert_eq!(
            merged
                .get("virtual_hosted_style_request")
                .map(String::as_str),
            Some("false")
        );

        assert!(should_strip_catalog_session_token(&user_options));
        let catalog_props = catalog_storage_props(&user_options);
        assert_eq!(
            catalog_props.get("s3.access-key-id").map(String::as_str),
            Some("static-key")
        );
        assert_eq!(
            catalog_props
                .get("s3.secret-access-key")
                .map(String::as_str),
            Some("static-secret")
        );
        assert!(!catalog_props.contains_key("s3.session-token"));

        // Simulate RestCatalog merging table response config with user props.
        let mut rest_merged = catalog_config;
        rest_merged.extend(catalog_props);
        let factory_props = ArroyoStorageFactory::new(true)
            .resolve_props(&iceberg::io::StorageConfig::from_props(rest_merged));
        assert_eq!(
            factory_props.get("s3.access-key-id").map(String::as_str),
            Some("static-key")
        );
        assert_eq!(
            factory_props
                .get("s3.secret-access-key")
                .map(String::as_str),
            Some("static-secret")
        );
        assert!(!factory_props.contains_key("s3.session-token"));
        assert_eq!(
            factory_props
                .get("s3.path-style-access")
                .map(String::as_str),
            Some("true")
        );

        // Non-prefixed object_store credential aliases also strip the catalog token
        // and normalize into canonical aws_* keys so R2/S3 backends recognize them.
        let alias_options = string_map(&[
            ("access_key_id", "alias-key"),
            ("secret_access_key", "alias-secret"),
        ]);
        assert!(should_strip_catalog_session_token(&alias_options));
        let alias_catalog_props = catalog_storage_props(&alias_options);
        assert_eq!(
            alias_catalog_props
                .get("s3.access-key-id")
                .map(String::as_str),
            Some("alias-key")
        );
        assert_eq!(
            alias_catalog_props
                .get("s3.secret-access-key")
                .map(String::as_str),
            Some("alias-secret")
        );
        let alias_merged = merge_storage_provider_config(
            string_map(&[
                ("s3.access-key-id", "sts-key"),
                ("s3.secret-access-key", "sts-secret"),
                ("s3.session-token", "sts-token"),
            ]),
            alias_options,
        );
        assert_eq!(
            alias_merged.get("aws_access_key_id").map(String::as_str),
            Some("alias-key")
        );
        assert_eq!(
            alias_merged
                .get("aws_secret_access_key")
                .map(String::as_str),
            Some("alias-secret")
        );
        assert!(!alias_merged.contains_key("access_key_id"));
        assert!(!alias_merged.contains_key("secret_access_key"));
        assert!(!alias_merged.contains_key("aws_session_token"));
    }

    #[test]
    fn test_static_credentials_with_user_token_preserves_user_token() {
        let catalog_config = string_map(&[
            ("s3.access-key-id", "sts-key"),
            ("s3.secret-access-key", "sts-secret"),
            ("s3.session-token", "sts-token"),
        ]);
        let user_options = string_map(&[
            ("aws_access_key_id", "user-key"),
            ("aws_secret_access_key", "user-secret"),
            ("aws_session_token", "user-token"),
        ]);

        let merged = merge_storage_provider_config(catalog_config.clone(), user_options.clone());
        assert_eq!(
            merged.get("aws_access_key_id").map(String::as_str),
            Some("user-key")
        );
        assert_eq!(
            merged.get("aws_secret_access_key").map(String::as_str),
            Some("user-secret")
        );
        assert_eq!(
            merged.get("aws_session_token").map(String::as_str),
            Some("user-token")
        );

        assert!(!should_strip_catalog_session_token(&user_options));
        let catalog_props = catalog_storage_props(&user_options);
        assert_eq!(
            catalog_props.get("s3.session-token").map(String::as_str),
            Some("user-token")
        );
        let mut rest_merged = catalog_config.clone();
        rest_merged.extend(catalog_props);
        let factory_props = ArroyoStorageFactory::new(false)
            .resolve_props(&iceberg::io::StorageConfig::from_props(rest_merged));
        assert_eq!(
            factory_props.get("s3.session-token").map(String::as_str),
            Some("user-token")
        );

        // User-supplied token alias overrides catalog aws_session_token under canonical key.
        let alias_options = string_map(&[
            ("aws_access_key_id", "user-key"),
            ("aws_secret_access_key", "user-secret"),
            ("session_token", "user-alias-token"),
        ]);
        assert!(!should_strip_catalog_session_token(&alias_options));
        assert_eq!(
            catalog_storage_props(&alias_options)
                .get("s3.session-token")
                .map(String::as_str),
            Some("user-alias-token")
        );
        let alias_merged = merge_storage_provider_config(catalog_config, alias_options);
        assert_eq!(
            alias_merged.get("aws_session_token").map(String::as_str),
            Some("user-alias-token")
        );
        assert!(!alias_merged.contains_key("session_token"));
    }

    #[test]
    fn test_vended_credentials_only_preserves_catalog_session_token() {
        let catalog_config = string_map(&[
            ("s3.region", "us-east-1"),
            ("s3.endpoint", "http://rustfs:9000"),
            ("s3.access-key-id", "sts-key"),
            ("s3.secret-access-key", "sts-secret"),
            ("s3.session-token", "sts-token"),
            ("s3.path-style-access", "true"),
        ]);
        let user_options = string_map(&[("aws_allow_http", "true")]);

        let merged = merge_storage_provider_config(catalog_config.clone(), user_options.clone());
        assert_eq!(
            merged.get("aws_access_key_id").map(String::as_str),
            Some("sts-key")
        );
        assert_eq!(
            merged.get("aws_secret_access_key").map(String::as_str),
            Some("sts-secret")
        );
        assert_eq!(
            merged.get("aws_session_token").map(String::as_str),
            Some("sts-token")
        );
        assert_eq!(
            merged
                .get("virtual_hosted_style_request")
                .map(String::as_str),
            Some("false")
        );
        assert_eq!(
            merged.get("aws_allow_http").map(String::as_str),
            Some("true")
        );

        assert!(!should_strip_catalog_session_token(&user_options));
        assert!(catalog_storage_props(&user_options).is_empty());
        let factory_props = ArroyoStorageFactory::new(false)
            .resolve_props(&iceberg::io::StorageConfig::from_props(catalog_config));
        assert_eq!(
            factory_props.get("s3.session-token").map(String::as_str),
            Some("sts-token")
        );
        assert_eq!(
            factory_props
                .get("s3.path-style-access")
                .map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn test_merge_storage_provider_config_normalizes_aliases_to_canonical_keys() {
        let catalog_config = string_map(&[
            ("s3.region", "catalog-region"),
            ("s3.endpoint", "http://catalog-endpoint:9000"),
            ("s3.access-key-id", "sts-key"),
            ("s3.secret-access-key", "sts-secret"),
            ("s3.session-token", "sts-token"),
            ("s3.path-style-access", "true"),
        ]);
        let user_options = string_map(&[
            ("region", "user-region"),
            ("endpoint_url", "http://user-endpoint:9000"),
            ("access_key_id", "user-key"),
            ("secret_access_key", "user-secret"),
            ("token", "user-token"),
            ("aws_virtual_hosted_style_request", "true"),
        ]);

        let merged = merge_storage_provider_config(catalog_config.clone(), user_options);
        assert_eq!(
            merged.get("aws_region").map(String::as_str),
            Some("user-region")
        );
        assert_eq!(
            merged.get("aws_endpoint").map(String::as_str),
            Some("http://user-endpoint:9000")
        );
        assert_eq!(
            merged.get("aws_access_key_id").map(String::as_str),
            Some("user-key")
        );
        assert_eq!(
            merged.get("aws_secret_access_key").map(String::as_str),
            Some("user-secret")
        );
        assert_eq!(
            merged.get("aws_session_token").map(String::as_str),
            Some("user-token")
        );
        assert_eq!(
            merged
                .get("virtual_hosted_style_request")
                .map(String::as_str),
            Some("true")
        );
        for alias in [
            "region",
            "endpoint_url",
            "access_key_id",
            "secret_access_key",
            "token",
            "aws_virtual_hosted_style_request",
        ] {
            assert!(
                !merged.contains_key(alias),
                "unexpected alias key remaining: {alias}"
            );
        }

        // Also check other alias variants (`aws_endpoint_url`, `endpoint`, `aws_token`).
        let merged_variants = merge_storage_provider_config(
            catalog_config,
            string_map(&[
                ("aws_endpoint_url", "http://pref-endpoint:9000"),
                ("endpoint", "http://fallback-endpoint:9000"),
                ("aws_token", "pref-token"),
            ]),
        );
        assert_eq!(
            merged_variants.get("aws_endpoint").map(String::as_str),
            Some("http://pref-endpoint:9000")
        );
        assert_eq!(
            merged_variants.get("aws_session_token").map(String::as_str),
            Some("pref-token")
        );
        assert!(!merged_variants.contains_key("aws_endpoint_url"));
        assert!(!merged_variants.contains_key("endpoint"));
        assert!(!merged_variants.contains_key("aws_token"));
    }
}
