use anyhow::{Context as _, anyhow, bail};
use arrow::datatypes::DataType;
use arroyo_connector_common::send;
use arroyo_formats::ser::ArrowSerializer;
use arroyo_operator::connector::{Connection, Connector, MetadataDef};
use arroyo_operator::operator::ConstructedOperator;
use arroyo_rpc::api_types::connections::{
    ConnectionProfile, ConnectionSchema, ConnectionType, TestSourceMessage,
};
use arroyo_rpc::{ConnectorOptions, OperatorConfig, var_str::VarStr};
use iggy::prelude::{
    AutoLogin, Client, Credentials, Identifier, IggyClient, TopicClient, TopicDetails,
};
use serde::{Deserialize, Serialize};
use std::num::NonZeroU32;
use std::time::Duration;
use tokio::sync::mpsc::Sender;
use tokio::sync::oneshot;
use tokio::time::timeout;
use typify::import_types;

use crate::sink::IggySinkFunc;
use crate::source::IggySourceFunc;

mod sink;
mod source;
#[cfg(test)]
mod test;

const CONFIG_SCHEMA: &str = include_str!("./profile.json");
const TABLE_SCHEMA: &str = include_str!("./table.json");
const ICON: &str = include_str!("./iggy.svg");

/// The client retries a failed connection forever, so callers bound the wait.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

import_types!(
    schema = "src/profile.json",
    convert = {
        {type = "string", format = "var-str"} = VarStr
    }
);

import_types!(schema = "src/table.json");

pub struct IggyConnector {}

impl IggyConnector {
    pub fn connection_from_options(options: &mut ConnectorOptions) -> anyhow::Result<IggyConfig> {
        Ok(IggyConfig {
            endpoint: options.pull_str("endpoint")?,
            username: VarStr::new(options.pull_str("auth.username")?),
            password: VarStr::new(options.pull_str("auth.password")?),
            tls_enabled: options.pull_opt_bool("tls.enabled")?,
            tls_ca: options.pull_opt_str("tls.ca")?.map(VarStr::new),
        })
    }

    pub fn table_from_options(options: &mut ConnectorOptions) -> anyhow::Result<IggyTable> {
        let type_ = match options.pull_str("type")?.as_str() {
            "source" => TableType::Source {
                offset: match options.pull_opt_str("source.offset")?.as_deref() {
                    Some("earliest") => SourceOffset::Earliest,
                    None | Some("latest") => SourceOffset::Latest,
                    Some(other) => bail!("invalid value for source.offset '{}'", other),
                },
            },
            "sink" => TableType::Sink {
                partition_id: options.pull_opt_i64("sink.partition_id")?,
            },
            _ => bail!("type must be one of 'source' or 'sink'"),
        };

        Ok(IggyTable {
            stream: options.pull_str("stream")?,
            topic: options.pull_str("topic")?,
            type_,
        })
    }
}

impl Connector for IggyConnector {
    type ProfileT = IggyConfig;
    type TableT = IggyTable;

    fn name(&self) -> &'static str {
        "iggy"
    }

    fn metadata(&self) -> arroyo_rpc::api_types::connections::Connector {
        arroyo_rpc::api_types::connections::Connector {
            id: "iggy".to_string(),
            name: "Iggy".to_string(),
            icon: ICON.to_string(),
            description: "Read and write from Apache Iggy topics".to_string(),
            enabled: true,
            source: true,
            sink: true,
            testing: true,
            hidden: false,
            custom_schemas: true,
            connection_config: Some(CONFIG_SCHEMA.to_string()),
            table_config: TABLE_SCHEMA.to_string(),
        }
    }

    fn config_description(&self, config: Self::ProfileT) -> String {
        config.endpoint
    }

    fn table_type(&self, _: Self::ProfileT, table: Self::TableT) -> ConnectionType {
        match table.type_ {
            TableType::Source { .. } => ConnectionType::Source,
            TableType::Sink { .. } => ConnectionType::Sink,
        }
    }

    fn metadata_defs(&self) -> &'static [MetadataDef] {
        &[
            MetadataDef {
                name: "offset_id",
                data_type: DataType::Int64,
            },
            MetadataDef {
                name: "partition",
                data_type: DataType::Int32,
            },
            MetadataDef {
                name: "stream",
                data_type: DataType::Utf8,
            },
            MetadataDef {
                name: "topic",
                data_type: DataType::Utf8,
            },
            MetadataDef {
                name: "timestamp",
                data_type: DataType::Int64,
            },
        ]
    }

    fn test_profile(
        &self,
        profile: Self::ProfileT,
    ) -> Option<oneshot::Receiver<TestSourceMessage>> {
        let (tx, rx) = oneshot::channel();

        tokio::spawn(async move {
            let (error, message) = match connect(&profile).await {
                Ok(_) => (false, "Successfully connected to Iggy".to_string()),
                Err(e) => (true, format!("{e:#}")),
            };
            let _ = tx.send(TestSourceMessage {
                error,
                done: true,
                message,
            });
        });

        Some(rx)
    }

    fn test(
        &self,
        _: &str,
        config: Self::ProfileT,
        table: Self::TableT,
        _: Option<&ConnectionSchema>,
        mut tx: Sender<TestSourceMessage>,
    ) {
        tokio::spawn(async move {
            let (error, message) = match test_table(&config, &table).await {
                Ok(message) => (false, message),
                Err(e) => (true, format!("{e:#}")),
            };
            send(
                &mut tx,
                TestSourceMessage {
                    error,
                    done: true,
                    message,
                },
            )
            .await;
        });
    }

    fn from_options(
        &self,
        name: &str,
        options: &mut ConnectorOptions,
        schema: Option<&ConnectionSchema>,
        profile: Option<&ConnectionProfile>,
    ) -> anyhow::Result<Connection> {
        let connection = profile
            .map(|p| {
                serde_json::from_value(p.config.clone()).map_err(|e| {
                    anyhow!("invalid config for profile '{}' in database: {}", p.id, e)
                })
            })
            .unwrap_or_else(|| Self::connection_from_options(options))?;

        let table = Self::table_from_options(options)?;

        self.from_config(None, name, connection, table, schema)
    }

    fn from_config(
        &self,
        id: Option<i64>,
        name: &str,
        config: Self::ProfileT,
        table: Self::TableT,
        schema: Option<&ConnectionSchema>,
    ) -> anyhow::Result<Connection> {
        let (typ, desc) = match table.type_ {
            TableType::Source { .. } => (
                ConnectionType::Source,
                format!("IggySource<{}/{}>", table.stream, table.topic),
            ),
            TableType::Sink { partition_id } => {
                sink_partition(partition_id)?;
                (
                    ConnectionType::Sink,
                    format!("IggySink<{}/{}>", table.stream, table.topic),
                )
            }
        };

        tls_enabled(&config)?;

        let schema = schema
            .map(|s| s.to_owned())
            .ok_or_else(|| anyhow!("no schema defined for Iggy connection"))?;

        let format = schema
            .format
            .as_ref()
            .map(|t| t.to_owned())
            .ok_or_else(|| anyhow!("'format' must be set for Iggy connection"))?;

        let config = OperatorConfig {
            connection: serde_json::to_value(config)?,
            table: serde_json::to_value(table)?,
            rate_limit: None,
            format: Some(format),
            bad_data: schema.bad_data.clone(),
            framing: schema.framing.clone(),
            metadata_fields: schema.metadata_fields(),
        };

        Ok(Connection::new(
            id,
            self.name(),
            name.to_string(),
            typ,
            schema,
            &config,
            desc,
        ))
    }

    fn make_operator(
        &self,
        profile: Self::ProfileT,
        table: Self::TableT,
        config: OperatorConfig,
    ) -> anyhow::Result<ConstructedOperator> {
        let format = config
            .format
            .ok_or_else(|| anyhow!("format required for Iggy connection"))?;

        match table.type_ {
            TableType::Source { offset } => {
                Ok(ConstructedOperator::from_source(Box::new(IggySourceFunc {
                    config: profile,
                    stream: table.stream,
                    topic: table.topic,
                    offset_mode: offset,
                    format,
                    framing: config.framing,
                    bad_data: config.bad_data,
                    messages_per_second: config
                        .rate_limit
                        .and_then(|l| NonZeroU32::new(l.messages_per_second))
                        .unwrap_or(NonZeroU32::MAX),
                    metadata_fields: config.metadata_fields,
                })))
            }
            TableType::Sink { partition_id } => Ok(ConstructedOperator::from_operator(Box::new(
                IggySinkFunc::new(
                    profile,
                    table.stream,
                    table.topic,
                    sink_partition(partition_id)?,
                    ArrowSerializer::new(format),
                ),
            ))),
        }
    }
}

fn sink_partition(partition_id: Option<i64>) -> anyhow::Result<Option<u32>> {
    partition_id
        .map(|id| u32::try_from(id).map_err(|_| anyhow!("invalid value for partition_id '{id}'")))
        .transpose()
}

fn tls_enabled(config: &IggyConfig) -> anyhow::Result<bool> {
    let enabled = config.tls_enabled.unwrap_or(false);
    if config.tls_ca.is_some() && !enabled {
        bail!("a TLS CA is set for Iggy, but TLS is not enabled");
    }
    Ok(enabled)
}

async fn connect(config: &IggyConfig) -> anyhow::Result<IggyClient> {
    let credentials = Credentials::UsernamePassword(
        config.username.sub_env_vars()?,
        config.password.sub_env_vars()?.into(),
    );

    let mut builder = IggyClient::builder()
        .with_tcp()
        .with_server_address(config.endpoint.clone())
        .with_auto_sign_in(AutoLogin::Enabled(credentials))
        .with_tls_enabled(tls_enabled(config)?)
        .with_no_delay();
    if let Some(ca) = &config.tls_ca {
        builder = builder.with_tls_ca_file(ca.sub_env_vars()?);
    }

    let client = builder
        .build()
        .with_context(|| format!("invalid Iggy endpoint '{}'", config.endpoint))?;

    timeout(CONNECT_TIMEOUT, client.connect())
        .await
        .map_err(|_| {
            anyhow!(
                "timed out connecting to Iggy at {}; check the endpoint and the TLS settings",
                config.endpoint
            )
        })?
        .with_context(|| format!("could not connect to Iggy at {}", config.endpoint))?;

    Ok(client)
}

async fn get_topic(client: &IggyClient, stream: &str, topic: &str) -> anyhow::Result<TopicDetails> {
    client
        .get_topic(&identifier(stream)?, &identifier(topic)?)
        .await
        .with_context(|| format!("could not fetch topic '{topic}' in stream '{stream}'"))?
        .ok_or_else(|| anyhow!("topic '{topic}' does not exist in stream '{stream}'"))
}

fn identifier(value: &str) -> anyhow::Result<Identifier> {
    Identifier::from_str_value(value)
        .with_context(|| format!("invalid stream or topic name '{value}'"))
}

async fn test_table(config: &IggyConfig, table: &IggyTable) -> anyhow::Result<String> {
    let client = connect(config).await?;
    let topic = get_topic(&client, &table.stream, &table.topic).await?;

    if let TableType::Sink { partition_id } = table.type_
        && let Some(id) = sink_partition(partition_id)?
        && !topic.partitions.iter().any(|p| p.id == id)
    {
        bail!("partition {id} does not exist in topic '{}'", table.topic);
    }

    Ok(format!(
        "Found topic '{}' with {} partitions",
        table.topic, topic.partitions_count
    ))
}
