use std::sync::Arc;

use arroyo_datastream::logical::{LogicalEdge, LogicalEdgeType, LogicalNode, OperatorName};
use arroyo_rpc::{
    UPDATING_META_FIELD,
    api_types::connections::ConnectionType,
    df::{ArroyoSchema, ArroyoSchemaRef},
};
use datafusion::common::{DFSchemaRef, Result, TableReference, plan_err};

use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};

use prost::Message;

use crate::{
    builder::{NamedNode, Planner},
    multifield_partial_ord,
    tables::Table,
};

use super::{
    ArroyoExtension, NodeWithIncomingEdges, debezium::ToDebeziumExtension,
    remote_table::RemoteTableExtension,
};

pub(crate) const SINK_NODE_NAME: &str = "SinkExtension";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SinkExtension {
    pub(crate) name: TableReference,
    pub(crate) table: Table,
    pub(crate) schema: DFSchemaRef,
    inputs: Arc<Vec<LogicalPlan>>,
}

multifield_partial_ord!(SinkExtension, name, inputs);

impl SinkExtension {
    pub fn new(
        name: TableReference,
        table: Table,
        mut schema: DFSchemaRef,
        mut input: Arc<LogicalPlan>,
    ) -> Result<Self> {
        let input_is_updating = input
            .schema()
            .has_column_with_unqualified_name(UPDATING_META_FIELD);
        match &table {
            Table::ConnectorTable(connector_table) => {
                if connector_table.connection_type == ConnectionType::Source {
                    return plan_err!(
                        "attempted to insert into table '{}', but it is a source",
                        connector_table.name
                    );
                }

                match (input_is_updating, connector_table.is_updating()) {
                    (_, true) => {
                        let to_debezium_extension =
                            ToDebeziumExtension::try_new(input.as_ref().clone())?;
                        input = Arc::new(LogicalPlan::Extension(Extension {
                            node: Arc::new(to_debezium_extension),
                        }));
                        schema = input.schema().clone();
                    }
                    (true, false) => {
                        return plan_err!(
                            "input is updating, but sink is not configured as an updating sink (hint: use `format = 'debezium_json'`)"
                        );
                    }
                    (false, false) => {}
                }
            }
            Table::LookupTable(..) => return plan_err!("cannot use a lookup table as a sink"),
            Table::MemoryTable { .. } => return plan_err!("memory tables not supported"),
            Table::TableFromQuery { .. } => {}
            Table::PreviewSink { .. } => {
                if input_is_updating {
                    let to_debezium_extension =
                        ToDebeziumExtension::try_new(input.as_ref().clone())?;
                    input = Arc::new(LogicalPlan::Extension(Extension {
                        node: Arc::new(to_debezium_extension),
                    }));
                    schema = input.schema().clone();
                }
            }
        }
        Self::add_remote_if_necessary(&schema, &mut input);

        let inputs = Arc::new(vec![(*input).clone()]);
        Ok(Self {
            name,
            table,
            schema,
            inputs,
        })
    }

    /// Whether the sink's input is partitioned by the table's partition expressions, which
    /// `maybe_add_key_extension_to_sink` computes as the input's key
    pub fn is_partitioned(&self) -> bool {
        self.table.partition_exprs().is_some_and(|e| !e.is_empty())
    }

    // The input to a sink needs to be a non-transparent logical plan extension.
    // If it isn't, wrap the input in a RemoteTableExtension.
    pub fn add_remote_if_necessary(schema: &DFSchemaRef, input: &mut Arc<LogicalPlan>) {
        if let LogicalPlan::Extension(node) = input.as_ref() {
            let arroyo_extension: &dyn ArroyoExtension = (&node.node).try_into().unwrap();
            if !arroyo_extension.transparent() {
                return;
            }
        }
        let remote_table_extension = RemoteTableExtension {
            input: input.as_ref().clone(),
            name: TableReference::bare("sink projection"),
            schema: schema.clone(),
            materialize: false,
        };
        *input = Arc::new(LogicalPlan::Extension(Extension {
            node: Arc::new(remote_table_extension),
        }));
    }
}

impl UserDefinedLogicalNodeCore for SinkExtension {
    fn name(&self) -> &str {
        SINK_NODE_NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.inputs.iter().collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "SinkExtension({:?}): {}", self.name, self.schema)
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            table: self.table.clone(),
            schema: self.schema.clone(),
            inputs: Arc::new(inputs),
        })
    }
}

impl ArroyoExtension for SinkExtension {
    fn node_name(&self) -> Option<NamedNode> {
        match &self.table {
            Table::PreviewSink { .. } => None,
            _ => Some(NamedNode::Sink(self.name.clone())),
        }
    }

    fn plan_node(
        &self,
        planner: &Planner,
        index: usize,
        input_schemas: Vec<ArroyoSchemaRef>,
    ) -> Result<NodeWithIncomingEdges> {
        let operator_config = (self
            .table
            .connector_op(&planner.sql_config.compiler)
            .map_err(|e| e.context("connector op"))?)
        .encode_to_vec();

        let node = LogicalNode::single(
            index as u32,
            format!("sink_{}_{}", self.name, index),
            OperatorName::ConnectorSink,
            operator_config,
            self.table
                .connector_op(&planner.sql_config.compiler)?
                .description
                .clone(),
            1,
        );

        let edge_type = if self.is_partitioned() {
            if input_schemas
                .iter()
                .any(|s| s.storage_keys().is_none_or(|k| k.is_empty()) || *s != input_schemas[0])
            {
                return plan_err!(
                    "inputs to partitioned sink '{}' must have the same keyed schema",
                    self.name
                );
            }
            LogicalEdgeType::Partitioned
        } else {
            LogicalEdgeType::Forward
        };

        let edges = input_schemas
            .into_iter()
            .map(|input_schema| LogicalEdge::project_all(edge_type, (*input_schema).clone()))
            .collect();
        Ok(NodeWithIncomingEdges { node, edges })
    }

    fn output_schema(&self) -> ArroyoSchema {
        ArroyoSchema::from_fields(vec![])
    }
}
