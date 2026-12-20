use crate::builder::{NamedNode, Planner};
use crate::extension::{ArroyoExtension, NodeWithIncomingEdges};
use crate::multifield_partial_ord;
use crate::schemas::add_timestamp_field;
use arroyo_datastream::logical::{LogicalEdge, LogicalEdgeType, LogicalNode, OperatorName};
use arroyo_rpc::TIMESTAMP_FIELD;
use arroyo_rpc::df::{ArroyoSchema, ArroyoSchemaRef};
use arroyo_rpc::grpc::api::ExpressionWatermarkConfig;
use datafusion::common::{DFSchemaRef, Result, TableReference, internal_err};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
use prost::Message;
use std::fmt::Formatter;
use std::time::Duration;

pub(crate) const WATERMARK_NODE_NAME: &str = "WatermarkNode";
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WatermarkNode {
    pub input: LogicalPlan,
    pub qualifier: TableReference,
    pub watermark_expression: Expr,
    pub schema: DFSchemaRef,
    idle_time: Option<Duration>,
    timestamp_index: usize,
}

multifield_partial_ord!(
    WatermarkNode,
    input,
    qualifier,
    watermark_expression,
    idle_time,
    timestamp_index
);

impl UserDefinedLogicalNodeCore for WatermarkNode {
    fn name(&self) -> &str {
        WATERMARK_NODE_NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![self.watermark_expression.clone()]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "WatermarkNode({}): {}", self.qualifier, self.schema)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if inputs.len() != 1 {
            return internal_err!("input size inconsistent");
        }
        if exprs.len() != 1 {
            return internal_err!("expected one expression; found {}", exprs.len());
        }

        let timestamp_index = self
            .schema
            .index_of_column_by_name(Some(&self.qualifier), TIMESTAMP_FIELD)
            .ok_or_else(|| DataFusionError::Plan("missing timestamp column".to_string()))?;

        Ok(Self {
            input: inputs[0].clone(),
            qualifier: self.qualifier.clone(),
            watermark_expression: exprs.into_iter().next().unwrap(),
            schema: self.schema.clone(),
            idle_time: self.idle_time,
            timestamp_index,
        })
    }
}

impl ArroyoExtension for WatermarkNode {
    fn node_name(&self) -> Option<NamedNode> {
        Some(NamedNode::Watermark(self.qualifier.clone()))
    }

    fn plan_node(
        &self,
        planner: &Planner,
        index: usize,
        input_schemas: Vec<ArroyoSchemaRef>,
    ) -> Result<NodeWithIncomingEdges> {
        let expression = planner.create_physical_expr(&self.watermark_expression, &self.schema)?;
        let expression = serialize_physical_expr(&expression, &DefaultPhysicalExtensionCodec {})?;
        let node = LogicalNode::single(
            index as u32,
            format!("watermark_{index}"),
            OperatorName::ExpressionWatermark,
            ExpressionWatermarkConfig {
                period_micros: 1_000_000,
                idle_time_micros: self.idle_time.map(|t| t.as_micros() as u64),
                expression: expression.encode_to_vec(),
                input_schema: Some(self.arroyo_schema().into()),
            }
            .encode_to_vec(),
            "watermark".to_string(),
            1,
        );

        let incoming_edge =
            LogicalEdge::project_all(LogicalEdgeType::Forward, input_schemas[0].as_ref().clone());
        Ok(NodeWithIncomingEdges {
            node,
            edges: vec![incoming_edge],
        })
    }
    fn output_schema(&self) -> ArroyoSchema {
        self.arroyo_schema()
    }
}

impl WatermarkNode {
    pub(crate) fn new(
        input: LogicalPlan,
        qualifier: TableReference,
        watermark_expression: Expr,
        idle_time: Option<Duration>,
    ) -> Result<Self> {
        let schema = add_timestamp_field(input.schema().clone(), Some(qualifier.clone()))?;
        let timestamp_index = schema
            .index_of_column_by_name(None, TIMESTAMP_FIELD)
            .ok_or_else(|| DataFusionError::Plan("missing timestamp column".to_string()))?;
        Ok(Self {
            input,
            qualifier,
            watermark_expression,
            schema,
            idle_time,
            timestamp_index,
        })
    }
    pub(crate) fn arroyo_schema(&self) -> ArroyoSchema {
        ArroyoSchema::new_unkeyed(self.schema.inner().clone(), self.timestamp_index)
    }
}
