use crate::config::{IcebergPartitioning, PartitioningConfig};
use arrow::array::{ArrayRef, AsArray};
use arrow::compute::cast;
use arrow::datatypes::DataType;

#[derive(Clone, Debug)]
pub enum PartitionerMode {
    FileConfig(PartitioningConfig),
    Iceberg(IcebergPartitioning),
}

impl PartitionerMode {
    pub fn hive_style_paths(&self) -> bool {
        match self {
            PartitionerMode::FileConfig(_) => true,
            PartitionerMode::Iceberg(_) => false,
        }
    }

    /// The directory of a partition's files, given the partition's key values. With hive-style
    /// paths, the partition key is a single string that is the directory.
    pub fn hive_path(&self, key_values: &[ArrayRef]) -> Option<String> {
        if !self.hive_style_paths() {
            return None;
        }

        let path = cast(key_values.first()?, &DataType::Utf8).expect("partition key is a string");
        Some(path.as_string::<i32>().value(0).to_string())
    }
}

#[cfg(test)]
mod tests {
    use crate::config::PartitioningConfig;
    use arrow::array::{AsArray, RecordBatch, TimestampNanosecondArray};
    use arroyo_rpc::df::ArroyoSchema;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::ColumnarValue;
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    use std::sync::Arc;

    fn test_pattern(pattern: &str, expected: &str) -> anyhow::Result<()> {
        let config = PartitioningConfig {
            time_pattern: Some(pattern.to_string()),
            ..Default::default()
        };

        let test_schema = Arc::new(ArroyoSchema::from_fields(vec![]));

        let expr = config.partition_expr(&test_schema.schema)?.unwrap();
        let expr = DefaultPhysicalPlanner::default().create_physical_expr(
            &expr,
            &test_schema.schema.as_ref().clone().try_into()?,
            &SessionStateBuilder::new().build(),
        )?;

        let data = RecordBatch::try_new(
            test_schema.schema.clone(),
            vec![Arc::new(TimestampNanosecondArray::from_value(
                1759871368595325952,
                1,
            ))],
        )
        .unwrap();

        match expr.evaluate(&data)? {
            ColumnarValue::Array(a) => {
                assert_eq!(a.as_string::<i32>().value(0), expected)
            }
            ColumnarValue::Scalar(_) => {
                panic!("should be array");
            }
        }

        Ok(())
    }

    #[test]
    fn test_timestamp_udf() {
        test_pattern("%Y", "2025").unwrap();
        test_pattern("%Y-%m-%d", "2025-10-07").unwrap();
        test_pattern("%Y%m%d", "20251007").unwrap();
        test_pattern("%H", "21").unwrap();
        test_pattern("%H:%M:%S", "21:09:28").unwrap();
        test_pattern("%Y/%m/%d/%H", "2025/10/07/21").unwrap();
        test_pattern("year=%Y/month=%m/day=%d", "year=2025/month=10/day=07").unwrap();
        test_pattern("%Y-%m-%dT%H:%M:%S%.3fZ", "2025-10-07T21:09:28.595Z").unwrap();
        test_pattern("literal_text_%Y%m%d", "literal_text_20251007").unwrap();

        // invalid pattern
        test_pattern("%F/%H%M%S%L", "").unwrap_err();
    }
}
