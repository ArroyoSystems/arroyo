use crate::config::Transform;
use arrow::array::ArrayRef;
use arrow::compute::cast;
use arrow::datatypes::{DataType, TimeUnit};
use arrow::error::ArrowError;
use datafusion::common::{ScalarValue, exec_datafusion_err, exec_err};
use datafusion::error::Result as DFResult;
use datafusion::execution::FunctionRegistry;
use datafusion::functions::{export_functions, make_udf_function};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use iceberg::transform::create_transform_function;

/// Applies an Iceberg partition transform to an Arrow array, with iceberg-rust's implementation
/// of the spec. Iceberg has no 16-bit integers or millisecond times, so those are transformed as
/// the types they have in Iceberg.
pub fn transform_arrow(array: ArrayRef, transform: Transform) -> Result<ArrayRef, ArrowError> {
    if transform == Transform::Identity {
        return Ok(array);
    }
    let array = match array.data_type() {
        DataType::Int16 => cast(&array, &DataType::Int32)?,
        DataType::Time32(_) => cast(&array, &DataType::Time64(TimeUnit::Microsecond))?,
        _ => array,
    };
    create_transform_function(&transform.into())
        .and_then(|f| f.transform(array))
        .map_err(|e| ArrowError::ComputeError(e.to_string()))
}

macro_rules! make_transform_udf {
    (
        $type_name:ident,
        $udf_name:ident,
        $ret_ty:expr,
        $signature:expr,
        $mk_transform:expr,
    ) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        struct $type_name(Signature);

        impl ScalarUDFImpl for $type_name {
            fn name(&self) -> &str {
                stringify!($udf_name)
            }

            fn signature(&self) -> &Signature {
                &self.0
            }

            fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
                $ret_ty(arg_types)
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
                let transform: DFResult<Transform> = $mk_transform(&args);
                let arr = args.args[0].to_array(args.number_rows)?;
                transform_arrow(arr, transform?)
                    .map(ColumnarValue::Array)
                    .map_err(|e| exec_datafusion_err!("{}: {}", self.name(), e))
            }
        }

        impl $type_name {
            fn new() -> Self {
                Self($signature)
            }
        }

        make_udf_function!($type_name, $udf_name);
    };
}
fn scalar_to_u32(arg: &ColumnarValue, fname: &str, pos: usize) -> DFResult<u32> {
    match arg {
        ColumnarValue::Scalar(ScalarValue::UInt32(Some(v))) => Ok(*v),
        ColumnarValue::Scalar(ScalarValue::UInt64(Some(v))) => u32::try_from(*v)
            .map_err(|_| exec_datafusion_err!("{fname}: arg#{pos} out of u32 range ({v})")),
        ColumnarValue::Scalar(ScalarValue::Int32(Some(v))) => u32::try_from(*v)
            .map_err(|_| exec_datafusion_err!("{fname}: arg#{pos} out of u32 range ({v})")),
        ColumnarValue::Scalar(ScalarValue::Int64(Some(v))) => u32::try_from(*v)
            .map_err(|_| exec_datafusion_err!("{fname}: arg#{pos} out of u32 range ({v})")),
        ColumnarValue::Scalar(ScalarValue::Null) => Err(exec_datafusion_err!(
            "{fname}: arg#{pos} must be non-null integer scalar"
        )),
        _ => Err(exec_datafusion_err!(
            "{fname}: arg#{pos} must be integer scalar"
        )),
    }
}

fn truncate_return_type(arg_types: &[DataType]) -> DFResult<DataType> {
    let Some(lhs) = arg_types.first() else {
        return Ok(DataType::Null);
    };
    match lhs {
        // truncated as an Iceberg int
        DataType::Int16 => Ok(DataType::Int32),
        DataType::Int32 | DataType::Int64 | DataType::Utf8 | DataType::Binary => Ok(lhs.clone()),
        other => Err(exec_datafusion_err!(
            "ice_truncate expects Int16/Int32/Int64/Utf8/Binary as first arg, got {other:?}"
        )),
    }
}

fn bucket_return_type(_arg_types: &[DataType]) -> DFResult<DataType> {
    Ok(DataType::Int32)
}

fn i32_return_type(_arg_types: &[DataType]) -> DFResult<DataType> {
    Ok(DataType::Int32)
}

fn date_return_type(_arg_types: &[DataType]) -> DFResult<DataType> {
    Ok(DataType::Date32)
}

fn time_signature() -> Signature {
    Signature::new(
        TypeSignature::OneOf(vec![
            TypeSignature::Exact(vec![DataType::Date32]),
            TypeSignature::Exact(vec![DataType::Timestamp(TimeUnit::Microsecond, None)]),
        ]),
        Volatility::Immutable,
    )
}

make_transform_udf!(
    IceIdentity,
    ice_identity,
    |arg_types: &[DataType]| Ok(arg_types.first().cloned().unwrap_or(DataType::Null)),
    // any single arg
    Signature::new(TypeSignature::Any(1), Volatility::Immutable),
    |_args: &ScalarFunctionArgs| Ok(Transform::Identity),
);

make_transform_udf!(
    IceDay,
    ice_day,
    date_return_type,
    time_signature(),
    |_args: &ScalarFunctionArgs| Ok(Transform::Day),
);

make_transform_udf!(
    IceMonth,
    ice_month,
    i32_return_type,
    time_signature(),
    |_args: &ScalarFunctionArgs| Ok(Transform::Month),
);

make_transform_udf!(
    IceYear,
    ice_year,
    i32_return_type,
    time_signature(),
    |_args: &ScalarFunctionArgs| Ok(Transform::Year),
);

make_transform_udf!(
    IceHour,
    ice_hour,
    i32_return_type,
    time_signature(),
    |_args: &ScalarFunctionArgs| Ok(Transform::Hour),
);

make_transform_udf!(
    IceTruncate,
    ice_truncate,
    truncate_return_type,
    // two args: (Int16|Int32|Int64|Utf8|Binary, Int32 m)
    Signature::new(
        TypeSignature::OneOf(vec![
            TypeSignature::Exact(vec![DataType::Int16, DataType::Int32]),
            TypeSignature::Exact(vec![DataType::Int32, DataType::Int32]),
            TypeSignature::Exact(vec![DataType::Int64, DataType::Int32]),
            TypeSignature::Exact(vec![DataType::Utf8, DataType::Int32]),
            TypeSignature::Exact(vec![DataType::Binary, DataType::Int32]),
        ],),
        Volatility::Immutable
    ),
    |args: &ScalarFunctionArgs| {
        if args.args.len() != 2 {
            return exec_err!("ice_truncate requires 2 args (value, m)");
        }
        let arg0 = scalar_to_u32(&args.args[1], "ice_truncate", 2)?;
        Ok(Transform::Truncate { arg0 })
    },
);

make_transform_udf!(
    IceBucket,
    ice_bucket,
    bucket_return_type,
    // two args: (value, Int32 m). value types validated by iceberg-rust.
    Signature::new(TypeSignature::Any(2), Volatility::Immutable),
    |args: &ScalarFunctionArgs| {
        if args.args.len() != 2 {
            return exec_err!("ice_bucket requires 2 args (value, m)");
        }
        let arg0 = scalar_to_u32(&args.args[1], "ice_bucket", 2)?;
        Ok(Transform::Bucket { arg0 })
    },
);

pub fn register_all(registery: &mut dyn FunctionRegistry) -> DFResult<()> {
    registery.register_udf(ice_identity())?;
    registery.register_udf(ice_hour())?;
    registery.register_udf(ice_day())?;
    registery.register_udf(ice_month())?;
    registery.register_udf(ice_year())?;
    registery.register_udf(ice_truncate())?;
    registery.register_udf(ice_bucket())?;
    Ok(())
}

pub mod fns {
    use super::*;

    export_functions!(
        (ice_identity, "computes the iceberg identity transform", value),
        (ice_hour, "computes the iceberg hour transform", timestamp),
        (ice_day, "computes the iceberg day transform", timestamp),
        (ice_month, "computes the iceberg month transform", timestamp),
        (ice_year, "computes the iceberg year transform", timestamp),
        (ice_truncate, "computes the iceberg truncate transform", num len),
        (ice_bucket, "computes the iceberg bucket transform", value count)
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Date32Array, Int16Array, Int32Array, Int64Array, Time32MillisecondArray,
        TimestampMicrosecondArray,
    };
    use std::sync::Arc;

    fn transform(array: ArrayRef, transform: Transform) -> ArrayRef {
        transform_arrow(array, transform).unwrap()
    }

    #[test]
    fn transforms_match_the_iceberg_spec() {
        // 2023-05-01 is month 640 since the epoch
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(19478), None]));
        let months: ArrayRef = Arc::new(Int32Array::from(vec![Some(640), None]));
        assert_eq!(&transform(dates.clone(), Transform::Month), &months);
        // the day transform produces dates
        assert_eq!(&transform(dates.clone(), Transform::Day), &dates);

        // pre-epoch times round down
        let ts: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![-1]));
        let days: ArrayRef = Arc::new(Date32Array::from(vec![-1]));
        assert_eq!(&transform(ts, Transform::Day), &days);

        // (hash & i32::MAX) % n, where 17_486 hashes to -653330422 and 22:31:08 (as micros) to
        // -662762989 (https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements)
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![17_486]));
        let buckets: ArrayRef = Arc::new(Int32Array::from(vec![226]));
        assert_eq!(&transform(ints, Transform::Bucket { arg0: 1000 }), &buckets);
        let times: ArrayRef = Arc::new(Time32MillisecondArray::from(vec![81_068_000]));
        let buckets: ArrayRef = Arc::new(Int32Array::from(vec![659]));
        assert_eq!(
            &transform(times, Transform::Bucket { arg0: 1000 }),
            &buckets
        );

        // 16-bit ints are transformed as Iceberg ints
        let shorts: ArrayRef = Arc::new(Int16Array::from(vec![-15]));
        let truncated: ArrayRef = Arc::new(Int32Array::from(vec![-20]));
        assert_eq!(
            &transform(shorts, Transform::Truncate { arg0: 10 }),
            &truncated
        );
    }
}
