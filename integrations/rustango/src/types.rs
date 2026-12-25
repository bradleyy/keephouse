//! rustango's field types as ClickHouse types.

use rustango::core::{ArrayElem, FieldSchema, FieldType};

/// The type of a column.
///
/// # Errors
/// What to do about a field that ClickHouse has no fitting type for, or no NULL.
pub(crate) fn clickhouse_type(field: &FieldSchema) -> Result<String, String> {
    let none = || {
        let (column, kind) = (field.column, field.ty.as_str());
        Err(format!("is a {kind}, which has no ClickHouse type. Choose one with .types(&[(\"{column}\", \"...\")])"))
    };
    let kind = match field.ty {
        FieldType::I16 => "Int16".to_owned(),
        FieldType::I32 => "Int32".to_owned(),
        FieldType::I64 => "Int64".to_owned(),
        FieldType::F32 => "Float32".to_owned(),
        FieldType::F64 => "Float64".to_owned(),
        FieldType::Bool => "Bool".to_owned(),
        // A closed list has few values. An Enum would need an ALTER for each new one.
        FieldType::String if field.choices.is_some() => {
            let inner = if field.nullable { "Nullable(String)" } else { "String" };
            return Ok(format!("LowCardinality({inner})"));
        }
        FieldType::String | FieldType::Binary => "String".to_owned(),
        // rustango keeps microseconds in UTC on every database.
        FieldType::DateTime => "DateTime64(6, 'UTC')".to_owned(),
        // `Date` begins in 1970, and the dates of the model need not.
        FieldType::Date => "Date32".to_owned(),
        FieldType::Time => "Time64(6)".to_owned(),
        FieldType::Uuid => "UUID".to_owned(),
        // ClickHouse's JSON takes only objects, and the field can hold any value.
        FieldType::Json => "String".to_owned(),
        FieldType::Decimal => match field.decimal {
            Some(digits) => format!("Decimal({}, {})", digits.max_digits(), digits.decimal_places()),
            // Wide enough for every `rust_decimal::Decimal`.
            None => "Decimal(57, 28)".to_owned(),
        },
        // These are never NULL in ClickHouse.
        FieldType::Array(_) | FieldType::HStore | FieldType::Vector(_) if field.nullable => {
            return Err("can be NULL, and ClickHouse has no NULL for arrays and maps. Make the field required".into());
        }
        FieldType::Array(ArrayElem::Text) => "Array(String)".to_owned(),
        FieldType::Array(ArrayElem::Int) => "Array(Int32)".to_owned(),
        FieldType::Array(ArrayElem::BigInt) => "Array(Int64)".to_owned(),
        FieldType::HStore => "Map(String, Nullable(String))".to_owned(),
        FieldType::Vector(_) => "Array(Float32)".to_owned(),
        // Ranges and points, and whatever rustango adds.
        _ => return none(),
    };
    Ok(if field.nullable { format!("Nullable({kind})") } else { kind })
}
