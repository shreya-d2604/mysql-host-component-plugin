//! `mysql-value` to sqlx parameters, and sqlx rows back to `mysql-value`.

use sqlx::mysql::types::{MySqlTime, MySqlTimeSign};
use sqlx::mysql::{MySql, MySqlArguments, MySqlRow};
use sqlx::{Arguments as _, Column as _, Row as _, Type, TypeInfo as _, ValueRef as _};
use time::{Month, PrimitiveDateTime};

use crate::bindings::exports::wasmcloud::mysql::types::{Date, Datetime, Error, MysqlValue, Time};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Encodes a statement's parameters, in order.
pub(crate) fn arguments(params: Vec<MysqlValue>) -> Result<MySqlArguments, Error> {
    let mut arguments = MySqlArguments::default();
    for (index, param) in params.into_iter().enumerate() {
        add(&mut arguments, param)
            .map_err(|e| Error::InvalidParams(format!("parameter {}: {e}", index + 1)))?;
    }
    Ok(arguments)
}

fn add(arguments: &mut MySqlArguments, param: MysqlValue) -> Result<(), BoxError> {
    match param {
        MysqlValue::Null => arguments.add(None::<String>),
        MysqlValue::Boolean(v) => arguments.add(v),
        MysqlValue::Tinyint(v) => arguments.add(v),
        MysqlValue::TinyintUnsigned(v) => arguments.add(v),
        MysqlValue::Smallint(v) => arguments.add(v),
        MysqlValue::SmallintUnsigned(v) | MysqlValue::Year(v) => arguments.add(v),
        MysqlValue::Int(v) => arguments.add(v),
        MysqlValue::IntUnsigned(v) => arguments.add(v),
        MysqlValue::Bigint(v) => arguments.add(v),
        MysqlValue::BigintUnsigned(v) | MysqlValue::Bit(v) => arguments.add(v),
        MysqlValue::Float(v) => arguments.add(v),
        MysqlValue::Double(v) => arguments.add(v),
        MysqlValue::Decimal(v) | MysqlValue::Text(v) | MysqlValue::Json(v) => arguments.add(v),
        MysqlValue::Bytes(v) => arguments.add(v),
        MysqlValue::Date(v) => arguments.add(to_date(v)?),
        MysqlValue::Datetime(v) | MysqlValue::Timestamp(v) => arguments.add(to_datetime(v)?),
        MysqlValue::Time(v) => arguments.add(to_time(v)?),
    }
}

/// Decodes one row, positionally.
pub(crate) fn row(row: &MySqlRow) -> Result<Vec<MysqlValue>, Error> {
    (0..row.len())
        .map(|index| {
            value(row, index).map_err(|e| {
                let name = row.column(index).name();
                Error::ValueConversionFailed(format!("column {index} ({name}): {e}"))
            })
        })
        .collect()
}

/// Decodes one value by the type the server reported for it. The `unchecked`
/// reads are for types sqlx only decodes into Rust types of other crates, or
/// not into a string at all.
fn value(row: &MySqlRow, index: usize) -> Result<MysqlValue, BoxError> {
    let raw = row.try_get_raw(index)?;
    if raw.is_null() {
        return Ok(MysqlValue::Null);
    }
    let info = raw.type_info().into_owned();
    Ok(match info.name() {
        // `TINYINT(1)` can hold any byte, so only 0 and 1 are booleans.
        "BOOLEAN" => match row.try_get_unchecked::<i64, _>(index)? {
            0 => MysqlValue::Boolean(false),
            1 => MysqlValue::Boolean(true),
            other => MysqlValue::Tinyint(other.try_into()?),
        },
        "TINYINT" => MysqlValue::Tinyint(row.try_get(index)?),
        "TINYINT UNSIGNED" => MysqlValue::TinyintUnsigned(row.try_get(index)?),
        "SMALLINT" => MysqlValue::Smallint(row.try_get(index)?),
        "SMALLINT UNSIGNED" => MysqlValue::SmallintUnsigned(row.try_get(index)?),
        "MEDIUMINT" | "INT" => MysqlValue::Int(row.try_get(index)?),
        "MEDIUMINT UNSIGNED" | "INT UNSIGNED" => MysqlValue::IntUnsigned(row.try_get(index)?),
        "BIGINT" => MysqlValue::Bigint(row.try_get(index)?),
        "BIGINT UNSIGNED" => MysqlValue::BigintUnsigned(row.try_get(index)?),
        "FLOAT" => MysqlValue::Float(row.try_get(index)?),
        "DOUBLE" => MysqlValue::Double(row.try_get(index)?),
        "DECIMAL" => MysqlValue::Decimal(row.try_get_unchecked(index)?),
        "YEAR" => MysqlValue::Year(row.try_get_unchecked(index)?),
        "BIT" => MysqlValue::Bit(row.try_get_unchecked(index)?),
        "DATE" => MysqlValue::Date(from_date(row.try_get(index)?)),
        "TIME" => MysqlValue::Time(from_time(row.try_get(index)?)?),
        "DATETIME" => MysqlValue::Datetime(from_datetime(row.try_get(index)?)),
        "TIMESTAMP" => MysqlValue::Timestamp(from_datetime(row.try_get_unchecked(index)?)),
        "ENUM" | "SET" => MysqlValue::Text(row.try_get_unchecked(index)?),
        // sqlx names these by the server's `BINARY` flag, which text in a
        // `_bin` collation carries too. Only the character set tells text from
        // bytes, and that is what `String` checks.
        "CHAR" | "VARCHAR" | "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT" | "BINARY"
        | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB" => {
            if <String as Type<MySql>>::compatible(&info) {
                MysqlValue::Text(row.try_get_unchecked(index)?)
            } else {
                MysqlValue::Bytes(row.try_get_unchecked(index)?)
            }
        }
        "GEOMETRY" => MysqlValue::Bytes(row.try_get_unchecked(index)?),
        "JSON" => MysqlValue::Json(row.try_get_unchecked(index)?),
        "NULL" => MysqlValue::Null,
        other => return Err(format!("unsupported column type {other}").into()),
    })
}

fn to_date(date: Date) -> Result<time::Date, BoxError> {
    let month = Month::try_from(date.month)?;
    Ok(time::Date::from_calendar_date(
        date.year.into(),
        month,
        date.day,
    )?)
}

fn to_datetime(value: Datetime) -> Result<PrimitiveDateTime, BoxError> {
    let time =
        time::Time::from_hms_micro(value.hour, value.minute, value.second, value.microsecond)?;
    Ok(PrimitiveDateTime::new(to_date(value.date)?, time))
}

fn to_time(value: Time) -> Result<MySqlTime, BoxError> {
    let sign = if value.negative {
        MySqlTimeSign::Negative
    } else {
        MySqlTimeSign::Positive
    };
    Ok(MySqlTime::new(
        sign,
        value.hours.into(),
        value.minutes,
        value.seconds,
        value.microsecond,
    )?)
}

fn from_date(date: time::Date) -> Date {
    Date {
        // MySQL's years run from 0 to 9999.
        year: date.year().unsigned_abs() as u16,
        month: date.month().into(),
        day: date.day(),
    }
}

fn from_datetime(value: PrimitiveDateTime) -> Datetime {
    Datetime {
        date: from_date(value.date()),
        hour: value.hour(),
        minute: value.minute(),
        second: value.second(),
        microsecond: value.microsecond(),
    }
}

fn from_time(value: MySqlTime) -> Result<Time, BoxError> {
    Ok(Time {
        negative: value.sign().is_negative(),
        hours: value.hours().try_into()?,
        minutes: value.minutes(),
        seconds: value.seconds(),
        microsecond: value.microseconds(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date(year: u16, month: u8, day: u8) -> Date {
        Date { year, month, day }
    }

    #[test]
    fn a_date_that_does_not_exist_names_its_parameter() {
        let params = vec![MysqlValue::Null, MysqlValue::Date(date(2025, 2, 29))];
        let Err(Error::InvalidParams(message)) = arguments(params) else {
            panic!("expected invalid-params");
        };
        assert!(message.starts_with("parameter 2:"), "{message}");
    }

    #[test]
    fn a_time_outside_mysqls_range_is_refused() {
        let time = |hours| {
            MysqlValue::Time(Time {
                negative: true,
                hours,
                minutes: 0,
                seconds: 0,
                microsecond: 0,
            })
        };
        assert!(arguments(vec![time(838)]).is_ok());
        assert!(arguments(vec![time(839)]).is_err());
    }

    #[test]
    fn dates_and_times_survive_a_round_trip() {
        let value = Datetime {
            date: date(2024, 2, 29),
            hour: 23,
            minute: 59,
            second: 58,
            microsecond: 123_456,
        };
        let back = from_datetime(to_datetime(value).unwrap());
        assert_eq!(format!("{back:?}"), format!("{value:?}"));

        let value = Time {
            negative: true,
            hours: 500,
            minutes: 1,
            seconds: 2,
            microsecond: 3,
        };
        let back = from_time(to_time(value).unwrap()).unwrap();
        assert_eq!(format!("{back:?}"), format!("{value:?}"));
    }
}
