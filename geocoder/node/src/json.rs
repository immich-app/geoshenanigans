//! Integer conversion at the JavaScript Number / serde boundary.
use crate::constants::JS_INTEGER_LIMIT;
use napi::{bindgen_prelude::FromNapiValue, sys, Error, Result};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Number, Value};

pub struct Input(Value);

impl FromNapiValue for Input {
    unsafe fn from_napi_value(env: sys::napi_env, raw: sys::napi_value) -> Result<Self> {
        // napi refuses NaN and infinities before there is a JSON number to inspect.
        unsafe { Value::from_napi_value(env, raw) }.map(Self).map_err(|mut e| {
            e.reason = format!("expected JSON with finite numbers: {}", e.reason);
            e
        })
    }
}

impl Input {
    pub fn normalized(mut self) -> Result<Value> {
        discard_invalid_search_rows(&mut self.0);
        if let Some(builds) = self.0.get_mut("builds").and_then(Value::as_object_mut) {
            for build in builds.values_mut() {
                if let Some(manifest) = build.get_mut("manifest") {
                    discard_invalid_search_rows(manifest);
                }
            }
        }
        convert_integers(&mut self.0, Number::from)?;
        Ok(self.0)
    }
}

// An out-of-range display number must be discarded before exact planner integers are checked.
fn discard_invalid_search_rows(manifest: &mut Value) {
    let Some(table) = manifest.get_mut("search_budgets") else { return };
    if let Some(rows) = table.as_object_mut() {
        for row in rows.values_mut() {
            if convert_integers(row, Number::from).is_err() {
                *row = Value::Null;
            }
        }
    } else {
        *table = Value::Null;
    }
}

pub fn parse<T: DeserializeOwned>(input: Input) -> Result<T> {
    serde_json::from_value(input.normalized()?).map_err(super::reason)
}

pub fn value(result: impl Serialize) -> Result<Value> {
    let mut out = serde_json::to_value(result).map_err(super::reason)?;
    // A JSON double always produces a JS number, including in an embedding that enables napi6.
    convert_integers(&mut out, |integer| Number::from_f64(integer as f64).unwrap())?;
    Ok(out)
}

fn convert_integers(value: &mut Value, encode: fn(i64) -> Number) -> Result<()> {
    match value {
        Value::Array(items) => items.iter_mut().try_for_each(|v| convert_integers(v, encode)),
        Value::Object(fields) => fields.values_mut().try_for_each(|v| convert_integers(v, encode)),
        Value::Number(number) => {
            // Check integer results before any cast to double: 2^53 + 1 would round to 2^53.
            let integer = if number.is_f64() {
                let double = number.as_f64().unwrap();
                if double.fract() != 0.0 {
                    // Serde accepts fractions only where the target type permits them.
                    return Ok(());
                }
                Some(double as i64)
            } else {
                number.as_i64()
            };
            let integer = integer
                .filter(|i| (-JS_INTEGER_LIMIT..=JS_INTEGER_LIMIT).contains(i))
                .ok_or_else(|| Error::from_reason("integer outside the exact JavaScript number range [-2^53, 2^53]"))?;
            *number = encode(integer);
            Ok(())
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_integers_keep_their_sign_through_the_inclusive_boundary() {
        for n in [-(5_i64 << 30), -JS_INTEGER_LIMIT, JS_INTEGER_LIMIT] {
            let input = Input(Value::from(n as f64));
            assert_eq!(parse::<i64>(input).unwrap(), n);
            let out = value(n).unwrap();
            assert!(out.is_f64());
            assert_eq!(out.as_f64(), Some(n as f64));
        }
        assert!(value(-JS_INTEGER_LIMIT - 1).is_err());
        assert!(value(u64::MAX).is_err());
    }
}
