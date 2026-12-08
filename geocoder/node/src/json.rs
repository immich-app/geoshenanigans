//! Integer conversion at the JavaScript Number / serde boundary.
use crate::constants::JS_INTEGER_LIMIT;
use napi::{
    bindgen_prelude::{FromNapiValue, Object},
    sys, Error, Result,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Number, Value};
use std::ptr;

// JSON.parse reads 1e400 as Infinity, which no JSON number holds. It keeps its place, so a display
// figure can be discarded alone, and refuses the input anywhere else.
const NON_FINITE: &str = "\u{0}non-finite number";
const FINITE_ONLY: &str = "expected JSON with finite numbers";
// napi-rs's own bounds for a JSON value: a cyclic or widely shared object fails, never the stack.
const MAX_DEPTH: u32 = 128;
const MAX_NODES: usize = 1_000_000;

pub struct Input(Value);

impl FromNapiValue for Input {
    unsafe fn from_napi_value(env: sys::napi_env, raw: sys::napi_value) -> Result<Self> {
        let mut nodes = MAX_NODES;
        unsafe { from_js(env, raw, MAX_DEPTH, &mut nodes) }.map(Self)
    }
}

fn ok(status: sys::napi_status) -> Result<()> {
    if status == sys::Status::napi_ok {
        Ok(())
    } else {
        Err(Error::from_reason(format!(
            "reading a JSON value failed (N-API status {status})"
        )))
    }
}

/// napi-rs's conversion to a JSON value, with each non-finite number kept as NON_FINITE.
unsafe fn from_js(
    env: sys::napi_env,
    raw: sys::napi_value,
    depth: u32,
    nodes: &mut usize,
) -> Result<Value> {
    *nodes = nodes
        .checked_sub(1)
        .ok_or_else(|| Error::from_reason("Exceeded maximum JSON value count"))?;
    let mut kind = 0;
    ok(unsafe { sys::napi_typeof(env, raw, &mut kind) })?;
    match kind {
        sys::ValueType::napi_number => {
            if !unsafe { f64::from_napi_value(env, raw) }?.is_finite() {
                return Ok(Value::String(NON_FINITE.to_owned()));
            }
            unsafe { Number::from_napi_value(env, raw) }.map(Value::Number)
        }
        sys::ValueType::napi_object => {
            let depth = depth
                .checked_sub(1)
                .ok_or_else(|| Error::from_reason("Exceeded maximum JSON nesting depth"))?;
            let mut array = false;
            ok(unsafe { sys::napi_is_array(env, raw, &mut array) })?;
            if array {
                let mut len = 0;
                ok(unsafe { sys::napi_get_array_length(env, raw, &mut len) })?;
                return (0..len)
                    .map(|i| {
                        let mut item = ptr::null_mut();
                        ok(unsafe { sys::napi_get_element(env, raw, i, &mut item) })?;
                        unsafe { from_js(env, item, depth, nodes) }
                    })
                    .collect::<Result<_>>()
                    .map(Value::Array);
            }
            let object = unsafe { Object::from_napi_value(env, raw) }?;
            let mut fields = Map::new();
            for key in Object::keys(&object)? {
                let (mut name, mut field, mut field_kind) = (ptr::null_mut(), ptr::null_mut(), 0);
                ok(unsafe {
                    sys::napi_create_string_utf8(
                        env,
                        key.as_ptr().cast(),
                        key.len() as isize,
                        &mut name,
                    )
                })?;
                ok(unsafe { sys::napi_get_property(env, raw, name, &mut field) })?;
                ok(unsafe { sys::napi_typeof(env, field, &mut field_kind) })?;
                // As JSON.stringify and napi-rs leave an undefined property out.
                if field_kind != sys::ValueType::napi_undefined {
                    fields.insert(key, unsafe { from_js(env, field, depth, nodes) }?);
                }
            }
            Ok(Value::Object(fields))
        }
        _ => unsafe { Value::from_napi_value(env, raw) }.map_err(|mut e| {
            e.reason = format!("{FINITE_ONLY}: {}", e.reason);
            e
        }),
    }
}

impl Input {
    pub fn normalized(mut self) -> Result<Value> {
        discard_invalid_display(&mut self.0);
        if let Some(builds) = self.0.get_mut("builds").and_then(Value::as_object_mut) {
            for build in builds.values_mut() {
                if let Some(manifest) = build.get_mut("manifest") {
                    discard_invalid_display(manifest);
                }
            }
        }
        convert_integers(&mut self.0, Number::from)?;
        Ok(self.0)
    }
}

// A display figure that no JavaScript number holds exactly (a search budget row, a preset's update
// estimates or recommended memory, an axis value's counts) is discarded alone, before the exact
// planner and dataset integers are checked.
fn discard_invalid_display(manifest: &mut Value) {
    fn discard(field: &mut Value) {
        if convert_integers(field, Number::from).is_err() {
            *field = Value::Null;
        }
    }
    match manifest.get_mut("search_budgets") {
        Some(Value::Object(rows)) => rows.values_mut().for_each(discard),
        Some(table) => *table = Value::Null,
        None => {}
    }
    if let Some(presets) = manifest.get_mut("presets").and_then(Value::as_array_mut) {
        for preset in presets.iter_mut().filter_map(Value::as_object_mut) {
            for name in ["update_estimates", "recommended_memory_bytes"] {
                if let Some(field) = preset.get_mut(name) {
                    discard(field);
                }
            }
        }
    }
    if let Some(axes) = manifest.get_mut("axes").and_then(Value::as_object_mut) {
        for values in axes
            .values_mut()
            .filter_map(|axis| axis.get_mut("values")?.as_object_mut())
        {
            for value in values.values_mut().filter_map(Value::as_object_mut) {
                for name in ["count", "count_by_region"] {
                    if let Some(field) = value.get_mut(name) {
                        discard(field);
                    }
                }
            }
        }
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
        Value::String(text) if text == NON_FINITE => Err(Error::from_reason(FINITE_ONLY)),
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

    fn manifest(bad: Value) -> Value {
        serde_json::json!({
            "files": {"a.bin": {"size_raw": 4}},
            "search_budgets": {"x/a": {"search_bytes": bad, "search_scratch": 1}, "x/b": {"search_bytes": 2, "search_scratch": 3}},
            "presets": [{"id": "p", "update_estimates": {"ssd_seconds": [bad, 1]}, "recommended_memory_bytes": bad},
                        {"id": "q", "recommended_memory_bytes": 5}],
            "axes": {"poi_tier": {"values": {"major": {"count": bad, "count_by_region": {"europe": bad}},
                                             "all": {"count": 6}}}}
        })
    }

    #[test]
    fn an_overflowing_display_figure_is_discarded_alone_in_every_manifest() {
        for bad in [Value::from(1_u64 << 54), Value::from(NON_FINITE)] {
            let top = Input(manifest(bad.clone())).normalized().unwrap();
            let request =
                Input(serde_json::json!({"builds": {"2026-12-03": {"manifest": manifest(bad)}}}))
                    .normalized()
                    .unwrap();
            for m in [&top, &request["builds"]["2026-12-03"]["manifest"]] {
                assert_eq!(m["search_budgets"]["x/a"], Value::Null);
                assert_eq!(m["search_budgets"]["x/b"]["search_scratch"], 3);
                assert_eq!(m["presets"][0]["update_estimates"], Value::Null);
                assert_eq!(m["presets"][0]["recommended_memory_bytes"], Value::Null);
                assert_eq!(m["presets"][1]["recommended_memory_bytes"], 5);
                assert_eq!(
                    m["axes"]["poi_tier"]["values"]["major"]["count"],
                    Value::Null
                );
                assert_eq!(
                    m["axes"]["poi_tier"]["values"]["major"]["count_by_region"],
                    Value::Null
                );
                assert_eq!(m["axes"]["poi_tier"]["values"]["all"]["count"], 6);
                assert_eq!(m["files"]["a.bin"]["size_raw"], 4);
            }
        }
    }

    #[test]
    fn an_overflowing_planner_figure_still_refuses_the_manifest() {
        for (bad, error) in [
            (Value::from(1_u64 << 54), "2^53"),
            (Value::from(NON_FINITE), "finite"),
        ] {
            let mut m = manifest(Value::from(1));
            m["files"]["a.bin"]["size_raw"] = bad.clone();
            assert!(Input(m).normalized().unwrap_err().reason.contains(error));
            let request = serde_json::json!({"availableBytes": bad});
            assert!(Input(request).normalized().unwrap_err().reason.contains(error));
        }
    }
}
