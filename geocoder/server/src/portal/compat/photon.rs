use axum::http::HeaderMap;
use place_search::constants::{
    BIAS_SCALE_MAX, BIAS_ZOOM_MAX, LATITUDE_MAX, LONGITUDE_MAX, PHOTON_DEFAULT_LIMIT, PHOTON_LANGUAGES, PHOTON_LAYERS,
};
use place_search::index::entities::OsmKind;
use place_search::profile::{Bias, OsmTagFilter, Profile, SearchRequest, Viewbox};
use place_search::query::output::PlaceMatch;
use place_search::request_params::{self, LanguageInput};
use serde_json::{json, Value};

use super::{header_language, sorted_box, Params, SearchOutput};

const PARAMETERS: &[&str] = &[
    "location_bias_scale",
    "debug",
    "dedupe",
    "bbox",
    "countrycode",
    "lon",
    "zoom",
    "layer",
    "q",
    "limit",
    "osm_tag",
    "lang",
    "lat",
    "key",
    "dataset",
];

fn parameter_error(name: &str, value: Value, messages: &[&str]) -> Value {
    let errors: Vec<_> = messages.iter().map(|message| json!({"message":message,"args":{},"value":value})).collect();
    json!({name: errors})
}

fn conversion_error(name: &str, input: &str) -> Value {
    parameter_error(name, json!(input), &["TYPE_CONVERSION_FAILED"])
}

pub(super) fn parse(p: &Params, headers: &HeaderMap) -> Result<(SearchRequest, SearchOutput), Value> {
    if let Some((key, _)) = p.0.iter().find(|(key, _)| !PARAMETERS.contains(&key.as_str())) {
        return Err(
            json!({"message":format!("Unknown query parameter '{key}'.  Allowed parameters are: [{}]", PARAMETERS.join(", "))}),
        );
    }
    let number = |key| p.first(key).map(|val| val.parse::<i32>().map_err(|_| conversion_error(key, val))).transpose();
    let flag =
        |key, default| p.first(key).map_or(default, |s| ["1", "true", "yes"].iter().any(|v| v.eq_ignore_ascii_case(s)));
    let mut req = SearchRequest::new(p.first("q").unwrap_or_default(), Profile::Full);
    req.langs = languages(p.first("lang"), headers)?;
    req.limit = number("limit")?.map_or(PHOTON_DEFAULT_LIMIT, |n| n.clamp(1, req.policy().max_limit as i32) as usize);
    req.dedupe = flag("dedupe", true);

    let layers: Vec<_> = p.all("layer").collect();
    for &layer in &layers {
        let Some(&(layer, _, _)) = PHOTON_LAYERS.iter().find(|(l, _, _)| l.as_str() == layer) else {
            let names: Vec<_> = PHOTON_LAYERS.iter().map(|(l, _, _)| l.as_str()).collect();
            return Err(parameter_error(
                "layer",
                json!(layers),
                &[&format!("Unknown layer type. Available layers: [{}]", names.join(", "))],
            ));
        };
        req.photon_layers.insert(layer);
    }
    req.osm_tags = p
        .all("osm_tag")
        .map(|tag| parse_tag(tag).ok_or_else(|| conversion_error("osm_tag", tag)))
        .collect::<Result<_, _>>()?;

    let zoom = number("zoom")?;
    let scale = double(p, "location_bias_scale")?;
    let lat = coordinate(p, "lat", LATITUDE_MAX, p.first("lon").is_some(), "lon")?;
    let lon = coordinate(p, "lon", LONGITUDE_MAX, lat.is_some(), "lat")?;
    if let Some((lat, lon)) = lat.zip(lon) {
        let mut bias = Bias::at(lat, lon);
        if let Some(zoom) = zoom {
            bias.zoom = zoom.clamp(0, i32::from(BIAS_ZOOM_MAX)) as u8;
        }
        if let Some(scale) = scale {
            bias.scale = scale.clamp(0.0, BIAS_SCALE_MAX);
        }
        req.bias = Some(bias);
    }
    req.viewbox =
        p.first("bbox").map(|bbox| parse_box(bbox).ok_or_else(|| conversion_error("bbox", bbox))).transpose()?;
    req.countries = p
        .all("countrycode")
        .map(|s| match s.as_bytes() {
            [a, b] => [a.to_ascii_lowercase(), b.to_ascii_lowercase()],
            _ => [0, 0],
        })
        .collect();

    if req.q.trim().is_empty() {
        return Err(json!({"message":"q parameter is required when no include categories are specified"}));
    }
    Ok((req, SearchOutput::Photon { debug: flag("debug", false) }))
}

fn languages(input: Option<&str>, headers: &HeaderMap) -> Result<Vec<String>, Value> {
    match input {
        Some("default") => Ok(Vec::new()),
        Some(language) if PHOTON_LANGUAGES.contains(&language) => Ok(vec![language.to_owned()]),
        Some(language) => {
            let message = format!("Language is not supported. Supported are: default, {}", PHOTON_LANGUAGES.join(", "));
            Err(parameter_error("lang", json!(language), &[&message]))
        }
        None => {
            let langs =
                request_params::languages(&header_language(headers).to_ascii_lowercase(), LanguageInput::Header)
                    .expect("header language parsing is lenient");
            Ok(langs.into_iter().find(|l| PHOTON_LANGUAGES.contains(&l.as_str())).into_iter().collect())
        }
    }
}

fn double(p: &Params, key: &str) -> Result<Option<f64>, Value> {
    p.first(key)
        .map(|v| match v.trim().parse::<f64>() {
            Ok(n) if !n.is_nan() => Ok(n),
            _ => Err(conversion_error(key, v)),
        })
        .transpose()
}

fn coordinate(p: &Params, name: &str, max: f64, has_pair: bool, pair_name: &str) -> Result<Option<f64>, Value> {
    let Some(coord) = double(p, name)? else { return Ok(None) };
    let mut messages = Vec::new();
    let invalid = format!("Invalid value for '{name}' parameter.");
    let missing = format!("Missing parameter '{pair_name}'.");
    if !(-max..=max).contains(&coord) {
        messages.push(invalid.as_str());
    }
    if !has_pair {
        messages.push(missing.as_str());
    }
    if messages.is_empty() {
        Ok(Some(coord))
    } else {
        Err(parameter_error(name, json!(coord), &messages))
    }
}

fn parse_box(input: &str) -> Option<Viewbox> {
    let coords: Vec<_> =
        input.trim_end_matches(',').split(',').map(|s| s.trim().parse::<f64>()).collect::<Result<_, _>>().ok()?;
    let [lon1, lat1, lon2, lat2] = coords.try_into().ok()?;
    if !query_server::coords_in_range(lat1, lon1) || !query_server::coords_in_range(lat2, lon2) {
        return None;
    }
    Some(Viewbox::Bounded(sorted_box([lon1, lat1, lon2, lat2])))
}

fn parse_tag(input: &str) -> Option<OsmTagFilter> {
    let part = |s: &str| s.starts_with('!');
    let strip = |s: &str| s.strip_prefix('!').unwrap_or(s).to_string();
    let (key, value, exclude) = if let Some((key_text, value_text)) = input.split_once(':') {
        if value_text.contains(':') {
            return None;
        }
        let key = strip(key_text).trim().to_owned();
        let value = strip(value_text).trim().to_owned();
        if value.is_empty() {
            return None;
        }
        if !key.is_empty() && !part(key_text) && part(value_text) {
            return Some(OsmTagFilter::IncludeOtherValue { key, value });
        }
        ((!key.is_empty()).then_some(key), Some(value), part(key_text) || part(value_text))
    } else {
        let key = strip(input);
        if key.is_empty() {
            return None;
        }
        (Some(key), None, part(input))
    };
    Some(if exclude { OsmTagFilter::Exclude { key, value } } else { OsmTagFilter::Include { key, value } })
}

pub(super) fn feature(hit: &PlaceMatch<'_>) -> Value {
    let row = &hit.result;
    let tag = hit.photon_category();
    let layer = hit.photon_layer();
    let mut properties = json!({"osm_key":tag.class,"osm_value":tag.typ,"type":layer.as_str()});
    if !row.name.is_empty() {
        properties["name"] = json!(row.name);
    }
    if let Some(osm) = row.osm {
        properties["osm_type"] = json!(match osm.kind {
            OsmKind::Node => "N",
            OsmKind::Way => "W",
            OsmKind::Relation => "R",
        });
        properties["osm_id"] = json!(osm.id);
    }
    let address = &hit.full.address;
    for (key, names) in [
        ("housenumber", &["house_number"][..]),
        ("street", &["road"][..]),
        ("locality", &["locality", "neighbourhood", "hamlet", "isolated_dwelling"][..]),
        ("district", &["district", "borough", "suburb", "quarter", "city_district"][..]),
        ("city", &["city", "town", "village", "municipality"][..]),
        ("county", &["county"][..]),
        ("state", &["state", "province", "region"][..]),
        ("country", &["country"][..]),
        ("postcode", &["postcode"][..]),
    ] {
        if let Some(value) = names.iter().find_map(|name| {
            address[*name].as_str().filter(|s| !s.is_empty() && (*name != hit.full.address_type || *s != row.name))
        }) {
            properties[key] = json!(value);
        }
    }
    if let Some(number) = &row.housenumber {
        properties["housenumber"] = json!(number);
    }
    if let Some(cc) = address["country_code"].as_str().filter(|cc| !cc.is_empty()) {
        properties["countrycode"] = json!(cc.to_ascii_uppercase());
    }
    if let Some(bbox) = row.bbox.filter(|_| row.osm.is_none_or(|osm| osm.kind != OsmKind::Node)) {
        properties["extent"] = json!([bbox.min_lon, bbox.max_lat, bbox.max_lon, bbox.min_lat]);
    }
    let (lat, lon) = row.point;
    json!({"type":"Feature","geometry":{"type":"Point","coordinates":[lon,lat]},"properties":properties})
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::ACCEPT_LANGUAGE;

    #[test]
    fn explicit_language_precedes_the_first_supported_header_language() {
        for (input, header, expected) in [
            (Some("en"), "de", &["en"][..]),
            (Some("default"), "de", &[]),
            (None, "de-AT,en;q=0.5", &["de"]),
            (None, "es", &[]),
        ] {
            let headers = HeaderMap::from_iter([(ACCEPT_LANGUAGE, header.parse().unwrap())]);
            assert_eq!(languages(input, &headers).unwrap(), expected, "{input:?} / {header}");
        }
    }
}
