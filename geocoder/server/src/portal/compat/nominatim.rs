use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use place_search::constants::{LATITUDE_MAX, LONGITUDE_MAX};
use place_search::profile::{MatchMode, Profile, SearchRequest, Viewbox};
use place_search::request_params::{self, LanguageInput};

use super::{header_language, nominatim_error, sorted_box, Params, SearchOutput};

pub(super) enum ParseError {
    Format,
    Parameter(&'static str),
}

impl IntoResponse for ParseError {
    fn into_response(self) -> Response {
        let status = StatusCode::BAD_REQUEST;
        match self {
            Self::Format => (status, "ERROR 400: Parameter 'format' must be one of: json, jsonv2").into_response(),
            Self::Parameter(message) => nominatim_error(status, message),
        }
    }
}

pub(super) fn parse(p: &Params, headers: &HeaderMap) -> Result<(SearchRequest, SearchOutput), ParseError> {
    let legacy = match p.last("format").unwrap_or("jsonv2") {
        "jsonv2" => false,
        "json" => true,
        _ => return Err(ParseError::Format),
    };
    let flag = |name, default| p.last(name).map_or(default, |v| v != "0");
    let output =
        SearchOutput::Nominatim { legacy, addressdetails: flag("addressdetails", false), debug: flag("debug", false) };
    let error = ParseError::Parameter;
    let mut req = SearchRequest::new(p.last("q").unwrap_or_default(), Profile::Full);
    req.mode = MatchMode::Nominatim;
    req.dedupe = flag("dedupe", true);
    if let Some(limit) = p.last("limit") {
        req.limit = limit
            .trim()
            .parse::<i64>()
            .map_err(|_| error("Parameter 'limit' must be a number."))?
            .clamp(1, req.policy().max_limit as i64) as usize;
    }
    if let Some(layer) = p.last("layer") {
        req.layers = request_params::layers(layer).map_err(|_| {
            error("Parameter 'layer' must be a comma-separated list of: address, poi, railway, natural, manmade")
        })?;
    }
    if p.last("q").is_none() || (!req.q.is_empty() && req.q.trim().is_empty()) {
        return Err(error("Nothing to search for."));
    }

    let language = p.last("accept-language").filter(|s| !s.is_empty()).unwrap_or_else(|| header_language(headers));
    req.langs = request_params::languages(language, LanguageInput::Header).expect("header language parsing is lenient");
    req.countries = p
        .last("countrycodes")
        .unwrap_or_default()
        .split(',')
        .filter_map(|s| match s.as_bytes() {
            [a, b] => Some([a.to_ascii_lowercase(), b.to_ascii_lowercase()]),
            _ => None,
        })
        .collect();
    if let Some(viewbox) =
        p.last("viewbox").filter(|s| !s.is_empty()).or_else(|| p.last("viewboxlbrt").filter(|s| !s.is_empty()))
    {
        req.viewbox = Some(parse_box(viewbox, flag("bounded", false)).map_err(error)?);
    }
    Ok((req, output))
}

fn parse_box(input: &str, bounded: bool) -> Result<Viewbox, &'static str> {
    let parts: Vec<_> = input.split(',').collect();
    let [west, north, east, south] = parts.as_slice() else {
        return Err("Bounding box parameter needs 4 coordinates.");
    };
    let coord = |s: &str, max: f64| {
        s.trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(|f| f.clamp(-max, max))
            .ok_or("Bounding box parameter needs to be numbers.")
    };
    let bbox = sorted_box([
        coord(west, LONGITUDE_MAX)?,
        coord(north, LATITUDE_MAX)?,
        coord(east, LONGITUDE_MAX)?,
        coord(south, LATITUDE_MAX)?,
    ]);
    if bbox.min_lat == bbox.max_lat || bbox.min_lon == bbox.max_lon {
        return Err("Bounding box with invalid parameters.");
    }
    Ok(if bounded { Viewbox::Bounded(bbox) } else { Viewbox::Preferred(bbox) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::header::ACCEPT_LANGUAGE;

    #[test]
    fn nonempty_language_parameter_precedes_the_header() {
        let headers = HeaderMap::from_iter([(ACCEPT_LANGUAGE, "de-AT,en;q=0.5".parse().unwrap())]);
        let header_languages = &["de-AT", "de", "en"][..];
        let cases = [(Some("fr"), &["fr"][..]), (None, header_languages), (Some(""), header_languages)];
        for (input, expected) in cases {
            let mut params = Params(vec![("q".into(), "Testville".into())]);
            if let Some(input) = input {
                params.0.push(("accept-language".into(), input.into()));
            }
            let Ok((request, _)) = parse(&params, &headers) else { panic!("invalid language request: {input:?}") };
            assert_eq!(request.langs, expected, "{input:?}");
        }
    }
}
