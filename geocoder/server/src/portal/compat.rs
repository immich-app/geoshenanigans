#[path = "compat/nominatim.rs"]
mod nominatim_params;
#[path = "compat/photon.rs"]
mod photon_params;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use place_search::index::entities::BBox;
use place_search::profile::SearchRequest;
use place_search::query::{exec::Answer, output};
use serde_json::{json, Value};

use super::{json, run_search, App};

struct Params(Vec<(String, String)>);

impl Params {
    fn first<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        self.all(name).next()
    }

    fn last<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        self.all(name).next_back()
    }

    fn all<'a>(&'a self, name: &'a str) -> impl DoubleEndedIterator<Item = &'a str> {
        self.0.iter().filter_map(move |(key, value)| (key == name).then_some(value.as_str()))
    }
}

pub(super) async fn nominatim(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(p): Query<Vec<(String, String)>>,
) -> Response {
    let p = Params(p);
    let (req, output) = match nominatim_params::parse(&p, &headers) {
        Ok(parsed) => parsed,
        Err(err) => return err.into_response(),
    };
    run_search(&app, peer, p.last("key"), p.last("dataset"), Ok((req, output))).await
}

pub(super) async fn photon(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(p): Query<Vec<(String, String)>>,
) -> Response {
    let p = Params(p);
    let (req, output) = match photon_params::parse(&p, &headers) {
        Ok(parsed) => parsed,
        Err(err) => return json(StatusCode::BAD_REQUEST, err.to_string()),
    };
    run_search(&app, peer, p.first("key"), p.first("dataset"), Ok((req, output))).await
}

fn header_language(headers: &HeaderMap) -> &str {
    headers.get("accept-language").and_then(|h| h.to_str().ok()).unwrap_or_default()
}

fn sorted_box([lon1, lat1, lon2, lat2]: [f64; 4]) -> BBox {
    BBox { min_lat: lat1.min(lat2), max_lat: lat1.max(lat2), min_lon: lon1.min(lon2), max_lon: lon1.max(lon2) }
}

fn nominatim_error(status: StatusCode, message: &str) -> Response {
    json(status, json!({"error":{"code":status.as_u16(),"message":message}}).to_string())
}

pub(super) enum SearchOutput {
    Native { debug: bool },
    Nominatim { legacy: bool, addressdetails: bool, debug: bool },
    Photon { debug: bool },
}

impl SearchOutput {
    pub(super) fn error(&self, status: StatusCode, message: &str) -> Response {
        let body = match self {
            Self::Native { .. } => return (status, message.to_owned()).into_response(),
            Self::Nominatim { .. } => return nominatim_error(status, message),
            Self::Photon { .. } => json!({"message":message}),
        };
        json(status, body.to_string())
    }

    pub(super) fn full_answer(&self, req: &SearchRequest, answer: &Answer<'_>, elapsed: Duration) -> String {
        let debug_line = || output::debug_line(req, answer, elapsed.as_secs_f64() * 1e6);
        match *self {
            Self::Native { debug: true } => debug_line(),
            Self::Native { debug: false } => {
                Value::Array(answer.results.iter().map(|r| r.to_json(req.profile)).collect())
            }
            Self::Nominatim { legacy, addressdetails, debug } => {
                let map_row = |row: &mut Value| {
                    let fields = row.as_object_mut().expect("search result object");
                    fields.remove("kind");
                    if legacy {
                        if let Some(category) = fields.remove("category") {
                            fields.insert("class".to_string(), category);
                        }
                    }
                    if !addressdetails {
                        fields.remove("address");
                    }
                };
                if debug {
                    let mut body = debug_line();
                    for row in body["results"].as_array_mut().expect("debug results array") {
                        map_row(row);
                    }
                    body
                } else {
                    Value::Array(
                        answer
                            .results
                            .iter()
                            .map(|r| {
                                let mut row = r.to_json(req.profile);
                                map_row(&mut row);
                                row
                            })
                            .collect(),
                    )
                }
            }
            Self::Photon { debug } => {
                let features: Vec<_> = answer.results.iter().map(photon_params::feature).collect();
                let mut body = json!({"type":"FeatureCollection","features":features});
                if debug {
                    body["properties"] = json!({"debug":debug_line()});
                }
                body
            }
        }
        .to_string()
    }
}
