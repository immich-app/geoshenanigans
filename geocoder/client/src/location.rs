use serde::{Deserialize, Serialize};
use unicode_normalization::{char::is_combining_mark, UnicodeNormalization};

#[derive(Default, Deserialize)]
pub struct Address<'a> {
    pub city: Option<&'a str>,
    pub town: Option<&'a str>,
    pub village: Option<&'a str>,
    pub hamlet: Option<&'a str>,
    pub municipality: Option<&'a str>,
    pub state: Option<&'a str>,
    pub province: Option<&'a str>,
    pub region: Option<&'a str>,
    pub county: Option<&'a str>,
    pub country: Option<&'a str>,
    pub country_code: Option<&'a str>,
    pub landmark: Option<&'a str>,
}
impl<'a> Address<'a> {
    pub fn shown(&self) -> [Option<&'a str>; 3] {
        if self.country.is_none() {
            return [None; 3];
        }
        [
            self.city
                .or(self.town)
                .or(self.village)
                .or(self.hamlet)
                .or(self.municipality),
            self.state
                .or(self.province)
                .or(self.region)
                .or(self.county)
                .or(self.municipality)
                .or(self.city),
            self.country,
        ]
    }
}
#[derive(Deserialize)]
struct Feature<'a> {
    name: &'a str,
    #[serde(default)]
    landmark: bool,
}
#[derive(Deserialize)]
struct Answer<'a> {
    #[serde(default, borrow)]
    address: Address<'a>,
    #[serde(borrow)]
    water: Option<Feature<'a>>,
    #[serde(borrow)]
    island: Option<Feature<'a>>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Line<'a> {
    city: Option<&'a str>,
    state: Option<&'a str>,
    country: Option<&'a str>,
    country_code: Option<String>,
    landmark: Option<&'a str>,
    landmark_source: Option<&'static str>,
}
fn fold(name: &str) -> String {
    let plain: String = name
        .nfd()
        .filter(|c| !is_combining_mark(*c))
        .flat_map(char::to_lowercase)
        .collect();
    plain
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| if s == "saint" { "st" } else { s })
        .collect::<Vec<_>>()
        .join(" ")
}
pub fn immich_line(raw: &serde_json::Value) -> Result<Line<'_>, serde_json::Error> {
    let answer = Answer::deserialize(raw)?;
    let a = answer.address;
    let [city, state, mut country] = a.shown();
    let mut country_code = a.country_code.map(str::to_ascii_uppercase);
    if let Some(code) = &country_code {
        let territory = [a.state, a.region, a.province]
            .into_iter()
            .flatten()
            .find_map(|label| {
                let name = fold(label);
                crate::constants::TERRITORIES
                    .iter()
                    .find(|(_, sovereign, aliases)| {
                        *sovereign == code && aliases.iter().any(|alias| fold(alias) == name)
                    })
                    .map(|(territory, _, _)| (label, territory.to_string()))
            });
        if let Some((label, id)) = territory {
            country = Some(label);
            country_code = Some(id)
        }
    }
    let landmark = answer
        .water
        .filter(|w| w.landmark)
        .map(|w| (w.name, "water"))
        .or_else(|| a.landmark.map(|v| (v, "poi")))
        .or_else(|| {
            answer
                .island
                .filter(|i| i.landmark)
                .map(|i| (i.name, "island"))
        });
    let (landmark, landmark_source) = landmark.unzip();
    Ok(Line {
        city,
        state,
        country,
        country_code,
        landmark,
        landmark_source,
    })
}
