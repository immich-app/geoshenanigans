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
    pub state_district: Option<&'a str>,
    pub district: Option<&'a str>,
    pub country: Option<&'a str>,
    pub country_code: Option<&'a str>,
    pub landmark: Option<&'a str>,
    pub road: Option<&'a str>,
    pub postcode: Option<&'a str>,
    // The fields finer than a city, which lead display_name's places.
    pub borough: Option<&'a str>,
    pub suburb: Option<&'a str>,
    pub quarter: Option<&'a str>,
    pub city_district: Option<&'a str>,
    pub neighbourhood: Option<&'a str>,
    pub city_block: Option<&'a str>,
    pub locality: Option<&'a str>,
    pub isolated_dwelling: Option<&'a str>,
    pub farm: Option<&'a str>,
    pub square: Option<&'a str>,
}
impl<'a> Address<'a> {
    /// Immich's place line of an answer whose display_name is `display_name`: none without a
    /// country; else the finest city (city, town, village, hamlet, then municipality), the state
    /// (state, province, region, county, municipality, then city) and the country. Where the
    /// answer has none of the state keys, so that state falls back to the city key and repeats
    /// the line's city, the state is the next coarser part of display_name after the city's that
    /// is neither the city nor the country (nor the postcode before it), and none where there is
    /// no such part: 'Dongcheng District, Beijing, China', 'Shinjuku, Tokyo, Japan', and a
    /// city-state with nothing between its city and its country shows no state. A state key that
    /// merely has the city's name stays: 'New York, New York, United States'.
    pub fn shown(&self, display_name: Option<&'a str>) -> [Option<&'a str>; 3] {
        if self.country.is_none() {
            return [None; 3];
        }
        let city = self
            .city
            .or(self.town)
            .or(self.village)
            .or(self.hamlet)
            .or(self.municipality);
        let state = self
            .state
            .or(self.province)
            .or(self.region)
            .or(self.county)
            .or(self.municipality);
        // The fallback to the city key: the line's city too, as the city key leads the city's list.
        let state = match (state, self.city) {
            (None, Some(city)) => display_name.and_then(|d| self.coarser_than(city, d)),
            _ => state,
        };
        [city, state, self.country]
    }

    /// display_name's parts: its names joined by ", ", a name of the address that holds ", "
    /// whole ("Southern Region, Malawi"). Only asked where the answer has no state key.
    fn parts(&self, display_name: &'a str) -> Vec<&'a str> {
        let named = [
            self.landmark,
            self.road,
            self.city,
            self.town,
            self.village,
            self.hamlet,
            self.state_district,
            self.district,
            self.borough,
            self.suburb,
            self.quarter,
            self.city_district,
            self.neighbourhood,
            self.city_block,
            self.locality,
            self.isolated_dwelling,
            self.farm,
            self.square,
            self.country,
        ];
        let mut parts = Vec::new();
        let mut rest = display_name;
        while !rest.is_empty() {
            let whole = named
                .iter()
                .flatten()
                .filter(|name| name.contains(", ") && rest.starts_with(**name))
                .filter(|name| rest.len() == name.len() || rest[name.len()..].starts_with(", "))
                .map(|name| name.len())
                .max();
            let len = whole.unwrap_or_else(|| rest.find(", ").unwrap_or(rest.len()));
            parts.push(&rest[..len]);
            rest = rest[len..].strip_prefix(", ").unwrap_or(&rest[len..]);
        }
        parts
    }

    /// The first part of `display_name` after the city's that is neither the city nor the
    /// country, nor the postcode. The landmark, the road (with its house number) and the places
    /// finer than the city lead it, and a part repeating the one before it is left out, so the
    /// city's part may be the landmark's or a finer place's too, or come after a namesake of
    /// theirs: it is the city's last part before the first coarser one, else its first.
    fn coarser_than(&self, city: &str, display_name: &'a str) -> Option<&'a str> {
        let parts = self.parts(display_name);
        let finer = [
            self.landmark,
            self.town,
            self.village,
            self.hamlet,
            self.borough,
            self.suburb,
            self.quarter,
            self.city_district,
            self.neighbourhood,
            self.city_block,
            self.locality,
            self.isolated_dwelling,
            self.farm,
            self.square,
        ];
        // A landmark of the city's name comes first in display_name, so its row is not the city's; and
        // until the city's row is found an unrepresented finer row (a second suburb, say) is skipped,
        // not taken as the end of the finer places.
        let mut landmark_row = self.landmark == Some(city);
        let mut at = None;
        for (k, &part) in parts.iter().enumerate() {
            if part == city {
                if landmark_row {
                    landmark_row = false;
                    continue;
                }
                at = Some(k);
            } else if at.is_some() && !finer.contains(&Some(part)) && !self.road.is_some_and(|road| part.contains(road)) {
                break;
            }
        }
        let at = at.or_else(|| parts.iter().position(|&part| part == city))?;
        parts[at + 1..]
            .iter()
            .copied()
            .find(|&part| part != city && Some(part) != self.country && Some(part) != self.postcode)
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
    #[serde(borrow)]
    display_name: Option<&'a str>,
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
    let [city, state, mut country] = a.shown(answer.display_name);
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
