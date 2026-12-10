//! A place search result's admin fields, Immich's admin1name and admin2name and its country, from
//! the admin lookup at its point: one rule for the core index's answers (output.rs describe) and
//! the format 3 index's (query.rs Searcher::context_at). Reverse geocoding reads the same lookup
//! and fills its address from it on its own, so nothing here reaches its answers.
use crate::constants::POI_SEARCH_RANK;
use query_server::{polygon_field, AddressRow, RankedPoly};
use std::borrow::Cow;

/// The labels admin1name takes, the first that a polygon round the result has.
const STATE_LABELS: [&str; 2] = ["state", "province"];
/// The labels of the county level, which admin2name takes first.
const COUNTY_LABELS: [&str; 3] = ["county", "state_district", "district"];
/// The labels of the town round a result, which admin2name takes where no county-level area holds
/// it, as Photon shows its city: in a country of no county level in OSM (Brazil, the Philippines,
/// China's towns, Japan's quarters) it tells apart the same-named places of one state.
const TOWN_LABELS: [&str; 4] = ["municipality", "city", "town", "village"];
const COUNTRY_LABELS: [&str; 1] = ["country"];

/// A result as its admin fields see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Own {
    /// Its rank_address, else its rank_search.
    pub rank: u8,
    /// Whether it is an area (a boundary or a place area): the polygons at its point of its rank
    /// and finer are then itself and units inside it.
    pub area: bool,
}

impl Own {
    /// A POI's: of the finest rank, no area.
    pub const POI: Own = Own { rank: POI_SEARCH_RANK, area: false };
}

/// What the admin lookup at a result's point gives its fields: the address rows, finest first,
/// every polygon at the point, and how a polygon's name is shown.
pub struct AdminAt<'r, 'a, N> {
    pub rows: &'r [AddressRow<'a>],
    pub ranked: &'r [RankedPoly],
    pub name: N,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdminFields<'a> {
    pub admin1name: Cow<'a, str>,
    pub admin2name: Cow<'a, str>,
    pub country: Cow<'a, str>,
}

impl<'a, N: Fn(&RankedPoly) -> Cow<'a, str>> AdminAt<'_, 'a, N> {
    /// The fields of the result `own`, shown as `name`, at the point. An area's admin fields take
    /// only the polygons coarser than it, as its Nominatim address does; a place node is no
    /// polygon at its point, and a county of its rank holds it (a city node the builder promotes
    /// to 18 in a county it ranks 18). Where no county-level polygon fills admin2name, the town
    /// round the result does, one ranked above the result whatever the result is: a town-level
    /// polygon of its own rank is its own place (a town node's place area), never one it lies in.
    /// Nor is it a town of the result's name (a village the builder promotes to 18 in the
    /// same-named relation of 16 it does not link): the next label's town is. The country field
    /// names a country result's own country.
    pub fn fields(&self, own: Own, name: &str) -> AdminFields<'a> {
        let admin = own.area.then_some(own.rank);
        let county = self.field(&COUNTY_LABELS, admin, None);
        AdminFields {
            admin1name: self.field(&STATE_LABELS, admin, None),
            admin2name: if county.is_empty() { self.field(&TOWN_LABELS, Some(own.rank), Some(name)) } else { county },
            country: self.field(&COUNTRY_LABELS, None, None),
        }
    }

    /// The name of the first polygon labelled one of `labels`, in their order, ranked below
    /// `below` and not named `unlike` where given: an address row's, else that of any polygon at
    /// the point, as the address shows one polygon of a rank and another of the rank there has its
    /// label too.
    fn field(&self, labels: &[&str], below: Option<u8>, unlike: Option<&str>) -> Cow<'a, str> {
        let takes = |rank: u8| below.is_none_or(|b| rank < b);
        let named = |name: &Cow<'a, str>| unlike != Some(name.as_ref());
        labels
            .iter()
            .find_map(|l| {
                let rows = self.rows.iter().filter(|row| row.label == Some(*l) && takes(row.rank));
                let polygons = self.ranked.iter().filter(|p| takes(p.rank_address) && polygon_field(p) == Some(*l));
                rows.map(|row| row.name.clone()).chain(polygons.map(|p| (self.name)(p))).find(named)
            })
            .unwrap_or_default()
    }
}
