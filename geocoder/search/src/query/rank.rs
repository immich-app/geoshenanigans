//! Result ordering and display-word costs, after Nominatim's search/geocoder.py.
use crate::{constants::*, profile::Bias, text::normalize::normalized};
use std::collections::HashMap;

pub(super) fn pre_cut(results: &mut Vec<crate::result::SearchResult>) {
    let best = results.iter().map(|r| r.ranking).fold(f64::INFINITY, f64::min);
    results.retain(|r| r.ranking < best + RESULT_WINDOW);
}

pub(super) fn biased_importance(importance: f64, point: (f64, f64), bias: Option<Bias>) -> f64 {
    let Some(b) = bias.filter(|b| b.zoom >= BIAS_MIN_ZOOM) else { return importance };
    let radius = BIAS_RADIUS_KM * BIAS_ZOOM_BASE.powi(i32::from(BIAS_ZOOM_MAX) - i32::from(b.zoom));
    let km = super::haversine_km((b.lat as f32, b.lon as f32), (point.0 as f32, point.1 as f32));
    let locality = if km < radius {
        1. - BIAS_RADIUS_LOSS * km / radius
    } else {
        let decay = BIAS_DECAY_MIN_KM.max(radius * f64::from(b.zoom - BIAS_DECAY_ZOOM_OFFSET));
        (1. - BIAS_RADIUS_LOSS) * 0.5f64.powf((km - radius) / decay)
    };
    importance * b.scale + locality * (1. - b.scale)
}

fn words(s: &str) -> impl Iterator<Item = &str> {
    s.split(['-', ',', ':', ' ']).filter(|s| !s.is_empty())
}

fn word_distance(q: &str, labels: &[&str]) -> usize {
    if labels.contains(&q) {
        return 0;
    }
    let n = q.chars().count();
    // quick_ratio counts the multiset intersection, including repeated characters.
    for label in labels {
        let mut counts = HashMap::new();
        for c in label.chars() {
            *counts.entry(c).or_insert(0usize) += 1;
        }
        let mut matches = 0;
        for c in q.chars() {
            if let Some(v) = counts.get_mut(&c).filter(|v| **v > 0) {
                *v -= 1;
                matches += 1;
            }
        }
        if 2. * matches as f64 >= DISPLAY_SIMILARITY_MIN * (n + label.chars().count()) as f64 {
            return 1;
        }
    }
    n
}

pub(super) fn display_penalty(
    q: &str,
    display: &str,
    cc: &str,
    country: bool,
    importance: f64,
    country_names: Option<&[String]>,
) -> f64 {
    if importance < 0. || display.is_empty() {
        return 0.;
    }
    let query = normalized(q);
    let query: Vec<_> = words(&query).collect();
    let chars = query.iter().map(|w| w.chars().count()).sum::<usize>();
    if chars == 0 {
        return 0.;
    }
    let label = normalized(&format!("{display} {cc}"));
    let labels = words(&label).collect::<Vec<_>>();
    if labels.is_empty() {
        return 0.;
    }
    let mut distance = query.iter().map(|q| word_distance(q, &labels)).sum::<usize>();
    let mut extra = 0.;
    if country {
        if let Some(names) = country_names {
            let key = query.join(" ");
            if cc != key && !names.iter().any(|n| normalized(n) == key) {
                extra = COUNTRY_LANGUAGE_WEIGHT * importance;
            }
        } else {
            distance *= 2;
        }
    }
    extra + DISPLAY_DISTANCE_WEIGHT * distance as f64 / chars as f64
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::Bias;

    #[test]
    fn reranking_counts_unicode_letters_and_compares_word_multisets() {
        assert_eq!(word_distance("aab", &["abb"]), 1);
        assert_eq!(word_distance("東京駅", &["大阪府"]), 3);
        assert_eq!(word_distance("abc", &["abc"]), 0);
        assert_eq!(word_distance("ab", &["accc"]), 2);
        assert_eq!(word_distance("abc", &["add"]), 3);
        assert_eq!(word_distance("aab", &["baa"]), 1);
    }

    #[test]
    fn location_bias_decays_on_both_sides_of_the_radius_and_turns_off_at_low_zoom() {
        let near = Bias { zoom: 18, scale: 0.4, ..Bias::at(0., 0.) };
        assert_eq!(biased_importance(0.2, (0., 0.), None), 0.2);
        let at = |longitude| biased_importance(0.2, (0., longitude), Some(near));
        assert!((at(0.) - 0.68).abs() < 1e-12);
        assert!(at(0.) > at(0.0001) && at(0.0001) > at(0.01) && at(0.01) > at(1.));
        assert_eq!(biased_importance(0.2, (0., 0.), Some(Bias { zoom: 4, ..near })), 0.2);
    }
}

#[cfg(test)]
mod display_tests {
    use super::*;

    #[test]
    fn country_names_and_codes_control_the_localized_country_penalty() {
        let names = vec!["Österreich".to_string(), "Austria".to_string()];
        for q in ["Austria", "at", "Österreich"] {
            assert_eq!(display_penalty(q, "Austria, Österreich", "at", true, 0.8, Some(&names)), 0.);
        }
        assert_eq!(
            display_penalty("Autriche", "Austria", "at", true, 0.8, Some(&names)),
            0.4 + DISPLAY_DISTANCE_WEIGHT / 8.
        );
        assert_eq!(display_penalty("Autriche", "Austria", "at", true, 0.8, None), 2. * DISPLAY_DISTANCE_WEIGHT / 8.);
        assert_eq!(display_penalty("Wrong", "Austria", "at", true, -0.01, None), 0.);
        assert_eq!(display_penalty("Wrong", "", "at", false, 0.3, None), 0.);
        assert_eq!(display_penalty("- ,", "Austria", "at", false, 0.3, None), 0.);
    }
}
