//! Unicode Damerau-Levenshtein distance for Photon fuzzy matches.
use std::collections::HashMap;

pub(crate) fn damerau_levenshtein(a: &str, b: &str) -> usize {
    if a == b {
        return 0;
    }
    let left: Vec<_> = a.chars().collect();
    let right: Vec<_> = b.chars().collect();
    let width = right.len() + 2;
    let sentinel = left.len() + right.len();
    let mut cells = vec![sentinel; (left.len() + 2) * width];
    for i in 0..=left.len() {
        cells[(i + 1) * width + 1] = i;
    }
    for j in 0..=right.len() {
        cells[width + j + 1] = j;
    }

    let mut previous_row = HashMap::new();
    for (row, &x) in left.iter().enumerate() {
        let i = row + 1;
        let mut last_match = 0;
        for (col, &y) in right.iter().enumerate() {
            let j = col + 1;
            let k = previous_row.get(&y).copied().unwrap_or(0);
            // Swap the two matching characters, deleting or inserting any intervening ones.
            let swap = cells[k * width + last_match] + (i - k - 1) + 1 + (j - last_match - 1);
            let change = cells[i * width + j] + usize::from(x != y);
            let insert = cells[(i + 1) * width + j] + 1;
            let delete = cells[i * width + j + 1] + 1;
            cells[(i + 1) * width + j + 1] = change.min(insert).min(delete).min(swap);
            if x == y {
                last_match = j;
            }
        }
        previous_row.insert(x, i);
    }
    *cells.last().unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edit_costs_count_characters_and_adjacent_swaps() {
        for (a, b, edits) in [
            ("sadegaon", "saedgaon", 1),
            ("sandgaon", "saedgaon", 1),
            ("éab", "éa", 1),
            ("éab", "aéb", 1),
            ("ca", "abc", 2),
            ("", "abc", 3),
            ("abc", "abc", 0),
        ] {
            assert_eq!(damerau_levenshtein(a, b), edits);
            assert_eq!(damerau_levenshtein(b, a), edits);
        }
    }
}
