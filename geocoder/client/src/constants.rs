/// The publisher reserves this much space for patch remap spills during verification.
pub const DEFAULT_PATCH_SPILL_BYTES: u64 = 1 << 30;
pub const TRANSPORT_VERSION: u32 = 3;
pub const SHA256_HEX_LEN: usize = 64;
pub const STAMP: &str = ".generation.json";
pub const SEARCH_DIR: &str = "search";

/// Territory names used when a sovereign contains their administrative polygon.
pub const TERRITORIES: &[(&str, &str, &[&str])] = &[
    ("AI", "GB", &["Anguilla"]),
    ("AS", "US", &["American Samoa"]),
    ("AW", "NL", &["Aruba"]),
    ("AX", "FI", &["Åland", "Åland Islands"]),
    ("BL", "FR", &["Saint Barthélemy", "Saint-Barthélemy"]),
    ("BM", "GB", &["Bermuda", "The Bermudas or Somers Isles"]),
    ("CK", "NZ", &["Cook Is.", "Cook Islands"]),
    ("CW", "NL", &["Curaçao"]),
    (
        "FK",
        "GB",
        &[
            "Falkland Is.",
            "Falkland Islands",
            "Falkland Islands / Malvinas",
            "Islas Malvinas",
        ],
    ),
    (
        "FO",
        "DK",
        &[
            "Faeroe Is.",
            "Faeroe Islands",
            "Faroe Islands",
            "Føroyar Is. (Faeroe Is.)",
        ],
    ),
    ("GG", "GB", &["Bailiwick of Guernsey", "Guernsey"]),
    ("GI", "GB", &["Gibraltar"]),
    ("GL", "DK", &["Greenland"]),
    (
        "GS",
        "GB",
        &[
            "S. Geo. and the Is.",
            "South Georgia and the Islands",
            "South Georgia and the South Sandwich Islands",
        ],
    ),
    ("GU", "US", &["Guam", "Territory of Guam"]),
    (
        "HK",
        "CN",
        &[
            "Hong Kong",
            "Hong Kong S.A.R.",
            "Hong Kong SAR, China",
            "Hong Kong Special Administrative Region, PRC",
        ],
    ),
    (
        "HM",
        "AU",
        &[
            "Heard I. and McDonald Is.",
            "Heard I. and McDonald Islands",
            "Heard Island and McDonald Islands",
            "Territory of Heard Island and McDonald Islands",
        ],
    ),
    ("IM", "GB", &["Isle of Man"]),
    (
        "IO",
        "GB",
        &["Br. Indian Ocean Ter.", "British Indian Ocean Territory"],
    ),
    ("JE", "GB", &["Bailiwick of Jersey", "Jersey"]),
    ("KY", "GB", &["Cayman Is.", "Cayman Islands"]),
    (
        "MF",
        "FR",
        &[
            "Saint Martin",
            "Saint-Martin",
            "Saint-Martin (French part)",
            "St. Martin (French part)",
        ],
    ),
    (
        "MO",
        "CN",
        &[
            "Macao",
            "Macao S.A.R",
            "Macao SAR, China",
            "Macao Special Administrative Region, PRC",
            "Macau",
        ],
    ),
    (
        "MP",
        "US",
        &[
            "Commonwealth of the Northern Mariana Islands",
            "N. Mariana Is.",
            "Northern Mariana Islands",
        ],
    ),
    ("MS", "GB", &["Montserrat"]),
    ("NC", "FR", &["New Caledonia"]),
    (
        "NF",
        "AU",
        &["Norfolk Island", "Territory of Norfolk Island"],
    ),
    ("NU", "NZ", &["Niue"]),
    ("PF", "FR", &["Fr. Polynesia", "French Polynesia"]),
    ("PM", "FR", &["Saint Pierre and Miquelon"]),
    (
        "PN",
        "GB",
        &[
            "Pitcairn Is.",
            "Pitcairn Islands",
            "Pitcairn, Henderson, Ducie and Oeno Islands",
        ],
    ),
    ("PR", "US", &["Commonwealth of Puerto Rico", "Puerto Rico"]),
    ("SH", "GB", &["Saint Helena"]),
    (
        "SX",
        "NL",
        &[
            "Sint Maarten",
            "Sint Maarten (Dutch part)",
            "St. Maarten (Dutch part)",
        ],
    ),
    (
        "TC",
        "GB",
        &["Turks and Caicos Is.", "Turks and Caicos Islands"],
    ),
    (
        "TF",
        "FR",
        &[
            "Fr. S. Antarctic Lands",
            "Fr. S. and Antarctic Lands",
            "French Southern and Antarctic Lands",
            "Territory of the French Southern and Antarctic Lands",
        ],
    ),
    (
        "UM",
        "US",
        &[
            "U.S. Minor Outlying Is.",
            "United States Minor Outlying Islands",
        ],
    ),
    (
        "VG",
        "GB",
        &["British Virgin Is.", "British Virgin Islands"],
    ),
    (
        "VI",
        "US",
        &[
            "U.S. Virgin Is.",
            "United States Virgin Islands",
            "Virgin Islands (U.S.)",
            "Virgin Islands of the United States",
        ],
    ),
    (
        "WF",
        "FR",
        &[
            "Wallis and Futuna",
            "Wallis and Futuna Is.",
            "Wallis and Futuna Islands",
        ],
    ),
];
