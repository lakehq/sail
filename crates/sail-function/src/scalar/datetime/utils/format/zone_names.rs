// SPDX-License-Identifier: Apache-2.0

// Single canonical-ID bidirectional OpenJDK 17 (`Locale.US`) CLDR display-name and region-ID
// index shared by formatting (`'z'`, `'zzzz'`) and parsing (`'z'`, `'zzzz'`, `'VV'`).

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use arrow::datatypes::TimeUnit;
use chrono::{DateTime, TimeZone};
use chrono_tz::{OffsetComponents, TZ_VARIANTS, Tz};
use sail_common::datetime::calendar::{
    SECONDS_PER_DAY, civil_from_days_i128, days_from_civil, is_leap_year, iso_weekday_zero_monday,
    ticks_per_second,
};
use sail_common::datetime::timezone::SparkTimeZone;

use super::parsing::consume_ignore_case;
use super::pattern::ZoneStyle;

const UTC_1800_01_01_SECS: i64 = -5_364_662_400;
const UTC_2100_01_01_SECS: i64 = 4_102_444_800;
const EIRE_NEGATIVE_DST_START_SECS: i64 = -37_238_400;
const MOROCCO_NEGATIVE_DST_START_SECS: i64 = 1_540_692_000;
const NAMIBIA_NEGATIVE_DST_START_SECS: i64 = 637_977_600;
const REP_NON_LEAP_YEAR: [i64; 7] = [2091, 2097, 2098, 2099, 2094, 2095, 2090];
const REP_LEAP_YEAR: [i64; 7] = [2080, 2092, 2076, 2088, 2072, 2084, 2096];

/// OpenJDK 17 (`Locale.US`) CLDR `'z'` parse-target overrides where `ZoneTextPrinterParser`
/// resolves a short abbreviation to a different canonical zone than its formatting rule order.
const OPENJDK17_SHORT_PARSE_OVERRIDES: [(&str, &str); 8] = [
    ("acst", "America/Rio_Branco"),
    ("bst", "Pacific/Bougainville"),
    ("clst", "Antarctica/Palmer"),
    ("clt", "Antarctica/Palmer"),
    ("hadt", "Pacific/Honolulu"),
    ("hast", "Pacific/Honolulu"),
    ("idt", "Asia/Kolkata"),
    ("ist", "Africa/Abidjan"),
];

/// OpenJDK 17 (`Locale.US`) CLDR `'zzzz'` parse-target overrides for full display names.
const OPENJDK17_FULL_PARSE_OVERRIDES: [(&str, &str); 4] = [
    ("British Summer Time", "Africa/Abidjan"),
    ("Chile Summer Time", "Antarctica/Palmer"),
    ("Hawaii-Aleutian Daylight Time", "Pacific/Honolulu"),
    ("Irish Standard Time", "Africa/Abidjan"),
];

/// IANA backward aliases present in `chrono-tz` that OpenJDK 17 excludes from
/// `ZoneId.getAvailableZoneIds()` (rejected by `'VV'`).
const EXCLUDED_IANA_REGION_IDS: [&str; 6] = ["EST", "MST", "HST", "ROC", "GMT+0", "GMT-0"];

/// All 13 `SystemV/*` zones supported by OpenJDK 17 (`make/data/tzdata/systemv`).
const SYSTEMV_ZONES: [(&str, SparkTimeZone); 13] = [
    ("SystemV/AST4", SparkTimeZone::FixedOffset(-4 * 3_600)),
    ("SystemV/EST5", SparkTimeZone::FixedOffset(-5 * 3_600)),
    ("SystemV/CST6", SparkTimeZone::FixedOffset(-6 * 3_600)),
    ("SystemV/MST7", SparkTimeZone::FixedOffset(-7 * 3_600)),
    ("SystemV/PST8", SparkTimeZone::FixedOffset(-8 * 3_600)),
    ("SystemV/YST9", SparkTimeZone::FixedOffset(-9 * 3_600)),
    ("SystemV/HST10", SparkTimeZone::FixedOffset(-10 * 3_600)),
    ("SystemV/AST4ADT", SparkTimeZone::SystemV(-4 * 3_600)),
    ("SystemV/EST5EDT", SparkTimeZone::SystemV(-5 * 3_600)),
    ("SystemV/CST6CDT", SparkTimeZone::SystemV(-6 * 3_600)),
    ("SystemV/MST7MDT", SparkTimeZone::SystemV(-7 * 3_600)),
    ("SystemV/PST8PDT", SparkTimeZone::SystemV(-8 * 3_600)),
    ("SystemV/YST9YDT", SparkTimeZone::SystemV(-9 * 3_600)),
];

/// Ordered canonical-ID CLDR rules covering all 603 OpenJDK 17 `Locale.US` zones.
/// Format: `canonical_id|std_short|std_full|dst_short|dst_full|dst_offset_secs|zone_ids...`.
/// Earlier rules take precedence when parsing ambiguous short abbreviations (`'z'`) or full names
/// (`'zzzz'`). Parsed once into [`ZoneIndex`] via `OnceLock`.
const ZONE_RULES_DATA: &str = "\
UTC|UTC|Coordinated Universal Time||||Etc/UCT Etc/UTC Etc/Universal Etc/Zulu UCT UTC Universal Zulu
UTC|GMT|Greenwich Mean Time||||Africa/Abidjan Africa/Accra Africa/Bamako Africa/Banjul Africa/Bissau Africa/Conakry Africa/Dakar Africa/Freetown Africa/Lome Africa/Monrovia Africa/Nouakchott Africa/Ouagadougou Africa/Sao_Tome Africa/Timbuktu America/Danmarkshavn Atlantic/Reykjavik Atlantic/St_Helena Etc/GMT Etc/GMT+0 Etc/GMT-0 Etc/GMT0 Etc/Greenwich GMT GMT0 Greenwich Iceland
America/Los_Angeles|PST|Pacific Standard Time|PDT|Pacific Daylight Time|-25200|America/Ensenada America/Los_Angeles America/Tijuana America/Vancouver Canada/Pacific Mexico/BajaNorte PST8PDT SystemV/PST8PDT US/Pacific
America/New_York|EST|Eastern Standard Time|EDT|Eastern Daylight Time|-14400|America/Atikokan America/Cancun America/Cayman America/Coral_Harbour America/Detroit America/Fort_Wayne America/Grand_Turk America/Indiana/Indianapolis America/Indiana/Marengo America/Indiana/Petersburg America/Indiana/Vevay America/Indiana/Vincennes America/Indiana/Winamac America/Indianapolis America/Iqaluit America/Jamaica America/Kentucky/Louisville America/Kentucky/Monticello America/Louisville America/Montreal America/Nassau America/New_York America/Nipigon America/Panama America/Pangnirtung America/Port-au-Prince America/Thunder_Bay America/Toronto Canada/Eastern EST5EDT Jamaica SystemV/EST5 SystemV/EST5EDT US/East-Indiana US/Eastern US/Michigan
America/Chicago|CST|Central Standard Time|CDT|Central Daylight Time|-18000|America/Bahia_Banderas America/Belize America/Chicago America/Chihuahua America/Costa_Rica America/El_Salvador America/Guatemala America/Indiana/Knox America/Indiana/Tell_City America/Knox_IN America/Managua America/Matamoros America/Menominee America/Merida America/Mexico_City America/Monterrey America/North_Dakota/Beulah America/North_Dakota/Center America/North_Dakota/New_Salem America/Ojinaga America/Rainy_River America/Rankin_Inlet America/Regina America/Resolute America/Swift_Current America/Tegucigalpa America/Winnipeg CST6CDT Canada/Central Canada/Saskatchewan Mexico/General SystemV/CST6 SystemV/CST6CDT US/Central US/Indiana-Starke
America/Denver|MST|Mountain Standard Time|MDT|Mountain Daylight Time|-21600|America/Boise America/Cambridge_Bay America/Ciudad_Juarez America/Creston America/Dawson America/Dawson_Creek America/Denver America/Edmonton America/Fort_Nelson America/Inuvik America/Phoenix America/Shiprock America/Whitehorse America/Yellowknife Canada/Mountain Canada/Yukon MST7MDT Navajo SystemV/MST7 SystemV/MST7MDT US/Arizona US/Mountain
America/Halifax|AST|Atlantic Standard Time|ADT|Atlantic Daylight Time|-10800|America/Anguilla America/Antigua America/Aruba America/Barbados America/Blanc-Sablon America/Curacao America/Dominica America/Glace_Bay America/Goose_Bay America/Grenada America/Guadeloupe America/Halifax America/Kralendijk America/Lower_Princes America/Marigot America/Martinique America/Moncton America/Montserrat America/Port_of_Spain America/Puerto_Rico America/Santo_Domingo America/St_Barthelemy America/St_Kitts America/St_Lucia America/St_Thomas America/St_Vincent America/Thule America/Tortola America/Virgin Atlantic/Bermuda Canada/Atlantic SystemV/AST4 SystemV/AST4ADT
America/Anchorage|AKST|Alaska Standard Time|AKDT|Alaska Daylight Time|-28800|America/Anchorage America/Juneau America/Metlakatla America/Nome America/Sitka America/Yakutat SystemV/YST9YDT US/Alaska
America/St_Johns|NST|Newfoundland Standard Time|NDT|Newfoundland Daylight Time|-9000|America/St_Johns Canada/Newfoundland
Pacific/Honolulu|HST|Hawaii-Aleutian Standard Time||||Pacific/Honolulu SystemV/HST10 US/Hawaii
America/Adak|HAST|Hawaii-Aleutian Standard Time|HADT|Hawaii-Aleutian Daylight Time|-32400|America/Adak America/Atka Pacific/Johnston US/Aleutian
Europe/London|GMT|Greenwich Mean Time|BST|British Summer Time|3600|Europe/Belfast Europe/Guernsey Europe/Isle_of_Man Europe/Jersey Europe/London GB GB-Eire
Europe/Paris|CET|Central European Standard Time|CEST|Central European Summer Time|7200|Africa/Algiers Africa/Ceuta Africa/Tunis Arctic/Longyearbyen Atlantic/Jan_Mayen Europe/Amsterdam Europe/Andorra Europe/Belgrade Europe/Berlin Europe/Bratislava Europe/Brussels Europe/Budapest Europe/Busingen Europe/Copenhagen Europe/Gibraltar Europe/Ljubljana Europe/Luxembourg Europe/Madrid Europe/Malta Europe/Monaco Europe/Oslo Europe/Paris Europe/Podgorica Europe/Prague Europe/Rome Europe/San_Marino Europe/Sarajevo Europe/Skopje Europe/Stockholm Europe/Tirane Europe/Vaduz Europe/Vatican Europe/Vienna Europe/Warsaw Europe/Zagreb Europe/Zurich Poland
Europe/Bucharest|EET|Eastern European Standard Time|EEST|Eastern European Summer Time|10800|Africa/Cairo Africa/Tripoli Asia/Beirut Asia/Gaza Asia/Hebron Asia/Nicosia Egypt Europe/Athens Europe/Bucharest Europe/Chisinau Europe/Helsinki Europe/Kaliningrad Europe/Kiev Europe/Kyiv Europe/Mariehamn Europe/Nicosia Europe/Riga Europe/Sofia Europe/Tallinn Europe/Tiraspol Europe/Uzhgorod Europe/Vilnius Europe/Zaporozhye Libya
Europe/Lisbon|WET|Western European Standard Time|WEST|Western European Summer Time|3600|Atlantic/Canary Atlantic/Faeroe Atlantic/Faroe Atlantic/Madeira Europe/Lisbon Portugal
Asia/Kolkata|IST|India Standard Time||||Asia/Calcutta Asia/Colombo Asia/Kolkata
Asia/Jerusalem|IST|Israel Standard Time|IDT|Israel Daylight Time|10800|Asia/Jerusalem Asia/Tel_Aviv Israel
Europe/Dublin|GMT|Greenwich Mean Time|IST|Irish Standard Time|3600|Eire Europe/Dublin
Europe/Moscow|MSK|Moscow Standard Time||||Europe/Kirov Europe/Minsk Europe/Moscow Europe/Simferopol W-SU
Australia/Sydney|AEST|Australian Eastern Standard Time|AEDT|Australian Eastern Daylight Time|39600|Antarctica/Macquarie Australia/ACT Australia/Brisbane Australia/Canberra Australia/Currie Australia/Hobart Australia/Lindeman Australia/Melbourne Australia/NSW Australia/Queensland Australia/Sydney Australia/Tasmania Australia/Victoria
Australia/Adelaide|ACST|Australian Central Standard Time|ACDT|Australian Central Daylight Time|37800|Australia/Adelaide Australia/Broken_Hill Australia/Darwin Australia/North Australia/South Australia/Yancowinna
Australia/Perth|AWST|Australian Western Standard Time|AWDT|Australian Western Daylight Time|32400|Australia/Perth Australia/West
Pacific/Auckland|NZST|New Zealand Standard Time|NZDT|New Zealand Daylight Time|46800|Antarctica/McMurdo Antarctica/South_Pole NZ Pacific/Auckland
America/Manaus|AMT|Amazon Standard Time|AMST|Amazon Summer Time|-10800|America/Boa_Vista America/Campo_Grande America/Cuiaba America/Manaus America/Porto_Velho Brazil/West
Atlantic/South_Georgia|GST|South Georgia Time||||Atlantic/South_Georgia
America/Santiago|CLT|Chile Standard Time|CLST|Chile Summer Time|-10800|America/Santiago Chile/Continental
Africa/Lagos|WAT|West Africa Standard Time||||Africa/Bangui Africa/Brazzaville Africa/Douala Africa/Kinshasa Africa/Lagos Africa/Libreville Africa/Luanda Africa/Malabo Africa/Ndjamena Africa/Niamey Africa/Porto-Novo
Asia/Almaty|ALMT|East Kazakhstan Time||||Asia/Almaty
Asia/Aqtobe|AQTT|West Kazakhstan Time||||Asia/Aqtau Asia/Aqtobe
Asia/Ulaanbaatar|ULAT|Ulaanbaatar Standard Time||||Asia/Ulaanbaatar Asia/Ulan_Bator
Pacific/Gambier|GAMT|Gambier Time||||Pacific/Gambier
America/Rio_Branco|ACT|Acre Standard Time||||America/Eirunepe America/Porto_Acre America/Rio_Branco Brazil/Acre
Australia/Eucla|ACWST|Australian Central Western Standard Time||||Australia/Eucla
Asia/Kabul|AFT|Afghanistan Time||||Asia/Kabul
SystemV/YST9|AKST|Gambier Time||||SystemV/YST9
Asia/Yerevan|AMT|Armenia Standard Time|AMST|Armenia Summer Time|18000|Asia/Yerevan
Asia/Anadyr|ANAT|Anadyr Standard Time||||Asia/Anadyr
America/Argentina/Buenos_Aires|ART|Argentina Standard Time|ARST|Argentina Summer Time|-7200|America/Argentina/Buenos_Aires America/Argentina/Catamarca America/Argentina/ComodRivadavia America/Argentina/Cordoba America/Argentina/Jujuy America/Argentina/La_Rioja America/Argentina/Mendoza America/Argentina/Rio_Gallegos America/Argentina/Salta America/Argentina/San_Juan America/Argentina/San_Luis America/Argentina/Tucuman America/Argentina/Ushuaia America/Buenos_Aires America/Catamarca America/Cordoba America/Jujuy America/Mendoza America/Rosario
Asia/Riyadh|AST|Arabian Standard Time||||Asia/Aden Asia/Baghdad Asia/Bahrain Asia/Kuwait Asia/Qatar Asia/Riyadh
Antarctica/Casey|AWST|Casey Time||||Antarctica/Casey
Atlantic/Azores|AZOT|Azores Standard Time|AZOST|Azores Summer Time|0|Atlantic/Azores
Asia/Baku|AZT|Azerbaijan Standard Time||||Asia/Baku
Asia/Dhaka|BDT|Bangladesh Standard Time|BDST|Bangladesh Summer Time|25200|Asia/Dacca Asia/Dhaka
Asia/Brunei|BNT|Brunei Darussalam Time||||Asia/Brunei
America/La_Paz|BOT|Bolivia Time||||America/La_Paz
America/Sao_Paulo|BRT|Brasilia Standard Time|BRST|Brasilia Summer Time|-7200|America/Araguaina America/Bahia America/Belem America/Fortaleza America/Maceio America/Recife America/Santarem America/Sao_Paulo Brazil/East
Pacific/Bougainville|BST|Bougainville Standard Time||||Pacific/Bougainville
Asia/Thimphu|BTT|Bhutan Time||||Asia/Thimbu Asia/Thimphu
Africa/Harare|CAT|Central Africa Time||||Africa/Blantyre Africa/Bujumbura Africa/Gaborone Africa/Harare Africa/Juba Africa/Khartoum Africa/Kigali Africa/Lubumbashi Africa/Lusaka Africa/Maputo
Africa/Windhoek|CAT|Central Africa Time|WAT|Western African Time|7200|Africa/Windhoek
Indian/Cocos|CCT|Cocos Islands Time||||Indian/Cocos
CET|CET|Central European Time|CEST|Central European Summer Time|7200|CET
Pacific/Chatham|CHAST|Chatham Standard Time|CHADT|Chatham Daylight Time|49500|NZ-CHAT Pacific/Chatham
Asia/Choibalsan|CHOT|Ulaanbaatar Standard Time||||Asia/Choibalsan
Pacific/Chuuk|CHUT|Chuuk Time||||Pacific/Chuuk Pacific/Truk Pacific/Yap
Pacific/Rarotonga|CKT|Cook Islands Standard Time||||Pacific/Rarotonga
Antarctica/Palmer|CLT|Chile Time||||Antarctica/Palmer
America/Bogota|COT|Colombia Standard Time||||America/Bogota
Asia/Shanghai|CST|China Standard Time||||Asia/Chongqing Asia/Chungking Asia/Harbin Asia/Macao Asia/Macau Asia/Shanghai PRC
America/Havana|CST|Cuba Standard Time|CDT|Cuba Daylight Time|-14400|America/Havana Cuba
Asia/Taipei|CST|Taipei Standard Time||||Asia/Taipei
Atlantic/Cape_Verde|CVT|Cape Verde Standard Time||||Atlantic/Cape_Verde
Indian/Christmas|CXT|Christmas Island Time||||Indian/Christmas
Pacific/Guam|ChST|Chamorro Standard Time||||Pacific/Guam Pacific/Saipan
Antarctica/Davis|DAVT|Davis Time||||Antarctica/Davis
Antarctica/DumontDUrville|DDUT|Dumont-d’Urville Time||||Antarctica/DumontDUrville
Pacific/Easter|EAST|Easter Island Standard Time|EASST|Easter Island Summer Time|-18000|Chile/EasterIsland Pacific/Easter
Africa/Nairobi|EAT|East Africa Time||||Africa/Addis_Ababa Africa/Asmara Africa/Asmera Africa/Dar_es_Salaam Africa/Djibouti Africa/Kampala Africa/Mogadishu Africa/Nairobi Indian/Antananarivo Indian/Comoro Indian/Mayotte
America/Guayaquil|ECT|Ecuador Time||||America/Guayaquil
Asia/Amman|EET|Eastern European Standard Time||||Asia/Amman Asia/Damascus
EET|EET|Eastern European Time|EEST|Eastern European Summer Time|10800|Asia/Famagusta EET
America/Scoresbysund|EGT|East Greenland Standard Time|EGST|East Greenland Summer Time|-3600|America/Scoresbysund
Pacific/Fiji|FJT|Fiji Standard Time|FJST|Fiji Summer Time|46800|Pacific/Fiji
Atlantic/Stanley|FKT|Falkland Islands Standard Time||||Atlantic/Stanley
America/Noronha|FNT|Fernando de Noronha Standard Time||||America/Noronha Brazil/DeNoronha
Pacific/Galapagos|GALT|Galapagos Time||||Pacific/Galapagos
Asia/Tbilisi|GET|Georgia Standard Time||||Asia/Tbilisi
America/Cayenne|GFT|French Guiana Time||||America/Cayenne
Pacific/Tarawa|GILT|Gilbert Islands Time||||Pacific/Tarawa
Antarctica/Troll|GMT|Greenwich Mean Time|CEST|Central European Summer Time|7200|Antarctica/Troll
Europe/Astrakhan|GMT+04:00|Astrakhan Standard Time||||Europe/Astrakhan
Europe/Saratov|GMT+04:00|Saratov Standard Time||||Europe/Saratov
Europe/Ulyanovsk|GMT+04:00|Ulyanovsk Standard Time||||Europe/Ulyanovsk
Asia/Atyrau|GMT+05:00|West Kazakhstan Time||||Asia/Atyrau
Asia/Barnaul|GMT+07:00|Barnaul Standard Time||||Asia/Barnaul
Asia/Tomsk|GMT+07:00|Tomsk Standard Time||||Asia/Tomsk
Pacific/Kanton|GMT+13:00|Kanton Standard Time||||Pacific/Kanton
America/Punta_Arenas|GMT-03:00|Punta Arenas Standard Time||||America/Punta_Arenas
Asia/Dubai|GST|Gulf Standard Time||||Asia/Dubai Asia/Muscat
America/Guyana|GYT|Guyana Time||||America/Guyana
Asia/Hong_Kong|HKT|Hong Kong Standard Time||||Asia/Hong_Kong Hongkong
Asia/Hovd|HOVT|Hovd Standard Time||||Asia/Hovd
Asia/Bangkok|ICT|Indochina Time||||Asia/Bangkok Asia/Ho_Chi_Minh Asia/Phnom_Penh Asia/Saigon Asia/Vientiane
Indian/Chagos|IOT|Indian Ocean Time||||Indian/Chagos
Asia/Irkutsk|IRKT|Irkutsk Standard Time||||Asia/Irkutsk
Asia/Tehran|IRST|Iran Standard Time|IRDT|Iran Daylight Time|16200|Asia/Tehran Iran
Asia/Tokyo|JST|Japan Standard Time||||Asia/Tokyo Japan
Asia/Bishkek|KGT|Kyrgyzstan Time||||Asia/Bishkek
Pacific/Kosrae|KOST|Kosrae Time||||Pacific/Kosrae
Asia/Krasnoyarsk|KRAT|Krasnoyarsk Standard Time||||Asia/Krasnoyarsk Asia/Novokuznetsk
Asia/Seoul|KST|Korean Standard Time||||Asia/Pyongyang Asia/Seoul ROK
Australia/Lord_Howe|LHST|Lord Howe Standard Time|LHDT|Lord Howe Daylight Time|39600|Australia/LHI Australia/Lord_Howe
Pacific/Kiritimati|LINT|Line Islands Time||||Pacific/Kiritimati
Asia/Magadan|MAGT|Magadan Standard Time||||Asia/Magadan
Pacific/Marquesas|MART|Marquesas Time||||Pacific/Marquesas
Antarctica/Mawson|MAWT|Mawson Time||||Antarctica/Mawson
MET|MET|Middle Europe Time|MEST|Middle Europe Summer Time|7200|MET
Pacific/Majuro|MHT|Marshall Islands Time||||Kwajalein Pacific/Kwajalein Pacific/Majuro
Asia/Yangon|MMT|Myanmar Time||||Asia/Rangoon Asia/Yangon
Europe/Volgograd|MSK|Volgograd Standard Time||||Europe/Volgograd
America/Mazatlan|MST|Mexican Pacific Standard Time||||America/Hermosillo America/Mazatlan Mexico/BajaSur
Indian/Mauritius|MUT|Mauritius Standard Time||||Indian/Mauritius
Indian/Maldives|MVT|Maldives Time||||Indian/Maldives
Asia/Kuala_Lumpur|MYT|Malaysia Time||||Asia/Kuala_Lumpur Asia/Kuching
Pacific/Noumea|NCT|New Caledonia Standard Time||||Pacific/Noumea
Pacific/Norfolk|NFT|Norfolk Island Standard Time|NFST|Norfolk Island Daylight Time|43200|Pacific/Norfolk
Asia/Novosibirsk|NOVT|Novosibirsk Standard Time||||Asia/Novosibirsk
Asia/Kathmandu|NPT|Nepal Time||||Asia/Kathmandu Asia/Katmandu
Pacific/Nauru|NRT|Nauru Time||||Pacific/Nauru
Pacific/Niue|NUT|Niue Time||||Pacific/Niue
Asia/Omsk|OMST|Omsk Standard Time||||Asia/Omsk
Asia/Oral|ORAT|West Kazakhstan Time||||Asia/Oral
America/Lima|PET|Peru Standard Time||||America/Lima
Asia/Kamchatka|PETT|Petropavlovsk-Kamchatski Standard Time||||Asia/Kamchatka
Pacific/Port_Moresby|PGT|Papua New Guinea Time||||Pacific/Port_Moresby
Pacific/Enderbury|PHOT|Phoenix Islands Time||||Pacific/Enderbury
Asia/Karachi|PKT|Pakistan Standard Time||||Asia/Karachi
America/Miquelon|PMST|St. Pierre & Miquelon Standard Time|PMDT|St. Pierre & Miquelon Daylight Time|-7200|America/Miquelon
Pacific/Pohnpei|PONT|Ponape Time||||Pacific/Pohnpei Pacific/Ponape
America/Santa_Isabel|PST|Northwest Mexico Standard Time|PDT|Northwest Mexico Daylight Time|-25200|America/Santa_Isabel
Asia/Manila|PST|Philippine Standard Time||||Asia/Manila
Pacific/Pitcairn|PST|Pitcairn Time||||Pacific/Pitcairn SystemV/PST8
Pacific/Palau|PWT|Palau Time||||Pacific/Palau
America/Asuncion|PYT|Paraguay Standard Time|PYST|Paraguay Summer Time|-10800|America/Asuncion
Asia/Qostanay|QOST|East Kazakhstan Time||||Asia/Qostanay
Asia/Qyzylorda|QYZT|West Kazakhstan Time||||Asia/Qyzylorda
Indian/Reunion|RET|Réunion Time||||Indian/Reunion
Antarctica/Rothera|ROTT|Rothera Time||||Antarctica/Rothera
Asia/Sakhalin|SAKT|Sakhalin Standard Time||||Asia/Sakhalin
Europe/Samara|SAMT|Samara Standard Time||||Europe/Samara
Africa/Johannesburg|SAST|South Africa Standard Time||||Africa/Johannesburg Africa/Maseru Africa/Mbabane
Pacific/Guadalcanal|SBT|Solomon Islands Time||||Pacific/Guadalcanal
Indian/Mahe|SCT|Seychelles Time||||Indian/Mahe
Asia/Singapore|SGT|Singapore Standard Time||||Asia/Singapore Singapore
Asia/Srednekolymsk|SRET|Srednekolymsk Time||||Asia/Srednekolymsk
America/Paramaribo|SRT|Suriname Time||||America/Paramaribo
Pacific/Pago_Pago|SST|Samoa Standard Time||||Pacific/Midway Pacific/Pago_Pago Pacific/Samoa US/Samoa
Antarctica/Syowa|SYOT|Syowa Time||||Antarctica/Syowa
Pacific/Tahiti|TAHT|Tahiti Time||||Pacific/Tahiti
Indian/Kerguelen|TFT|French Southern & Antarctic Time||||Indian/Kerguelen
Asia/Dushanbe|TJT|Tajikistan Time||||Asia/Dushanbe
Pacific/Fakaofo|TKT|Tokelau Time||||Pacific/Fakaofo
Asia/Dili|TLT|East Timor Time||||Asia/Dili
Asia/Ashgabat|TMT|Turkmenistan Standard Time||||Asia/Ashgabat Asia/Ashkhabad
Pacific/Tongatapu|TOT|Tonga Standard Time||||Pacific/Tongatapu
Europe/Istanbul|TRT|Turkey Time||||Asia/Istanbul Europe/Istanbul Turkey
Pacific/Funafuti|TVT|Tuvalu Time||||Pacific/Funafuti
America/Montevideo|UYT|Uruguay Standard Time|UYST|Uruguay Summer Time|-7200|America/Montevideo
Asia/Tashkent|UZT|Uzbekistan Standard Time||||Asia/Samarkand Asia/Tashkent
America/Caracas|VET|Venezuela Time||||America/Caracas
Asia/Vladivostok|VLAT|Vladivostok Standard Time||||Asia/Ust-Nera Asia/Vladivostok
Antarctica/Vostok|VOST|Vostok Time||||Antarctica/Vostok
Pacific/Efate|VUT|Vanuatu Standard Time||||Pacific/Efate
Pacific/Wake|WAKT|Wake Island Time||||Pacific/Wake
WET|WET|Western European Time|WEST|Western European Summer Time|3600|Africa/Casablanca Africa/El_Aaiun WET
Pacific/Wallis|WFT|Wallis & Futuna Time||||Pacific/Wallis
America/Nuuk|WGT|West Greenland Standard Time|WGST|West Greenland Summer Time|-3600|America/Godthab America/Nuuk
Asia/Jakarta|WIB|Western Indonesia Time||||Asia/Jakarta Asia/Pontianak
Asia/Jayapura|WIT|Eastern Indonesia Time||||Asia/Jayapura
Asia/Makassar|WITA|Central Indonesia Time||||Asia/Makassar Asia/Ujung_Pandang
Pacific/Apia|WSST|Apia Standard Time|WSDT|Apia Daylight Time|50400|Pacific/Apia
Asia/Urumqi|XJT|Xinjiang Standard Time||||Asia/Kashgar Asia/Urumqi
Asia/Yakutsk|YAKT|Yakutsk Standard Time||||Asia/Chita Asia/Khandyga Asia/Yakutsk
Asia/Yekaterinburg|YEKT|Yekaterinburg Standard Time||||Asia/Yekaterinburg
";

struct ZoneRule {
    std_short: &'static str,
    std_full: &'static str,
    dst: Option<(&'static str, &'static str, i32)>,
}

struct ZoneIndex {
    rules: Vec<ZoneRule>,
    by_zone: HashMap<&'static str, usize>,
    by_short: HashMap<String, SparkTimeZone>,
    full_by_first: [Vec<(&'static str, SparkTimeZone)>; 26],
    by_region_lower: HashMap<String, SparkTimeZone>,
}

fn zone_index() -> &'static ZoneIndex {
    static INDEX: OnceLock<ZoneIndex> = OnceLock::new();
    INDEX.get_or_init(build_zone_index)
}

fn is_text_name(s: &str) -> bool {
    !s.is_empty() && !s.starts_with("GMT+") && !s.starts_with("GMT-")
}

fn build_zone_index() -> ZoneIndex {
    let mut rules = Vec::with_capacity(180);
    let mut by_zone = HashMap::with_capacity(640);
    let mut by_short = HashMap::with_capacity(220);
    let mut full_seen: HashSet<&'static str> = HashSet::with_capacity(220);
    let mut full_by_first: [Vec<(&'static str, SparkTimeZone)>; 26] =
        std::array::from_fn(|_| Vec::new());

    for zero in ["utc", "uct", "gmt", "ut", "z"] {
        by_short.insert(zero.to_string(), SparkTimeZone::FixedOffset(0));
    }
    for (abbr, canon_id) in OPENJDK17_SHORT_PARSE_OVERRIDES {
        if let Ok(tz) = SparkTimeZone::parse(canon_id) {
            by_short.insert(abbr.to_string(), tz);
        }
    }

    let mut add_full = |name: &'static str, tz: SparkTimeZone| {
        if is_text_name(name)
            && let Some(first) = name.as_bytes().first().map(u8::to_ascii_lowercase)
            && first.is_ascii_lowercase()
            && full_seen.insert(name)
            && let Some(bucket) = full_by_first.get_mut(usize::from(first - b'a'))
        {
            bucket.push((name, tz));
        }
    };
    for (full_name, canon_id) in OPENJDK17_FULL_PARSE_OVERRIDES {
        if let Ok(tz) = SparkTimeZone::parse(canon_id) {
            add_full(full_name, tz);
        }
    }

    for line in ZONE_RULES_DATA.lines() {
        let mut parts = line.split('|');
        let (
            Some(canon_id),
            Some(std_short),
            Some(std_full),
            Some(dst_short),
            Some(dst_full),
            Some(dst_off_str),
            Some(zones),
        ) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        )
        else {
            continue;
        };
        let Ok(canonical) = SparkTimeZone::parse(canon_id) else {
            continue;
        };
        let dst = dst_off_str
            .parse::<i32>()
            .ok()
            .map(|off| (dst_short, dst_full, off));

        let idx = rules.len();
        rules.push(ZoneRule {
            std_short,
            std_full,
            dst,
        });
        for zid in zones.split_ascii_whitespace() {
            by_zone.insert(zid, idx);
        }
        if is_text_name(std_short) {
            by_short
                .entry(std_short.to_ascii_lowercase())
                .or_insert(canonical);
        }
        add_full(std_full, canonical);
        if let Some((dst_s, dst_f, _)) = dst {
            if is_text_name(dst_s) {
                by_short
                    .entry(dst_s.to_ascii_lowercase())
                    .or_insert(canonical);
            }
            add_full(dst_f, canonical);
        }
    }

    for bucket in &mut full_by_first {
        bucket.sort_unstable_by_key(|a| std::cmp::Reverse(a.0.len()));
    }

    let mut by_region_lower = HashMap::with_capacity(TZ_VARIANTS.len() + SYSTEMV_ZONES.len() + 4);
    for zero in ["z", "ut", "utc", "gmt"] {
        by_region_lower.insert(zero.to_string(), SparkTimeZone::FixedOffset(0));
    }
    for tz in TZ_VARIANTS.iter().copied() {
        let name = tz.name();
        if !EXCLUDED_IANA_REGION_IDS.contains(&name) {
            by_region_lower
                .entry(name.to_ascii_lowercase())
                .or_insert(SparkTimeZone::Iana(tz));
        }
    }
    for (name, tz) in SYSTEMV_ZONES {
        by_region_lower.insert(name.to_ascii_lowercase(), tz);
    }

    ZoneIndex {
        rules,
        by_zone,
        by_short,
        full_by_first,
        by_region_lower,
    }
}

#[inline]
fn lowercase_ascii_stack<'a, const N: usize>(s: &str, buf: &'a mut [u8; N]) -> Option<&'a str> {
    let bytes = s.as_bytes();
    if bytes.len() > N || !bytes.is_ascii() {
        return None;
    }
    for (dst, &src) in buf.iter_mut().zip(bytes.iter()) {
        *dst = src.to_ascii_lowercase();
    }
    buf.get(..bytes.len())
        .and_then(|sl| std::str::from_utf8(sl).ok())
}

fn fold_post_2099_utc_secs(utc_secs: i128) -> Option<i64> {
    let days = utc_secs.div_euclid(i128::from(SECONDS_PER_DAY));
    let tod = utc_secs.rem_euclid(i128::from(SECONDS_PER_DAY)) as i64;
    let (year, month, day) = civil_from_days_i128(days)?;
    let jan1_days = days_from_civil(year, 1, 1)?;
    let dow = usize::from(iso_weekday_zero_monday(jan1_days));
    let rep_year = if is_leap_year(year) {
        REP_LEAP_YEAR.get(dow).copied()?
    } else {
        REP_NON_LEAP_YEAR.get(dow).copied()?
    };
    let rep_days = days_from_civil(rep_year, month, day)?;
    rep_days.checked_mul(SECONDS_PER_DAY)?.checked_add(tod)
}

/// Evaluates whether OpenJDK 17 (`ZoneRules.isDaylightSavings`) considers `iana` to be in daylight
/// saving time at `(utc_ticks, unit)`.
///
/// `chrono-tz` compiles vanguard tzdata where 3 rules (`Eire`, `Morocco`, `Namibia`) encode
/// negative DST (`SAVE = -1:00`), whereas OpenJDK 17 uses rearguard positive DST. For all other
/// zones `dst_offset() > 0` matches `ZoneRules.isDaylightSavings` directly (including historical
/// anomalies such as `Europe/London` 1968-1971 year-round `+01:00` standard time and 1942 double
/// summer time, as well as `America/Scoresbysund`'s 2024 standard-offset shift).
fn iana_is_dst(iana: Tz, utc_ticks: i64, unit: TimeUnit) -> bool {
    let tps = i128::from(ticks_per_second(unit));
    let utc_secs = i128::from(utc_ticks).div_euclid(tps);
    if utc_secs < i128::from(UTC_1800_01_01_SECS) {
        return false;
    }
    let frame_secs = if utc_secs >= i128::from(UTC_2100_01_01_SECS) {
        match fold_post_2099_utc_secs(utc_secs) {
            Some(s) => s,
            None => return false,
        }
    } else {
        match i64::try_from(utc_secs) {
            Ok(s) => s,
            Err(_) => return false,
        }
    };
    let Some(dt) = DateTime::from_timestamp(frame_secs, 0) else {
        return false;
    };
    let dst_secs = iana
        .offset_from_utc_datetime(&dt.naive_utc())
        .dst_offset()
        .num_seconds();
    if dst_secs > 0 {
        return true;
    }
    if dst_secs < 0 {
        return false;
    }
    match iana.name() {
        "Europe/Dublin" | "Eire" => frame_secs >= EIRE_NEGATIVE_DST_START_SECS,
        "Africa/Casablanca" | "Africa/El_Aaiun" => frame_secs >= MOROCCO_NEGATIVE_DST_START_SECS,
        "Africa/Windhoek" => frame_secs >= NAMIBIA_NEGATIVE_DST_START_SECS,
        _ => false,
    }
}

#[inline]
fn select_rule_text(rule: &ZoneRule, is_dst: bool, full: bool) -> &'static str {
    if is_dst && let Some((dst_s, dst_f, _)) = rule.dst {
        return if full { dst_f } else { dst_s };
    }
    if full { rule.std_full } else { rule.std_short }
}

/// Resolves OpenJDK 17 (`Locale.US`) `'z'` (`ZoneStyle::Short`) or `'zzzz'` (`ZoneStyle::Full`)
/// display text. Returns `None` when the caller should fall back to zone-ID / `GMT±HH:MM` output.
pub(super) fn format_zone_name(
    zone: SparkTimeZone,
    raw_id: &str,
    offset_secs: i32,
    utc_ticks: i64,
    unit: TimeUnit,
    style: ZoneStyle,
) -> Option<Cow<'static, str>> {
    let full = style == ZoneStyle::Full;
    let index = zone_index();

    if raw_id.starts_with("SystemV/") {
        let rule = index
            .by_zone
            .get(raw_id)
            .and_then(|&i| index.rules.get(i))?;
        let is_dst = rule
            .dst
            .is_some_and(|(_, _, dst_off)| offset_secs == dst_off);
        return Some(Cow::Borrowed(select_rule_text(rule, is_dst, full)));
    }

    match zone {
        SparkTimeZone::SystemV(_) => None,
        SparkTimeZone::FixedOffset(0) => {
            if let Some(rest) = raw_id.strip_prefix("UTC")
                && (rest.is_empty() || rest.starts_with(['+', '-']))
            {
                return Some(Cow::Borrowed(if full {
                    "Coordinated Universal Time"
                } else {
                    "UTC"
                }));
            }
            if let Some(rest) = raw_id.strip_prefix("GMT")
                && (rest.is_empty() || rest.starts_with(['+', '-']))
            {
                return Some(Cow::Borrowed(if full {
                    "Greenwich Mean Time"
                } else {
                    "GMT"
                }));
            }
            None
        }
        SparkTimeZone::FixedOffset(_) => None,
        SparkTimeZone::Iana(iana) => {
            let name = iana.name();
            if let Some(rule) = index.by_zone.get(name).and_then(|&i| index.rules.get(i)) {
                let is_dst = rule.dst.is_some() && iana_is_dst(iana, utc_ticks, unit);
                return Some(Cow::Borrowed(select_rule_text(rule, is_dst, full)));
            }
            if !full
                && !name.starts_with("Etc/GMT")
                && let Some(abbr) = zone.abbreviation_at_utc_ticks(utc_ticks, unit)
                && !abbr.is_empty()
                && abbr != "LMT"
                && !abbr.starts_with(['+', '-'])
            {
                return Some(Cow::Owned(abbr));
            }
            None
        }
    }
}

/// Case-insensitive lookup for short zone abbreviations accepted by `'z'` (`PST`, `NST`, `UTC`, ...).
pub(super) fn parse_short_zone_name(token: &str) -> Option<SparkTimeZone> {
    let mut buf = [0u8; 32];
    let lower = lowercase_ascii_stack(token, &mut buf)?;
    zone_index().by_short.get(lower).copied()
}

/// Longest-first case-insensitive prefix match for full zone display names accepted by `'zzzz'`.
pub(super) fn parse_full_zone_name(value: &str, position: usize) -> Option<(usize, SparkTimeZone)> {
    let first = value.as_bytes().get(position)?.to_ascii_lowercase();
    if !first.is_ascii_lowercase() {
        return None;
    }
    let bucket = zone_index().full_by_first.get(usize::from(first - b'a'))?;
    for &(name, tz) in bucket {
        if let Some(next) = consume_ignore_case(value, position, name) {
            return Some((next, tz));
        }
    }
    None
}

/// Case-insensitive lookup for IANA region IDs and `SystemV/*` zones accepted by `'VV'` (and as
/// fallback by `'z'`/`'zzzz'`), strictly excluding Java `ZoneId.SHORT_IDS` and `"ROC"`.
pub(super) fn parse_region_zone_id(
    token: &str,
    allow_etc_gmt_offset: bool,
) -> Option<SparkTimeZone> {
    if !allow_etc_gmt_offset
        && let Some(prefix) = token.get(..8)
        && (prefix.eq_ignore_ascii_case("etc/gmt+") || prefix.eq_ignore_ascii_case("etc/gmt-"))
    {
        return None;
    }
    if matches!(token, "Z" | "UTC" | "GMT" | "UT") {
        return Some(SparkTimeZone::FixedOffset(0));
    }
    if !EXCLUDED_IANA_REGION_IDS.contains(&token)
        && let Ok(tz) = token.parse::<Tz>()
    {
        return Some(SparkTimeZone::Iana(tz));
    }
    let mut buf = [0u8; 64];
    let lower = lowercase_ascii_stack(token, &mut buf)?;
    zone_index().by_region_lower.get(lower).copied()
}
