//! Who the data belongs to and on what terms it may be passed on.
//!
//! Most licences require naming the source wherever the data is shown, so the API hands these
//! texts to consumers. The wording follows the terms of each source, checked on 2026-12-25;
//! do not rephrase a `notice` without checking them again.

use crate::observation::Source;

const CC_BY_4: (&str, Option<&str>) = (
    "CC BY 4.0",
    Some("https://creativecommons.org/licenses/by/4.0/"),
);

const CONVERTED: &str = "Units converted to SI.";
const DERIVED: &str = "Units converted to SI. Where the source does not provide them, hourly \
    precipitation is summed from shorter periods and dew point is calculated from temperature \
    and humidity.";
const DEW_POINT: &str =
    "Units converted to SI. Dew point is calculated from temperature and humidity.";

/// Terms of one data source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attribution {
    /// Who made the measurements or publishes them.
    pub provider: &'static str,
    /// Page of the data or of its terms.
    pub url: &'static str,
    /// Name of the licence, or the terms in short if it has none.
    pub license: &'static str,
    pub license_url: Option<&'static str>,
    /// Text to show next to the data.
    pub notice: &'static str,
    /// What ventus-meteo changed: many licences require saying so.
    pub changes: &'static str,
}

impl Source {
    /// `None`: the data is synthetic and belongs to no one.
    pub fn attribution(self) -> Option<Attribution> {
        let (provider, url, (license, license_url), notice, changes) = match self {
            Self::MscSwob => (
                "Environment and Climate Change Canada",
                "https://eccc-msc.github.io/open-data/",
                (
                    "Data Server End-use Licence",
                    Some(
                        "https://github.com/ECCC-MSC/open-data/blob/master/docs/licence/readme_en.md",
                    ),
                ),
                "Data Source: Environment and Climate Change Canada. Contains information \
                 licenced under the Data Server End-use Licence of Environment and Climate \
                 Change Canada.",
                CONVERTED,
            ),
            Self::Shmu => (
                "Slovak Hydrometeorological Institute (SHMÚ)",
                "https://opendata.shmu.sk/",
                CC_BY_4,
                "Source: Slovenský hydrometeorologický ústav (SHMÚ)",
                "Units converted to SI. Hourly precipitation, 2-minute wind and dew point are \
                 calculated from one-minute data.",
            ),
            Self::ESoh => (
                "European national meteorological services through EUMETNET (E-SOH)",
                "https://api.meteogate.eu/eu-eumetnet-surface-observations/",
                CC_BY_4,
                "Source: EUMETNET and its member national meteorological services (E-SOH)",
                DERIVED,
            ),
            Self::DwdSynop => (
                "National meteorological services; distributed by Deutscher Wetterdienst (DWD)",
                "https://opendata.dwd.de/",
                CC_BY_4,
                "Source: Deutscher Wetterdienst",
                DERIVED,
            ),
            Self::Metar => (
                "NOAA/NWS Aviation Weather Center",
                "https://aviationweather.gov/data/api/",
                ("Public domain", Some("https://www.weather.gov/disclaimer")),
                "Source: NOAA/NWS Aviation Weather Center",
                "Units converted to SI. Station pressure is calculated from QNH.",
            ),
            Self::Dmi => (
                "Danish Meteorological Institute (DMI)",
                "https://www.dmi.dk/friedata",
                CC_BY_4,
                "Source: Danmarks Meteorologiske Institut (DMI)",
                DERIVED,
            ),
            Self::Fmi => (
                "Finnish Meteorological Institute (FMI)",
                "https://en.ilmatieteenlaitos.fi/open-data",
                CC_BY_4,
                "Source: Finnish Meteorological Institute",
                DERIVED,
            ),
            Self::Imo => (
                "Icelandic Meteorological Office (Veðurstofa Íslands)",
                "https://api.vedur.is/weather/",
                CC_BY_4,
                "Source: Veðurstofa Íslands (Icelandic Meteorological Office)",
                DERIVED,
            ),
            Self::MeteoSwiss => (
                "Federal Office of Meteorology and Climatology MeteoSwiss",
                "https://opendatadocs.meteoswiss.ch/general/terms-of-use",
                CC_BY_4,
                "Source: MeteoSwiss",
                DERIVED,
            ),
            Self::HungaroMet => (
                "HungaroMet Hungarian Meteorological Service Nonprofit Zrt.",
                "https://odp.met.hu/",
                (
                    "Terms of use of the provider; changes need its consent",
                    Some("https://odp.met.hu/ODP_General_Term_of_Use.pdf"),
                ),
                "Database: Meteorological Database, HungaroMet Nonprofit Zrt., with own \
                 elements added",
                DERIVED,
            ),
            Self::Imgw => (
                "Institute of Meteorology and Water Management – National Research Institute \
                 (IMGW-PIB)",
                "https://danepubliczne.imgw.pl/",
                (
                    "Terms of use of the provider: attribution",
                    Some("https://danepubliczne.imgw.pl/pl/regulations"),
                ),
                "Źródłem pochodzenia danych jest Instytut Meteorologii i Gospodarki Wodnej – \
                 Państwowy Instytut Badawczy. Dane Instytutu Meteorologii i Gospodarki Wodnej – \
                 Państwowego Instytutu Badawczego zostały przetworzone.",
                DERIVED,
            ),
            Self::Arso => (
                "Slovenian Environment Agency (ARSO)",
                "https://meteo.arso.gov.si/",
                (
                    "Terms of use of the provider: attribution",
                    Some("https://meteo.arso.gov.si/uploads/meteo/help/en/notice.html"),
                ),
                "Source: ARSO (Agencija Republike Slovenije za okolje), meteo.si",
                DERIVED,
            ),
            Self::CyDom => (
                "Department of Meteorology, Cyprus",
                "https://www.dom.org.cy/",
                ("Not specified by the provider", None),
                "Source: Department of Meteorology, Cyprus",
                DERIVED,
            ),
            Self::Buienradar => (
                "Buienradar, stations of KNMI",
                "https://www.buienradar.nl/",
                (
                    "Terms of use of the provider: attribution, non-commercial use only",
                    Some("https://www.buienradar.nl/overbuienradar/gratis-weerdata"),
                ),
                "Bron: Buienradar.nl (https://www.buienradar.nl)",
                DERIVED,
            ),
            Self::Ilmateenistus => (
                "Estonian Environment Agency (Keskkonnaagentuur)",
                "https://www.ilmateenistus.ee/",
                (
                    "Terms of use of the provider: attribution with a link",
                    Some("https://www.ilmateenistus.ee/teenused/ilmainfo/eesti-vaatlusandmed-xml/"),
                ),
                "Source: Keskkonnaagentuur, https://www.ilmateenistus.ee",
                "Units converted to SI. The source gives no measurement time: it is derived from \
                 when the values change. Dew point is calculated from temperature and humidity.",
            ),
            Self::MeteoHub => (
                "Italian regional networks, Dipartimento della Protezione Civile and \
                 MeteoNetwork through MeteoHub (Agenzia ItaliaMeteo)",
                "https://meteohub.agenziaitaliameteo.it/",
                (
                    "CC BY 4.0 or compatible",
                    Some("https://meteohub.agenziaitaliameteo.it/app/license"),
                ),
                "Source: MeteoHub, Agenzia ItaliaMeteo, and the networks that provide the data",
                DERIVED,
            ),
            Self::Smhi => (
                "Swedish Meteorological and Hydrological Institute (SMHI)",
                "https://www.smhi.se/data",
                CC_BY_4,
                "Source: SMHI",
                CONVERTED,
            ),
            Self::MeteoRomania => (
                "National Meteorological Administration of Romania (ANM)",
                "https://www.meteoromania.ro/",
                CC_BY_4,
                "Source: Administrația Națională de Meteorologie",
                DEW_POINT,
            ),
            Self::Dhmz => (
                "Croatian Meteorological and Hydrological Service (DHMZ)",
                "https://meteo.hr/",
                (
                    "Open Licence – The Republic of Croatia",
                    Some("https://meteo.hr/proizvodi.php?section=podaci&param=xml_korisnici"),
                ),
                "Source: DHMZ (Državni hidrometeorološki zavod)",
                DEW_POINT,
            ),
            Self::Ipma => (
                "Portuguese Institute for Sea and Atmosphere (IPMA)",
                "https://www.ipma.pt/",
                (
                    "Terms of use of the provider: attribution, non-commercial use only",
                    Some("https://api.ipma.pt/"),
                ),
                "Source: Instituto Português do Mar e da Atmosfera (IPMA)",
                DEW_POINT,
            ),
            Self::Lvgmc => (
                "Latvian Environment, Geology and Meteorology Centre (LVĢMC)",
                "https://data.gov.lv/dati/dataset/40d80be5-0c09-47c4-80f3-fad4bec19f33",
                (
                    "CC0 1.0",
                    Some("https://creativecommons.org/publicdomain/zero/1.0/"),
                ),
                "Source: Latvijas Vides, ģeoloģijas un meteoroloģijas centrs (LVĢMC)",
                DEW_POINT,
            ),
            Self::Lhmt => (
                "Lithuanian Hydrometeorological Service (LHMT)",
                "https://api.meteo.lt/",
                (
                    "CC BY-SA 4.0",
                    Some("https://creativecommons.org/licenses/by-sa/4.0/"),
                ),
                "Source: Lietuvos hidrometeorologijos tarnyba (LHMT)",
                DEW_POINT,
            ),
            Self::Rmi => (
                "Royal Meteorological Institute of Belgium (RMI)",
                "https://opendata.meteo.be/",
                CC_BY_4,
                "Source: Royal Meteorological Institute of Belgium",
                "Units converted to SI, values rounded to hundredths. Hourly precipitation is \
                 summed from 10-minute data and dew point is calculated from temperature and \
                 humidity.",
            ),
            Self::Chmi => (
                "Czech Hydrometeorological Institute (ČHMÚ)",
                "https://opendata.chmi.cz/",
                ("Not specified by the provider", None),
                "Source: Český hydrometeorologický ústav (ČHMÚ)",
                "Units converted to SI, values flagged as doubtful dropped. Hourly precipitation \
                 is summed from 10-minute data and dew point is calculated from temperature and \
                 humidity.",
            ),
            Self::GeoSphere => (
                "GeoSphere Austria (TAWES)",
                "https://data.hub.geosphere.at/dataset/tawes-v1-10min",
                CC_BY_4,
                "Source: GeoSphere Austria",
                "Units converted to SI. Hourly precipitation is summed from 10-minute data.",
            ),
            Self::Wis2 => (
                "National meteorological services through WMO WIS 2.0 (by default GeoSphere \
                 Austria and RHMZ, Serbia)",
                "https://community.wmo.int/en/activity-areas/wis",
                (
                    "WMO Unified Data Policy, core data: free and unrestricted",
                    Some("https://wmo.int/wmo-unified-data-policy"),
                ),
                "Source: national meteorological services through WMO WIS 2.0",
                DERIVED,
            ),
            Self::Synthetic => return None,
        };
        Some(Attribution {
            provider,
            url,
            license,
            license_url,
            notice,
            changes,
        })
    }
}
