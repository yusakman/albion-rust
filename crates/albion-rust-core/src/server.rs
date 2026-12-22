use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ServerId {
    Americas = 1,
    Asia = 2,
    Europe = 3,
}

impl Serialize for ServerId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.key())
    }
}

impl<'de> Deserialize<'de> for ServerId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse_key(&raw)
            .ok_or_else(|| serde::de::Error::unknown_variant(&raw, &["west", "east", "europe"]))
    }
}

impl ServerId {
    pub const ALL: [Self; 3] = [Self::Americas, Self::Asia, Self::Europe];

    pub fn numeric(self) -> u8 {
        match self {
            Self::Americas => 1,
            Self::Asia => 2,
            Self::Europe => 3,
        }
    }

    pub fn from_numeric(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Americas),
            2 => Some(Self::Asia),
            3 => Some(Self::Europe),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Americas => "Americas",
            Self::Asia => "Asia",
            Self::Europe => "Europe",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Americas => "west",
            Self::Asia => "east",
            Self::Europe => "europe",
        }
    }

    pub fn parse_key(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "west" | "americas" | "america" | "1" => Some(Self::Americas),
            "east" | "asia" | "2" => Some(Self::Asia),
            "europe" | "eu" | "3" => Some(Self::Europe),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UploadHost(pub ServerId);

impl UploadHost {
    pub fn base_url(self) -> String {
        format!("https://pow.{}.albion-online-data.com", self.0.key())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadApiHost(pub ServerId);

impl ReadApiHost {
    pub fn base_url(self) -> String {
        format!("https://{}.albion-online-data.com", self.0.key())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_round_trip() {
        for s in ServerId::ALL {
            assert_eq!(ServerId::from_numeric(s.numeric()), Some(s));
        }
        assert_eq!(ServerId::from_numeric(0), None);
        assert_eq!(ServerId::from_numeric(4), None);
    }

    #[test]
    fn host_urls_cover_all_servers() {
        assert_eq!(
            UploadHost(ServerId::Americas).base_url(),
            "https://pow.west.albion-online-data.com"
        );
        assert_eq!(
            UploadHost(ServerId::Asia).base_url(),
            "https://pow.east.albion-online-data.com"
        );
        assert_eq!(
            UploadHost(ServerId::Europe).base_url(),
            "https://pow.europe.albion-online-data.com"
        );
        assert_eq!(
            ReadApiHost(ServerId::Americas).base_url(),
            "https://west.albion-online-data.com"
        );
        assert_eq!(
            ReadApiHost(ServerId::Asia).base_url(),
            "https://east.albion-online-data.com"
        );
        assert_eq!(
            ReadApiHost(ServerId::Europe).base_url(),
            "https://europe.albion-online-data.com"
        );
    }

    #[test]
    fn config_accepts_server_aliases() {
        for (raw, expected) in [
            ("west", ServerId::Americas),
            ("americas", ServerId::Americas),
            ("east", ServerId::Asia),
            ("asia", ServerId::Asia),
            ("europe", ServerId::Europe),
        ] {
            let cfg: crate::Config =
                crate::Config::from_toml(&format!("server = \"{raw}\"\n")).expect("parses");
            assert_eq!(cfg.server, expected);
        }
        assert!(crate::Config::from_toml("server = \"moon\"\n").is_err());
    }
}
