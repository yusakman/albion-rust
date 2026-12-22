//! `GET /api/v2/stats/prices/{ids}` client.

use std::time::Duration;

use albion_rust_core::{ReadApiHost, ServerId};
use reqwest::Client;
use serde::{Deserialize, Deserializer, Serialize};

use crate::error::AodpError;

/// A per-city price row from `/api/v2/stats/prices`.
///
/// Prices are in **silver** (the API divides the wire value by 10 000); `0`
/// means "no data" and the corresponding date is the zero date
/// (`0001-01-01T00:00:00`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceRow {
    #[serde(deserialize_with = "de_string_or_number")]
    pub item_id: String,
    pub city: String,
    pub quality: i64,
    pub sell_price_min: i64,
    pub sell_price_min_date: String,
    pub sell_price_max: i64,
    pub sell_price_max_date: String,
    pub buy_price_min: i64,
    pub buy_price_min_date: String,
    pub buy_price_max: i64,
    pub buy_price_max_date: String,
}

impl PriceRow {
    /// Cheapest sell listing in this city, if any.
    #[must_use]
    pub fn cheapest_ask(&self) -> Option<i64> {
        (self.sell_price_min > 0).then_some(self.sell_price_min)
    }

    /// Highest buy order in this city, if any.
    #[must_use]
    pub fn best_bid(&self) -> Option<i64> {
        (self.buy_price_max > 0).then_some(self.buy_price_max)
    }

    /// Observation time (unix millis) of the cheapest listing, if any.
    #[must_use]
    pub fn cheapest_ask_at(&self) -> Option<i64> {
        self.cheapest_ask()
            .and_then(|_| parse_price_date(&self.sell_price_min_date))
    }

    /// Observation time (unix millis) of the highest buy order, if any.
    #[must_use]
    pub fn best_bid_at(&self) -> Option<i64> {
        self.best_bid()
            .and_then(|_| parse_price_date(&self.buy_price_max_date))
    }
}

/// The ids/locations/qualities of a `/prices` query.
#[derive(Debug, Clone)]
pub struct PricesRequest {
    pub ids: Vec<String>,
    pub locations: Vec<String>,
    pub qualities: Vec<u8>,
}

impl PricesRequest {
    /// Build a request for one or more item ids (AODP unique names, with the
    /// `@N` suffix for enchanted items, e.g. `T4_BAG@2`).
    pub fn new(ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            ids: ids.into_iter().map(Into::into).collect(),
            locations: Vec::new(),
            qualities: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_locations(
        mut self,
        locations: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.locations = locations.into_iter().map(Into::into).collect();
        self
    }

    #[must_use]
    pub fn with_qualities(mut self, qualities: impl IntoIterator<Item = u8>) -> Self {
        self.qualities = qualities.into_iter().collect();
        self
    }
}

/// Read-only HTTP client for one AODP read host.
#[derive(Debug, Clone)]
pub struct ReadClient {
    http: Client,
    base_url: String,
    user_agent: String,
}

impl ReadClient {
    /// Build a client for an explicit base URL (used for tests / overrides).
    pub fn new(base_url: impl Into<String>, timeout: Duration) -> Result<Self, AodpError> {
        let http = Client::builder().timeout(timeout).gzip(true).build()?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            user_agent: format!("albion-rust/{}", env!("CARGO_PKG_VERSION")),
        })
    }

    /// Build a client for a game server's read host.
    pub fn from_server(server: ServerId, timeout: Duration) -> Result<Self, AodpError> {
        Self::new(ReadApiHost(server).base_url(), timeout)
    }

    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Fetch price rows for the given request.
    pub async fn fetch_prices(&self, request: &PricesRequest) -> Result<Vec<PriceRow>, AodpError> {
        if request.ids.is_empty() {
            return Err(AodpError::Invalid("no item ids given".to_string()));
        }
        let ids = request.ids.join(",");
        let url = format!("{}/api/v2/stats/prices/{}", self.base_url, ids);

        let mut query: Vec<(&str, String)> = Vec::new();
        if !request.locations.is_empty() {
            query.push(("locations", request.locations.join(",")));
        }
        if !request.qualities.is_empty() {
            let joined = request
                .qualities
                .iter()
                .map(u8::to_string)
                .collect::<Vec<_>>()
                .join(",");
            query.push(("qualities", joined));
        }

        let response = self
            .http
            .get(url)
            .header(reqwest::header::USER_AGENT, &self.user_agent)
            .query(&query)
            .send()
            .await?;
        let status = response.status();

        if status.as_u16() == 429 {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .map(Duration::from_secs);
            return Err(AodpError::RateLimited { retry_after });
        }

        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(AodpError::Status {
                status: status.as_u16(),
                body,
            });
        }

        serde_json::from_str(&body).map_err(|error| AodpError::Decode(error.to_string()))
    }
}

/// Parse an AODP ISO-8601 date (`YYYY-MM-DDTHH:MM:SS`, UTC) into unix millis.
///
/// The zero date `0001-01-01T00:00:00` (sent for missing data) yields `None`.
#[must_use]
pub fn parse_price_date(value: &str) -> Option<i64> {
    if value.len() < 19 {
        return None;
    }
    let year: i64 = value.get(0..4)?.parse().ok()?;
    let month: i64 = value.get(5..7)?.parse().ok()?;
    let day: i64 = value.get(8..10)?.parse().ok()?;
    let hour: i64 = value.get(11..13)?.parse().ok()?;
    let minute: i64 = value.get(14..16)?.parse().ok()?;
    let second: i64 = value.get(17..19)?.parse().ok()?;
    if year <= 1 || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    Some((days * 86_400 + hour * 3600 + minute * 60 + second) * 1000)
}

/// Days since the unix epoch for a proleptic Gregorian date (Hinnant's
/// `days_from_civil`).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_prime = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn de_string_or_number<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    use serde::de::{self, Visitor};
    use std::fmt;

    struct StringOrNumber;
    impl Visitor<'_> for StringOrNumber {
        type Value = String;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a string or a number")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<String, E> {
            Ok(value.to_string())
        }

        fn visit_string<E: de::Error>(self, value: String) -> Result<String, E> {
            Ok(value)
        }

        fn visit_i64<E: de::Error>(self, value: i64) -> Result<String, E> {
            Ok(value.to_string())
        }

        fn visit_u64<E: de::Error>(self, value: u64) -> Result<String, E> {
            Ok(value.to_string())
        }
    }

    deserializer.deserialize_any(StringOrNumber)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"[
        {"item_id":"T4_SOUL","city":"Thetford","quality":1,
         "sell_price_min":92,"sell_price_min_date":"2026-12-22T13:40:00",
         "sell_price_max":150,"sell_price_max_date":"2026-12-22T13:40:00",
         "buy_price_min":1,"buy_price_min_date":"2026-12-22T13:40:00",
         "buy_price_max":83,"buy_price_max_date":"2026-12-22T13:40:00"},
        {"item_id":"T4_SOUL","city":"Caerleon","quality":1,
         "sell_price_min":69,"sell_price_min_date":"2026-12-22T12:45:00",
         "sell_price_max":74,"sell_price_max_date":"2026-12-22T12:45:00",
         "buy_price_min":0,"buy_price_min_date":"0001-01-01T00:00:00",
         "buy_price_max":0,"buy_price_max_date":"0001-01-01T00:00:00"}
    ]"#;

    #[test]
    fn decodes_price_rows_and_helpers() {
        let rows: Vec<PriceRow> = serde_json::from_str(SAMPLE).expect("decode");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].item_id, "T4_SOUL");
        assert_eq!(rows[0].cheapest_ask(), Some(92));
        assert_eq!(rows[0].best_bid(), Some(83));
        assert_eq!(rows[1].cheapest_ask(), Some(69));
        assert_eq!(rows[1].best_bid(), None);
        assert_eq!(rows[1].best_bid_at(), None);
        assert!(rows[0].cheapest_ask_at().is_some());
    }

    #[test]
    fn numeric_item_ids_decode_as_strings() {
        let rows: Vec<PriceRow> = serde_json::from_str(
            r#"[{"item_id":2006,"city":"X","quality":1,
                "sell_price_min":1,"sell_price_min_date":"2026-01-01T00:00:00",
                "sell_price_max":1,"sell_price_max_date":"2026-01-01T00:00:00",
                "buy_price_min":0,"buy_price_min_date":"2026-01-01T00:00:00",
                "buy_price_max":0,"buy_price_max_date":"2026-01-01T00:00:00"}]"#,
        )
        .expect("decode");
        assert_eq!(rows[0].item_id, "2006");
    }

    #[test]
    fn zero_date_is_absent_but_real_date_parses() {
        assert_eq!(parse_price_date("0001-01-01T00:00:00"), None);
        // 1970-01-01T00:00:00 -> 0
        assert_eq!(parse_price_date("1970-01-01T00:00:00"), Some(0));
        // 1970-01-02T00:00:00 -> one day
        assert_eq!(parse_price_date("1970-01-02T00:00:00"), Some(86_400_000));
        // 2026-12-22T00:00:00 -> day count sanity (matches days_from_civil)
        let expected = days_from_civil(2026, 12, 22) * 86_400_000;
        assert_eq!(parse_price_date("2026-12-22T00:00:00"), Some(expected));
    }

    #[test]
    fn request_builders_populate_fields() {
        let request = PricesRequest::new(["T4_SOUL", "T5_BAG"])
            .with_locations(["Thetford", "Fort Sterling"])
            .with_qualities([1, 2]);
        assert_eq!(request.ids, vec!["T4_SOUL", "T5_BAG"]);
        assert_eq!(request.locations, vec!["Thetford", "Fort Sterling"]);
        assert_eq!(request.qualities, vec![1, 2]);
    }

    #[test]
    fn client_base_url_is_trimmed_and_server_scoped() {
        let client = ReadClient::new(
            "https://east.albion-online-data.com/",
            Duration::from_secs(1),
        )
        .expect("client");
        assert_eq!(client.base_url(), "https://east.albion-online-data.com");
        let client =
            ReadClient::from_server(ServerId::Europe, Duration::from_secs(1)).expect("client");
        assert_eq!(client.base_url(), "https://europe.albion-online-data.com");
    }

    #[tokio::test]
    async fn empty_ids_is_rejected() {
        let client = ReadClient::new("http://127.0.0.1:1", Duration::from_secs(1)).expect("client");
        let error = client
            .fetch_prices(&PricesRequest::new(Vec::<String>::new()))
            .await
            .expect_err("should reject");
        assert!(matches!(error, AodpError::Invalid(_)));
    }
}
