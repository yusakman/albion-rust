//! Plain-text summary suitable for pasting into chat.

use std::fmt::Write;

use crate::analyze::analyze;
use crate::board::{Board, TaxConfig};

/// Render a copy-pasteable summary of `board` and its recommendation.
///
/// `now` is the current time in unix millis, used for the per-city age column.
#[must_use]
pub fn format_share(board: &Board, tax: TaxConfig, now: i64) -> String {
    format_share_with(board, tax, now, false)
}

/// Render a copy-pasteable summary of `board`, choosing which flip to show.
///
/// With `use_buy_order` the "Best flip" line reports the instant flip (buy the
/// cheapest listing, sell straight into the highest buy order) instead of the
/// list-and-wait flip.
#[must_use]
pub fn format_share_with(board: &Board, tax: TaxConfig, now: i64, use_buy_order: bool) -> String {
    let rec = analyze(board, tax);
    let mut out = String::new();

    let mut heading = format!(
        "{} Q{} {}",
        board.item_type_id,
        board.quality_level,
        quality_name(board.quality_level)
    );
    if board.enchantment_level > 0 {
        let _ = write!(heading, " E{}", board.enchantment_level);
    }
    let _ = writeln!(heading, " \u{00b7} {}", board.server.key());

    let _ = writeln!(out, "{heading}");
    match &rec.buy_order {
        Some(city) => {
            let suggested = rec.buy_order_suggested.unwrap_or(city.price + 1);
            let _ = writeln!(
                out,
                "Buy order low = {} {} (place {})",
                city.city,
                silver(city.price),
                silver(suggested)
            );
        }
        None => {
            let _ = writeln!(out, "Buy order low = -");
        }
    }
    match &rec.instant_buy {
        Some(city) => {
            let _ = writeln!(out, "Buy now       = {} {}", city.city, silver(city.price));
        }
        None => {
            let _ = writeln!(out, "Buy now       = -");
        }
    }
    match &rec.sell {
        Some(city) => {
            let _ = writeln!(out, "Sell here     = {} {}", city.city, silver(city.price));
        }
        None => {
            let _ = writeln!(out, "Sell here     = -");
        }
    }
    let flip = if use_buy_order {
        rec.instant_flip.as_ref()
    } else {
        rec.flip.as_ref()
    };
    match flip {
        Some(flip) => {
            let _ = writeln!(
                out,
                "Best flip     = buy {} {} \u{2192} sell {} {} (net +{}, {:.1}%)",
                flip.buy_city,
                silver(flip.buy_price),
                flip.sell_city,
                silver(flip.sell_price),
                silver(flip.net),
                flip.margin_pct
            );
        }
        None => {
            let _ = writeln!(out, "Best flip     = - (no profitable spread)");
        }
    }
    if let Some(spread) = rec.spread {
        let _ = writeln!(out, "Raw spread    = {}", silver(spread));
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "City | Sell | Buy | Updated");
    for city in &board.quotes {
        let _ = writeln!(
            out,
            "{} | {} | {} | {}",
            city.city,
            opt_silver(city.quote.cheapest_ask),
            opt_silver(city.quote.best_bid),
            age_of(city.quote.cheapest_ask_at.or(city.quote.best_bid_at), now),
        );
    }

    out
}

/// Human-readable Albion quality name for a quality level (1..=5).
#[must_use]
pub fn quality_name(level: i64) -> &'static str {
    match level {
        1 => "Normal",
        2 => "Good",
        3 => "Outstanding",
        4 => "Excellent",
        5 => "Masterpiece",
        _ => "Unknown",
    }
}

fn opt_silver(value: Option<i64>) -> String {
    value.map_or_else(|| "-".to_string(), silver)
}

/// Group thousands with commas, e.g. `1234` -> `1,234`.
fn silver(value: i64) -> String {
    let digits = value.unsigned_abs().to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(ch);
    }
    if value < 0 {
        format!("-{grouped}")
    } else {
        grouped
    }
}

fn age_of(at: Option<i64>, now: i64) -> String {
    let Some(at) = at else {
        return "-".to_string();
    };
    let seconds = (now - at).max(0) / 1000;
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 86_400 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::board::{BoardSource, CityQuote, Quote};
    use albion_rust_core::ServerId;

    fn city(name: &str, ask: Option<i64>, bid: Option<i64>) -> CityQuote {
        CityQuote {
            city: name.to_string(),
            location_id: String::new(),
            quote: Quote {
                best_bid: bid,
                best_bid_at: bid.map(|_| 1_000_000),
                cheapest_ask: ask,
                cheapest_ask_at: ask.map(|_| 1_000_000),
            },
        }
    }

    #[test]
    fn silver_groups_thousands() {
        assert_eq!(silver(0), "0");
        assert_eq!(silver(999), "999");
        assert_eq!(silver(1_000), "1,000");
        assert_eq!(silver(23_998), "23,998");
        assert_eq!(silver(1_234_567), "1,234,567");
        assert_eq!(silver(-1_000), "-1,000");
    }

    #[test]
    fn share_contains_recommendations_and_table() {
        let board = Board::from_quotes(
            "T4_SOUL",
            1,
            0,
            ServerId::Asia,
            BoardSource::Merged,
            2_000_000,
            vec![
                city("Thetford", Some(92), Some(83)),
                city("Martlock", Some(115), Some(64)),
                city("Brecilien", Some(67), Some(66)),
            ],
        );
        let text = format_share(&board, TaxConfig::premium(), 2_000_000);
        assert!(text.contains("T4_SOUL Q1 Normal \u{00b7} east"));
        assert!(text.contains("Buy order low = Martlock 64 (place 65)"));
        assert!(text.contains("Buy now       = Brecilien 67"));
        assert!(text.contains("Sell here     = Martlock 115"));
        assert!(text.contains("Best flip     = buy Brecilien 67 \u{2192} sell Martlock 115"));
        assert!(text.contains("City | Sell | Buy | Updated"));
        assert!(text.contains("Martlock | 115 | 64 |"));
    }

    #[test]
    fn share_handles_missing_data() {
        let board = Board::from_quotes(
            "T4_SOUL",
            1,
            0,
            ServerId::Asia,
            BoardSource::Aodp,
            2_000,
            vec![city("Thetford", None, None)],
        );
        let text = format_share(&board, TaxConfig::premium(), 2_000);
        assert!(text.contains("Buy order low = -"));
        assert!(text.contains("Best flip     = - (no profitable spread)"));
        assert!(text.contains("Thetford | - | - | -"));
    }

    #[test]
    fn share_uses_buy_order_bid_for_instant_flip() {
        let board = Board::from_quotes(
            "T4_SOUL",
            1,
            0,
            ServerId::Asia,
            BoardSource::Merged,
            2_000_000,
            vec![
                city("Thetford", Some(392), Some(300)),
                city("Caerleon", Some(170), Some(160)),
                city("Martlock", Some(400), Some(235)),
                city("Lymhurst", Some(250), Some(900)),
            ],
        );
        let text = format_share_with(&board, TaxConfig::premium(), 2_000_000, true);
        assert!(
            text.contains("Best flip     = buy Caerleon 170 \u{2192} sell Lymhurst 900"),
            "{text}"
        );
        let text = format_share_with(&board, TaxConfig::premium(), 2_000_000, false);
        assert!(text.contains("Best flip     = buy Caerleon 170 \u{2192} sell Martlock 400"));
    }

    #[test]
    fn age_buckets() {
        assert_eq!(age_of(Some(0), 5_000), "5s");
        assert_eq!(age_of(Some(0), 120_000), "2m");
        assert_eq!(age_of(Some(0), 7_200_000), "2h");
        assert_eq!(age_of(None, 0), "-");
    }
}
