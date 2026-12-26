//! Derive buy / sell / flip recommendations from a [`Board`](crate::Board).

use crate::board::{Board, CityQuote, TaxConfig};

/// A city and a price, with the observation time when known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CityPrice {
    pub city: String,
    pub price: i64,
    pub at: Option<i64>,
}

/// A buy-low / sell-high opportunity between two cities.
#[derive(Debug, Clone, PartialEq)]
pub struct Flip {
    pub buy_city: String,
    pub buy_price: i64,
    pub sell_city: String,
    pub sell_price: i64,
    /// Sell price minus buy price, before fees.
    pub gross: i64,
    /// Fees charged on the sale (setup fee + sales tax).
    pub fees: i64,
    /// Gross minus fees.
    pub net: i64,
    /// Net profit as a percentage of the buy price.
    pub margin_pct: f64,
}

/// The recommendations for a board.
///
/// - `buy_order`: cheapest city to place a *buy order* (lowest competing buy
///   order), with `buy_order_suggested` = that price + 1 to outbid.
/// - `instant_buy`: cheapest sell listing across cities (buy now, instantly).
/// - `sell`: city with the highest sell listing (list here).
/// - `flip`: buy at the cheapest listing, sell at the highest listing.
/// - `instant_flip`: buy the cheapest listing now and sell straight into the
///   highest buy order, so both legs fill immediately.
#[derive(Debug, Clone, Default)]
pub struct Recommendation {
    pub buy_order: Option<CityPrice>,
    pub buy_order_suggested: Option<i64>,
    pub instant_buy: Option<CityPrice>,
    pub sell: Option<CityPrice>,
    pub spread: Option<i64>,
    pub flip: Option<Flip>,
    pub instant_flip: Option<Flip>,
}

/// Pick the city for one recommendation.
///
/// The economic value still comes first (cheapest ask / cheapest buy order,
/// highest ask / highest bid), but **freshness breaks a price tie**: when two
/// cities show the same price the newer observation wins, and a city with no
/// timestamp loses to one with a timestamp. A stale city never wins a tie.
/// Among the best-priced cities the choice is the newest; the pick never
/// silently prefers a stale row over a fresh one at the same price.
fn pick_city(board: &Board, side: Side, prefer: std::cmp::Ordering) -> Option<CityPrice> {
    let candidates: Vec<(&CityQuote, i64, Option<i64>)> = board
        .quotes
        .iter()
        .filter_map(|entry| {
            let (price, at) = match side {
                Side::Ask => (entry.quote.cheapest_ask?, entry.quote.cheapest_ask_at),
                Side::Bid => (entry.quote.best_bid?, entry.quote.best_bid_at),
            };
            Some((entry, price, at))
        })
        .collect();
    let best_price = candidates
        .iter()
        .map(|(_, price, _)| *price)
        .reduce(|a, b| match prefer {
            std::cmp::Ordering::Less => a.min(b),
            _ => a.max(b),
        })?;
    let best = candidates
        .into_iter()
        .filter(|(_, price, _)| *price == best_price)
        .max_by_key(|(_, _, at)| at.unwrap_or(i64::MIN))?;
    Some(city_price(best.0, best.1, best.2))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Ask,
    Bid,
}

/// Compute recommendations for `board`, using `tax` for the flip net profit.
#[must_use]
pub fn analyze(board: &Board, tax: TaxConfig) -> Recommendation {
    let buy_order = pick_city(board, Side::Bid, std::cmp::Ordering::Less);

    let buy_order_suggested = buy_order.as_ref().map(|city| city.price + 1);

    let instant_buy = pick_city(board, Side::Ask, std::cmp::Ordering::Less);

    let sell = pick_city(board, Side::Ask, std::cmp::Ordering::Greater);

    let spread = match (&instant_buy, &sell) {
        (Some(buy), Some(sell)) => Some(sell.price - buy.price),
        _ => None,
    };

    let flip = build_flip(&instant_buy, &sell, tax);

    let highest_bid = pick_city(board, Side::Bid, std::cmp::Ordering::Greater);

    let instant_flip = build_flip(&instant_buy, &highest_bid, tax);

    Recommendation {
        buy_order,
        buy_order_suggested,
        instant_buy,
        sell,
        spread,
        flip,
        instant_flip,
    }
}

fn build_flip(buy: &Option<CityPrice>, sell: &Option<CityPrice>, tax: TaxConfig) -> Option<Flip> {
    let (Some(buy), Some(sell)) = (buy, sell) else {
        return None;
    };
    if buy.city == sell.city {
        return None;
    }
    let gross = sell.price - buy.price;
    let fees = tax.fee_on(sell.price);
    let net = gross - fees;
    let margin_pct = if buy.price > 0 {
        net as f64 / buy.price as f64 * 100.0
    } else {
        0.0
    };
    (net > 0).then(|| Flip {
        buy_city: buy.city.clone(),
        buy_price: buy.price,
        sell_city: sell.city.clone(),
        sell_price: sell.price,
        gross,
        fees,
        net,
        margin_pct,
    })
}

fn city_price(quote: &CityQuote, price: i64, at: Option<i64>) -> CityPrice {
    CityPrice {
        city: quote.city.clone(),
        price,
        at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::board::{BoardSource, Quote};
    use albion_rust_core::ServerId;

    fn city(name: &str, bid: Option<i64>, ask: Option<i64>) -> CityQuote {
        CityQuote {
            city: name.to_string(),
            location_id: String::new(),
            quote: Quote {
                best_bid: bid,
                best_bid_at: bid.map(|_| 1_000),
                cheapest_ask: ask,
                cheapest_ask_at: ask.map(|_| 1_000),
            },
        }
    }

    fn board(quotes: Vec<CityQuote>) -> Board {
        Board::from_quotes(
            "T4_SOUL",
            1,
            0,
            ServerId::Asia,
            BoardSource::Merged,
            2_000,
            quotes,
        )
    }

    #[test]
    fn picks_extremes() {
        let board = board(vec![
            city("Thetford", Some(80), Some(92)),
            city("Martlock", Some(64), Some(110)),
            city("Caerleon", Some(70), Some(69)),
        ]);
        let rec = analyze(&board, TaxConfig::premium());
        assert_eq!(rec.buy_order.as_ref().unwrap().city, "Martlock");
        assert_eq!(rec.buy_order_suggested, Some(65));
        assert_eq!(rec.instant_buy.as_ref().unwrap().city, "Caerleon");
        assert_eq!(rec.instant_buy.as_ref().unwrap().price, 69);
        assert_eq!(rec.sell.as_ref().unwrap().city, "Martlock");
        assert_eq!(rec.spread, Some(41));
    }

    #[test]
    fn flip_uses_buy_city_ask_and_sell_city_ask() {
        let board = board(vec![
            city("Thetford", Some(80), Some(92)),
            city("Martlock", Some(64), Some(110)),
        ]);
        let rec = analyze(&board, TaxConfig::premium());
        let flip = rec.flip.expect("flip");
        assert_eq!(flip.buy_city, "Thetford");
        assert_eq!(flip.buy_price, 92);
        assert_eq!(flip.sell_city, "Martlock");
        assert_eq!(flip.sell_price, 110);
        assert_eq!(flip.gross, 18);
        assert_eq!(flip.fees, 7); // 110 * 6.5% = 7.15 -> 7
        assert_eq!(flip.net, 11);
    }

    #[test]
    fn no_flip_when_same_city_or_negative() {
        let single = board(vec![city("Thetford", Some(80), Some(92))]);
        assert!(analyze(&single, TaxConfig::premium()).flip.is_none());

        // Fees exceed the spread: gross 2, fees on 100 = 7 -> net negative, no flip.
        let thin = board(vec![
            city("Thetford", Some(80), Some(98)),
            city("Martlock", Some(64), Some(100)),
        ]);
        assert!(analyze(&thin, TaxConfig::premium()).flip.is_none());
    }

    #[test]
    fn instant_flip_on_the_best_price_board_uses_the_bid_not_the_ask() {
        let board = board(vec![
            city("Brecilien", Some(7_503), Some(7_595)),
            city("Bridgewatch", Some(7_757), Some(8_998)),
            city("Caerleon", Some(6_505), Some(7_771)),
            city("Fort Sterling", Some(7_521), Some(9_975)),
            city("Lymhurst", Some(8_516), Some(9_927)),
            city("Martlock", Some(7_576), Some(8_187)),
            city("Thetford", Some(8_490), Some(9_840)),
        ]);
        let rec = analyze(&board, TaxConfig::premium());
        let flip = rec.instant_flip.expect("instant flip");
        assert_eq!(flip.buy_city, "Brecilien");
        assert_eq!(flip.buy_price, 7_595);
        assert_eq!(flip.sell_city, "Lymhurst");
        assert_eq!(flip.sell_price, 8_516);
        assert_eq!(flip.gross, 921);
        assert_eq!(flip.fees, 554); // 8516 * 6.5% = 553.54 -> 554
        assert_eq!(flip.net, 367);
    }

    #[test]
    fn instant_flip_buys_cheapest_ask_and_sells_into_highest_bid() {
        let board = board(vec![
            city("Thetford", Some(80), Some(92)),
            city("Martlock", Some(104), Some(110)),
        ]);
        let rec = analyze(&board, TaxConfig::premium());
        let flip = rec.instant_flip.expect("instant flip");
        assert_eq!(flip.buy_city, "Thetford");
        assert_eq!(flip.buy_price, 92);
        assert_eq!(flip.sell_city, "Martlock");
        assert_eq!(flip.sell_price, 104);
        assert_eq!(flip.gross, 12);
        assert_eq!(flip.fees, 7); // 104 * 6.5% = 6.76 -> 7
        assert_eq!(flip.net, 5);
    }

    #[test]
    fn instant_flip_needs_profitable_bid_spread() {
        let board = board(vec![
            city("Thetford", Some(80), Some(92)),
            city("Martlock", Some(64), Some(110)),
        ]);
        assert!(analyze(&board, TaxConfig::premium()).instant_flip.is_none());
    }

    #[test]
    fn empty_board_yields_nothing() {
        let rec = analyze(&board(vec![]), TaxConfig::premium());
        assert!(rec.buy_order.is_none());
        assert!(rec.instant_buy.is_none());
        assert!(rec.sell.is_none());
        assert!(rec.flip.is_none());
        assert!(rec.instant_flip.is_none());
        assert!(rec.spread.is_none());
    }
}
