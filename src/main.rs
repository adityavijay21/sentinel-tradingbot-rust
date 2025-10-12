
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Datelike, Local, NaiveTime, TimeZone, Timelike, Utc, Weekday};
use futures::{stream, StreamExt};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use reqwest::Client;
use rss::Channel;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{OnceCell, RwLock},
    time::{interval, timeout},
};
use tracing::{error, info, warn};
use shuttle_axum::ShuttleAxum;
use shuttle_runtime;

// ======================= Configuration =======================

const INITIAL_CAPITAL: f64 = 100_000.0;
const MAX_POSITION_SIZE: f64 = 0.15; 
const STOP_LOSS_PCT: f64 = 5.0;
const TAKE_PROFIT_PCT: f64 = 10.0; 
const MIN_CONFIDENCE: f64 = 0.65; // Minimum confidence to trade
const MAX_OPEN_POSITIONS: usize = 10; // Max concurrent positions
const SCAN_INTERVAL_SECS: u64 = 300; // Scan every 5 minutes during market hours

// ======================= Data Structures =======================

#[derive(Clone)]
struct AppState {
    http: Client,
    stocks_map: Arc<HashMap<String, Stock>>,
    stocks_vec: Arc<Vec<Stock>>,
    portfolio: Arc<RwLock<Portfolio>>,
    trade_history: Arc<RwLock<Vec<Trade>>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Portfolio {
    cash: f64,
    positions: HashMap<String, Position>,
    total_value: f64,
    initial_capital: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Position {
    symbol: String,
    short: String,
    name: String,
    quantity: i32,
    avg_buy_price: f64,
    current_price: f64,
    invested: f64,
    current_value: f64,
    pnl: f64,
    pnl_pct: f64,
    buy_timestamp: DateTime<Local>,
    stop_loss_price: f64,
    take_profit_price: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Trade {
    id: String,
    symbol: String,
    short: String,
    name: String,
    action: String, 
    quantity: i32,
    price: f64,
    value: f64,
    timestamp: DateTime<Local>,
    reason: String,
    pnl: Option<f64>,
    pnl_pct: Option<f64>,
}

#[derive(Clone, Serialize, Debug)]
struct TradingReport {
    portfolio_summary: PortfolioSummary,
    open_positions: Vec<Position>,
    recent_trades: Vec<Trade>,
    performance_metrics: PerformanceMetrics,
}

#[derive(Clone, Serialize, Debug)]
struct PortfolioSummary {
    total_value: f64,
    cash: f64,
    invested: f64,
    total_pnl: f64,
    total_pnl_pct: f64,
    num_positions: usize,
}

#[derive(Clone, Serialize, Debug)]
struct PerformanceMetrics {
    total_trades: usize,
    winning_trades: usize,
    losing_trades: usize,
    win_rate: f64,
    avg_profit_per_trade: f64,
    best_trade: Option<f64>,
    worst_trade: Option<f64>,
}


#[derive(Deserialize)]
pub struct InsightsParams {
    #[serde(default = "default_months")]
    months_history: u32,
}
fn default_months() -> u32 { 1 }

#[derive(Clone, Serialize, Debug)]
struct Headline { title: String, pub_date: String }

#[derive(Clone, Serialize, Debug)]
struct Macd { macd_line: f64, signal_line: f64, histogram: f64 }

#[derive(Clone, Serialize, Debug)]
struct BollingerBands { upper: f64, middle: f64, lower: f64 }

#[derive(Clone, Serialize, Debug)]
struct Stochastic { percent_k: f64, percent_d: f64 }

#[derive(Clone, Serialize, Debug)]
struct Technicals {
    rsi_14d: f64,
    macd: Macd,
    bollinger_bands: BollingerBands,
    stochastic: Stochastic,
}

#[derive(Clone, Serialize, Debug)]
struct Insight {
    rank: Option<u32>,
    symbol: String,
    short: String,
    name: String,
    signal: String,
    confidence: f64,
    explanation: String,
    last_price: f64,
    latest_change_pct: f64,
    predicted_change_pct: f64,
    predicted_price: f64,
    avg_sentiment: f64,
    headlines_sample: Vec<Headline>,
    technicals: Technicals,
}

#[derive(Clone, Debug, Deserialize)]
struct Stock { symbol: String, short: String, name: String }

#[derive(Debug, Deserialize)]
struct NseRecord {
    #[serde(rename = "SYMBOL")]
    symbol: String,
    #[serde(rename = "NAME OF COMPANY")]
    name: String,
}

// ======================= Market Hours Logic =======================

fn is_market_open() -> bool {
    let now = Local::now();
    
    if matches!(now.weekday(), Weekday::Sat | Weekday::Sun) {
        return false;
    }
    
    // Market hours
    let market_open = NaiveTime::from_hms_opt(9, 15, 0).unwrap();
    let market_close = NaiveTime::from_hms_opt(15, 30, 0).unwrap();
    let current_time = now.time();
    
    current_time >= market_open && current_time <= market_close
}

fn time_until_market_open() -> Option<Duration> {
    let now = Local::now();
    let market_open = NaiveTime::from_hms_opt(9, 15, 0).unwrap();
    
    let mut next_open = Local.from_local_datetime(
        &now.date_naive().and_time(market_open)
    ).unwrap();
    
    if now.time() >= market_open || matches!(now.weekday(), Weekday::Sat | Weekday::Sun) {
        next_open = next_open + chrono::Duration::days(1);
        while matches!(next_open.weekday(), Weekday::Sat | Weekday::Sun) {
            next_open = next_open + chrono::Duration::days(1);
        }
    }
    
    let duration = next_open.signed_duration_since(now);
    Some(Duration::from_secs(duration.num_seconds().max(0) as u64))
}

// ======================= Technical Analysis (From Original) =======================

fn positive_words() -> HashSet<&'static str> {
    ["gain", "up", "rise", "beats", "surge", "profit", "upgrade", "record", "boost", "growth", 
     "strong", "soar", "wins", "improve", "beat", "buyback", "expansion", "all-time", 
     "outperform", "bullish", "rally"].into_iter().collect()
}

fn negative_words() -> HashSet<&'static str> {
    ["fall", "drop", "loss", "miss", "weak", "downgrade", "decline", "plunge", "slump", 
     "warn", "losses", "cuts", "fraud", "lawsuit", "bearish", "crash"].into_iter().collect()
}

fn sentiment_score_for_headline_lexicon(headline: &str) -> f64 {
    let p = positive_words();
    let n = negative_words();
    let text = headline.to_lowercase();
    let mut pos = 0;
    let mut neg = 0;
    
    for token in text.split(|c: char| !c.is_alphanumeric()) {
        if p.contains(token) { pos += 1; } 
        else if n.contains(token) { neg += 1; }
    }
    
    let total = (pos + neg) as f64;
    if total == 0.0 { 0.0 } else { (pos - neg) as f64 / total }
}

fn calculate_ema(data: &[f64], period: usize) -> Vec<f64> {
    if data.is_empty() { return vec![]; }
    let mut emas = Vec::with_capacity(data.len());
    let multiplier = 2.0 / (period as f64 + 1.0);
    emas.push(data[0]);
    for price in data.iter().skip(1) {
        emas.push((price - emas.last().unwrap()) * multiplier + emas.last().unwrap());
    }
    emas
}

fn calculate_sma(data: &[f64], period: usize) -> Vec<f64> {
    if data.len() < period { return vec![]; }
    data.windows(period).map(|w| w.iter().sum::<f64>() / period as f64).collect()
}

fn calculate_rsi(data: &[f64], period: usize) -> f64 {
    if data.len() <= period { return 50.0; }
    let mut gains = 0.0;
    let mut losses = 0.0;
    
    for i in (data.len() - period)..data.len() {
        let diff = data[i] - data[i - 1];
        if diff > 0.0 { gains += diff; } 
        else { losses -= diff; }
    }
    
    if losses == 0.0 { 100.0 } 
    else {
        let rs = (gains / period as f64) / (losses / period as f64);
        100.0 - (100.0 / (1.0 + rs))
    }
}

fn calculate_macd(data: &[f64]) -> Macd {
    if data.len() < 26 {
        return Macd { macd_line: 0.0, signal_line: 0.0, histogram: 0.0 };
    }
    
    let ema12 = calculate_ema(data, 12);
    let ema26 = calculate_ema(data, 26);
    let macd_lines: Vec<f64> = ema12.iter().zip(ema26.iter()).map(|(a, b)| a - b).collect();
    let signal_lines = calculate_ema(&macd_lines, 9);
    
    let macd_line = macd_lines.last().copied().unwrap_or(0.0);
    let signal_line = signal_lines.last().copied().unwrap_or(0.0);
    
    Macd { macd_line, signal_line, histogram: macd_line - signal_line }
}

fn calculate_bollinger_bands(data: &[f64], period: usize) -> BollingerBands {
    if data.len() < period {
        return BollingerBands { upper: 0.0, middle: 0.0, lower: 0.0 };
    }
    
    let middle = data.iter().rev().take(period).sum::<f64>() / period as f64;
    let std_dev = {
        let slice = &data[data.len() - period..];
        let variance = slice.iter().map(|v| (v - middle).powi(2)).sum::<f64>() / period as f64;
        variance.sqrt()
    };
    
    BollingerBands {
        upper: middle + (std_dev * 2.0),
        middle,
        lower: middle - (std_dev * 2.0),
    }
}

fn calculate_stochastic(highs: &[f64], lows: &[f64], closes: &[f64], period: usize) -> Stochastic {
    if closes.len() < period {
        return Stochastic { percent_k: 50.0, percent_d: 50.0 };
    }
    
    let mut percent_ks = vec![];
    for i in (period - 1)..closes.len() {
        let range_h = &highs[i + 1 - period..=i];
        let range_l = &lows[i + 1 - period..=i];
        let highest_high = range_h.iter().fold(f64::NEG_INFINITY, |a, &b| a.max(b));
        let lowest_low = range_l.iter().fold(f64::INFINITY, |a, &b| a.min(b));
        
        let k = if highest_high == lowest_low {
            100.0
        } else {
            ((closes[i] - lowest_low) / (highest_high - lowest_low)) * 100.0
        };
        percent_ks.push(k);
    }
    
    let percent_k = percent_ks.last().copied().unwrap_or(50.0);
    let percent_d = calculate_sma(&percent_ks, 3).last().copied().unwrap_or(percent_k);
    
    Stochastic { percent_k, percent_d }
}

// ======================= Data Fetching =======================

async fn fetch_all_nse_stocks(http: &Client) -> anyhow::Result<Vec<Stock>> {
    let url = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv";
    info!("Fetching NSE stocks from official CSV...");
    
    let res = http.get(url)
        .header("User-Agent", "Mozilla/5.0")
        .send().await?.bytes().await?;

    let mut rdr = csv::Reader::from_reader(res.as_ref());
    let mut stocks = Vec::new();
    
    for result in rdr.deserialize() {
        let record: NseRecord = result?;
        stocks.push(Stock {
            name: record.name.trim().to_string(),
            short: record.symbol.trim().to_string(),
            symbol: format!("{}.NS", record.symbol.trim()),
        });
    }
    
    if stocks.len() < 1000 {
        return Err(anyhow::anyhow!("Insufficient stocks loaded: {}", stocks.len()));
    }
    
    info!("Successfully loaded {} NSE stocks", stocks.len());
    Ok(stocks)
}

async fn fetch_headlines_for_stock(
    http: &Client,
    stock_short: &str,
    months_history: u32
) -> anyhow::Result<Vec<Headline>> {
    let query = format!("{} stock india", stock_short);
    let url = format!(
        "https://news.google.com/rss/search?q={}&hl=en-IN&gl=IN&ceid=IN:en",
        utf8_percent_encode(&query, NON_ALPHANUMERIC)
    );
    
    let bytes = http.get(&url).send().await?.bytes().await?;
    let channel = Channel::read_from(&bytes[..])?;
    let cutoff = Utc::now() - chrono::Duration::days(i64::from(months_history) * 30);
    
    Ok(channel.items().iter().filter_map(|item| {
        if let Some(date_str) = item.pub_date() {
            if let Ok(date) = DateTime::parse_from_rfc2822(date_str) {
                if date.with_timezone(&Utc) < cutoff {
                    return None;
                }
            }
        }
        item.title().map(|title| Headline {
            title: title.to_string(),
            pub_date: item.pub_date().unwrap_or("").to_string(),
        })
    }).collect())
}

async fn analyze_stock(http: &Client, stock: &Stock, months_history: u32) -> anyhow::Result<Insight> {
    let headlines_f = fetch_headlines_for_stock(http, &stock.short, months_history);
    let chart_url = format!(
        "https://query1.finance.yahoo.com/v8/finance/chart/{}?range=6mo&interval=1d",
        stock.symbol
    );
    let chart_f = http.get(&chart_url).send();
    
    let (headlines_res, chart_res) = tokio::join!(headlines_f, chart_f);
    let headlines = headlines_res.unwrap_or_default();
    
    let jsonv = chart_res?.json::<serde_json::Value>().await?;
    let result = jsonv.pointer("/chart/result/0")
        .ok_or_else(|| anyhow::anyhow!("Missing chart data for {}", stock.symbol))?;
    let indicators = result.pointer("/indicators/quote/0")
        .ok_or_else(|| anyhow::anyhow!("Missing indicators for {}", stock.symbol))?;
    
    let closes: Vec<f64> = indicators.get("close")
        .and_then(|v| v.as_array())
        .unwrap_or(&vec![])
        .iter()
        .filter_map(|v| v.as_f64())
        .collect();
    let highs: Vec<f64> = indicators.get("high")
        .and_then(|v| v.as_array())
        .unwrap_or(&vec![])
        .iter()
        .filter_map(|v| v.as_f64())
        .collect();
    let lows: Vec<f64> = indicators.get("low")
        .and_then(|v| v.as_array())
        .unwrap_or(&vec![])
        .iter()
        .filter_map(|v| v.as_f64())
        .collect();
    
    if closes.len() < 26 {
        return Err(anyhow::anyhow!("Not enough historical data for {}", stock.symbol));
    }
    
    let last_price = *closes.last().unwrap();
    let prev_close = closes.get(closes.len().saturating_sub(2)).copied().unwrap_or(last_price);
    let latest_change_pct = if prev_close != 0.0 {
        (last_price - prev_close) / prev_close * 100.0
    } else {
        0.0
    };
    
    let technicals = Technicals {
        rsi_14d: calculate_rsi(&closes, 14),
        macd: calculate_macd(&closes),
        bollinger_bands: calculate_bollinger_bands(&closes, 20),
        stochastic: calculate_stochastic(&highs, &lows, &closes, 14),
    };
    
    let scores: Vec<f64> = headlines.iter()
        .map(|h| sentiment_score_for_headline_lexicon(&h.title))
        .collect();
    let avg_sentiment = if scores.is_empty() {
        0.0
    } else {
        scores.iter().sum::<f64>() / scores.len() as f64
    };
    
    let sentiment_factor = avg_sentiment * 1.5;
    let rsi_factor = (50.0 - technicals.rsi_14d) * -0.025;
    let macd_factor = (technicals.macd.histogram * 10.0).clamp(-0.5, 0.5);
    let predicted_change_pct = (sentiment_factor + rsi_factor + macd_factor).clamp(-7.5, 7.5);
    let predicted_price = last_price * (1.0 + predicted_change_pct / 100.0);
    
    let signal = if predicted_change_pct >= 0.75 {
        "BUY"
    } else if predicted_change_pct <= -0.75 {
        "SELL"
    } else {
        "HOLD"
    };
    
    let confidence = (avg_sentiment.abs() * 0.5 + (predicted_change_pct.abs() / 5.0) * 0.5).min(1.0);
    
    let explanation = {
        let sent = if avg_sentiment > 0.2 {
            "Positive news sentiment"
        } else if avg_sentiment < -0.2 {
            "Negative"
        } else {
            "Neutral"
        };
        let rsi = if technicals.rsi_14d > 70.0 {
            "overbought"
        } else if technicals.rsi_14d < 30.0 {
            "oversold"
        } else {
            "neutral"
        };
        let trend = if technicals.macd.histogram > 0.0 {
            "upward momentum"
        } else {
            "downward momentum"
        };
        format!("{} sentiment. RSI ({:.1}) is {}. MACD indicates {}.", sent, technicals.rsi_14d, rsi, trend)
    };
    
    Ok(Insight {
        rank: None,
        symbol: stock.symbol.clone(),
        short: stock.short.clone(),
        name: stock.name.clone(),
        signal: signal.to_string(),
        confidence: (confidence * 100.0).round() / 100.0,
        explanation,
        last_price: (last_price * 100.0).round() / 100.0,
        latest_change_pct: (latest_change_pct * 100.0).round() / 100.0,
        predicted_change_pct: (predicted_change_pct * 100.0).round() / 100.0,
        predicted_price: (predicted_price * 100.0).round() / 100.0,
        avg_sentiment: (avg_sentiment * 100.0).round() / 100.0,
        headlines_sample: headlines,
        technicals,
    })
}

// ======================= Trading Logic =======================

async fn execute_buy(
    portfolio: &mut Portfolio,
    trade_history: &mut Vec<Trade>,
    insight: &Insight,
) -> Option<Trade> {
    let max_investment = portfolio.total_value * MAX_POSITION_SIZE;
    let price = insight.last_price;
    let quantity = (max_investment / price).floor() as i32;
    let investment = quantity as f64 * price;
    
    if investment > portfolio.cash || quantity == 0 {
        return None;
    }
    
    portfolio.cash -= investment;
    
    let position = Position {
        symbol: insight.symbol.clone(),
        short: insight.short.clone(),
        name: insight.name.clone(),
        quantity,
        avg_buy_price: price,
        current_price: price,
        invested: investment,
        current_value: investment,
        pnl: 0.0,
        pnl_pct: 0.0,
        buy_timestamp: Local::now(),
        stop_loss_price: price * (1.0 - STOP_LOSS_PCT / 100.0),
        take_profit_price: price * (1.0 + TAKE_PROFIT_PCT / 100.0),
    };
    
    portfolio.positions.insert(insight.short.clone(), position);
    
    let trade = Trade {
        id: format!("T{}", trade_history.len() + 1),
        symbol: insight.symbol.clone(),
        short: insight.short.clone(),
        name: insight.name.clone(),
        action: "BUY".to_string(),
        quantity,
        price,
        value: investment,
        timestamp: Local::now(),
        reason: format!("Signal: {} | Confidence: {:.0}% | {}", 
                       insight.signal, insight.confidence * 100.0, insight.explanation),
        pnl: None,
        pnl_pct: None,
    };
    
    info!("🟢 BUY: {} x{} @ ₹{:.2} = ₹{:.2}", 
          insight.short, quantity, price, investment);
    
    Some(trade)
}

async fn execute_sell(
    portfolio: &mut Portfolio,
    trade_history: &mut Vec<Trade>,
    short: &str,
    current_price: f64,
    reason: String,
) -> Option<Trade> {
    if let Some(position) = portfolio.positions.remove(short) {
        let proceeds = position.quantity as f64 * current_price;
        portfolio.cash += proceeds;
        
        let pnl = proceeds - position.invested;
        let pnl_pct = (pnl / position.invested) * 100.0;
        
        let trade = Trade {
            id: format!("T{}", trade_history.len() + 1),
            symbol: position.symbol.clone(),
            short: position.short.clone(),
            name: position.name.clone(),
            action: "SELL".to_string(),
            quantity: position.quantity,
            price: current_price,
            value: proceeds,
            timestamp: Local::now(),
            reason,
            pnl: Some(pnl),
            pnl_pct: Some(pnl_pct),
        };
        
        info!("🔴 SELL: {} x{} @ ₹{:.2} = ₹{:.2} | P&L: ₹{:.2} ({:.2}%)", 
              position.short, position.quantity, current_price, proceeds, pnl, pnl_pct);
        
        Some(trade)
    } else {
        None
    }
}

fn update_portfolio_value(portfolio: &mut Portfolio) {
    let invested: f64 = portfolio.positions.values().map(|p| p.current_value).sum();
    portfolio.total_value = portfolio.cash + invested;
}

async fn trading_loop(state: Arc<AppState>) {
    let mut scan_timer = interval(Duration::from_secs(SCAN_INTERVAL_SECS));
    
    loop {
        scan_timer.tick().await;
        
        if !is_market_open() {
            if let Some(wait_duration) = time_until_market_open() {
                info!("⏸️  Market closed. Next trading session in {:?}", wait_duration);
                tokio::time::sleep(Duration::from_secs(3600)).await; 
                continue;
            }
        }
        
        info!("🔍 Starting market scan...");
        
        let concurrency_limit = 20;
        let mut insights: Vec<Insight> = stream::iter(state.stocks_vec.as_ref().iter().take(200).cloned())
            .map(|stock| {
                let http = state.http.clone();
                tokio::spawn(async move {
                    match timeout(Duration::from_secs(20), analyze_stock(&http, &stock, 1)).await {
                        Ok(Ok(ins)) => Some(ins),
                        _ => None,
                    }
                })
            })
            .buffer_unordered(concurrency_limit)
            .filter_map(|res| async { res.ok().flatten() })
            .collect()
            .await;
        
        insights.sort_by(|a, b| b.predicted_change_pct.partial_cmp(&a.predicted_change_pct).unwrap());
        
        let mut portfolio = state.portfolio.write().await;
        let mut trade_history = state.trade_history.write().await;
        
        for insight in &insights {
            if let Some(pos) = portfolio.positions.get_mut(&insight.short) {
                pos.current_price = insight.last_price;
                pos.current_value = pos.quantity as f64 * insight.last_price;
                pos.pnl = pos.current_value - pos.invested;
                pos.pnl_pct = (pos.pnl / pos.invested) * 100.0;
            }
        }
        
        let positions_to_check: Vec<_> = portfolio.positions.keys().cloned().collect();
        for short in positions_to_check {
            if let Some(pos) = portfolio.positions.get(&short) {
                let current_price = pos.current_price;
                let should_sell = current_price <= pos.stop_loss_price 
                    || current_price >= pos.take_profit_price;
                
                if should_sell {
                    let reason = if current_price <= pos.stop_loss_price {
                        format!("Stop-loss triggered at ₹{:.2}", current_price)
                    } else {
                        format!("Take-profit triggered at ₹{:.2}", current_price)
                    };
                    
                    if let Some(trade) = execute_sell(
                        &mut portfolio,
                        &mut trade_history,
                        &short,
                        current_price,
                        reason,
                    ).await {
                        trade_history.push(trade);
                    }
                }
            }
        }
        
        if portfolio.positions.len() < MAX_OPEN_POSITIONS {
            for insight in insights.iter().take(10) {
                if insight.signal == "BUY" 
                    && insight.confidence >= MIN_CONFIDENCE 
                    && !portfolio.positions.contains_key(&insight.short) 
                {
                    if let Some(trade) = execute_buy(&mut portfolio, &mut trade_history, insight).await {
                        trade_history.push(trade);
                        
                        if portfolio.positions.len() >= MAX_OPEN_POSITIONS {
                            break;
                        }
                    }
                }
            }
        }
        
        update_portfolio_value(&mut portfolio);
        
        info!("📊 Portfolio Value: ₹{:.2} | Cash: ₹{:.2} | Positions: {} | P&L: ₹{:.2} ({:.2}%)",
              portfolio.total_value,
              portfolio.cash,
              portfolio.positions.len(),
              portfolio.total_value - portfolio.initial_capital,
              ((portfolio.total_value - portfolio.initial_capital) / portfolio.initial_capital) * 100.0
        );
    }
}

// ======================= HTTP Handlers =======================

async fn handler_health() -> impl IntoResponse {
    (StatusCode::OK, "Trading Bot Active")
}

async fn handler_portfolio(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let portfolio = state.portfolio.read().await;
    Json(portfolio.clone())
}

async fn handler_report(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let portfolio = state.portfolio.read().await;
    let trade_history = state.trade_history.read().await;
    
    let total_pnl = portfolio.total_value - portfolio.initial_capital;
    let total_pnl_pct = (total_pnl / portfolio.initial_capital) * 100.0;
    
    let portfolio_summary = PortfolioSummary {
        total_value: (portfolio.total_value * 100.0).round() / 100.0,
        cash: (portfolio.cash * 100.0).round() / 100.0,
        invested: portfolio.positions.values().map(|p| p.invested).sum::<f64>(),
        total_pnl: (total_pnl * 100.0).round() / 100.0,
        total_pnl_pct: (total_pnl_pct * 100.0).round() / 100.0,
        num_positions: portfolio.positions.len(),
    };
    
    let mut open_positions: Vec<Position> = portfolio.positions.values().cloned().collect();
    open_positions.sort_by(|a, b| b.pnl_pct.partial_cmp(&a.pnl_pct).unwrap());
    
    let mut recent_trades: Vec<Trade> = trade_history.iter().rev().take(50).cloned().collect();
    
    let closed_trades: Vec<&Trade> = trade_history.iter()
        .filter(|t| t.action == "SELL")
        .collect();
    
    let winning_trades = closed_trades.iter()
        .filter(|t| t.pnl.unwrap_or(0.0) > 0.0)
        .count();
    
    let losing_trades = closed_trades.iter()
        .filter(|t| t.pnl.unwrap_or(0.0) <= 0.0)
        .count();
    
    let win_rate = if closed_trades.len() > 0 {
        (winning_trades as f64 / closed_trades.len() as f64) * 100.0
    } else {
        0.0
    };
    
    let avg_profit_per_trade = if closed_trades.len() > 0 {
        closed_trades.iter().map(|t| t.pnl.unwrap_or(0.0)).sum::<f64>() / closed_trades.len() as f64
    } else {
        0.0
    };
    
    let best_trade = closed_trades.iter()
        .map(|t| t.pnl.unwrap_or(0.0))
        .max_by(|a, b| a.partial_cmp(b).unwrap());
    
    let worst_trade = closed_trades.iter()
        .map(|t| t.pnl.unwrap_or(0.0))
        .min_by(|a, b| a.partial_cmp(b).unwrap());
    
    let performance_metrics = PerformanceMetrics {
        total_trades: trade_history.len(),
        winning_trades,
        losing_trades,
        win_rate: (win_rate * 100.0).round() / 100.0,
        avg_profit_per_trade: (avg_profit_per_trade * 100.0).round() / 100.0,
        best_trade,
        worst_trade,
    };
    
    let report = TradingReport {
        portfolio_summary,
        open_positions,
        recent_trades,
        performance_metrics,
    };
    
    Json(report)
}

async fn handler_trades(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let trade_history = state.trade_history.read().await;
    Json(trade_history.clone())
}

async fn handler_market_status() -> impl IntoResponse {
    let is_open = is_market_open();
    let time_until_open = if !is_open {
        time_until_market_open()
    } else {
        None
    };
    
    Json(serde_json::json!({
        "market_open": is_open,
        "current_time": Local::now().to_rfc3339(),
        "time_until_open_seconds": time_until_open.map(|d| d.as_secs()),
    }))
}

async fn handler_single_insight(
    Path(symbol): Path<String>,
    Query(params): Query<InsightsParams>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let short_symbol = symbol.to_uppercase();
    if let Some(stock) = state.stocks_map.get(&short_symbol) {
        let months_history = params.months_history.clamp(1, 12);
        match analyze_stock(&state.http, stock, months_history).await {
            Ok(insight) => (StatusCode::OK, Json(insight)).into_response(),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        }
    } else {
        (StatusCode::NOT_FOUND, "Stock symbol not found").into_response()
    }
}

async fn handler_force_buy(
    Path(symbol): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let short_symbol = symbol.to_uppercase();
    
    if let Some(stock) = state.stocks_map.get(&short_symbol) {
        match analyze_stock(&state.http, stock, 1).await {
            Ok(insight) => {
                let mut portfolio = state.portfolio.write().await;
                let mut trade_history = state.trade_history.write().await;
                
                if let Some(trade) = execute_buy(&mut portfolio, &mut trade_history, &insight).await {
                    trade_history.push(trade.clone());
                    update_portfolio_value(&mut portfolio);
                    (StatusCode::OK, Json(trade)).into_response()
                } else {
                    (StatusCode::BAD_REQUEST, "Insufficient funds or invalid quantity").into_response()
                }
            }
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        }
    } else {
        (StatusCode::NOT_FOUND, "Stock symbol not found").into_response()
    }
}

async fn handler_force_sell(
    Path(symbol): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let short_symbol = symbol.to_uppercase();
    
    let mut portfolio = state.portfolio.write().await;
    let mut trade_history = state.trade_history.write().await;
    
    if let Some(position) = portfolio.positions.get(&short_symbol) {
        let current_price = position.current_price;
        
        if let Some(trade) = execute_sell(
            &mut portfolio,
            &mut trade_history,
            &short_symbol,
            current_price,
            "Manual sell".to_string(),
        ).await {
            trade_history.push(trade.clone());
            update_portfolio_value(&mut portfolio);
            (StatusCode::OK, Json(trade)).into_response()
        } else {
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to execute sell").into_response()
        }
    } else {
        (StatusCode::NOT_FOUND, "Position not found").into_response()
    }
}

// ======================= Initialization =======================

static APP_STATE: OnceCell<Arc<AppState>> = OnceCell::const_new();

async fn init_app_state() -> Arc<AppState> {
    info!("🚀 Initializing paper trading bot...");
    
    let http = Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent("nse-paper-trading-bot/1.0")
        .build()
        .unwrap();
    
    let all_stocks = match fetch_all_nse_stocks(&http).await {
        Ok(list) => list,
        Err(e) => {
            error!("Could not fetch NSE stock list: {:?}. Using empty list.", e);
            vec![]
        }
    };
    
    let portfolio = Portfolio {
        cash: INITIAL_CAPITAL,
        positions: HashMap::new(),
        total_value: INITIAL_CAPITAL,
        initial_capital: INITIAL_CAPITAL,
    };
    
    let state = Arc::new(AppState {
        http,
        stocks_map: Arc::new(all_stocks.iter().map(|s| (s.short.clone(), s.clone())).collect()),
        stocks_vec: Arc::new(all_stocks),
        portfolio: Arc::new(RwLock::new(portfolio)),
        trade_history: Arc::new(RwLock::new(Vec::new())),
    });
    
    info!("✅ Initialization complete. Starting trading loop...");
    
    state
}

// ======================= Main =======================

#[shuttle_runtime::main]
async fn main() -> ShuttleAxum {
    info!("🤖 NSE Paper Trading Bot Starting...");
    info!("💰 Initial Capital: ₹{:.2}", INITIAL_CAPITAL);
    info!("📊 Max Position Size: {:.0}%", MAX_POSITION_SIZE * 100.0);
    info!("🛑 Stop Loss: {:.0}%", STOP_LOSS_PCT);
    info!("🎯 Take Profit: {:.0}%", TAKE_PROFIT_PCT);
    
    let state = APP_STATE.get_or_init(init_app_state).await.clone();
    
    let trading_state = state.clone();
    tokio::spawn(async move {
        trading_loop(trading_state).await;
    });
    
    let app = Router::new()
        .route("/health", get(handler_health))
        .route("/portfolio", get(handler_portfolio))
        .route("/report", get(handler_report))
        .route("/trades", get(handler_trades))
        .route("/market-status", get(handler_market_status))
        .route("/insight/{symbol}", get(handler_single_insight))
        .route("/buy/{symbol}", post(handler_force_buy))
        .route("/sell/{symbol}", post(handler_force_sell))
        .with_state(state);
    
    info!("🌐 Server ready");
    info!("📡 Endpoints:");
    info!("  GET  /health          - Health check");
    info!("  GET  /portfolio       - Current portfolio");
    info!("  GET  /report          - Detailed trading report");
    info!("  GET  /trades          - All trade history");
    info!("  GET  /market-status   - Market open/close status");
    info!("  GET  /insight/{{symbol}} - Analyze specific stock");
    info!("  POST /buy/{{symbol}}    - Force buy a stock");
    info!("  POST /sell/{{symbol}}   - Force sell a stock");
    
    Ok(app.into())
}