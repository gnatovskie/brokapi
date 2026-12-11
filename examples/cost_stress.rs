//! Cost-stress preset: how much slippage a strategy absorbs before PF crosses 1, plus a
//! bootstrap lower bound, and the partial-fill / replace semantics (S2a/S2b). Metrics live
//! HERE, in the contributor's example, not in the library (maintainer boundary).
//! Run: `cargo run --example cost_stress`; test: `cargo test --test examples cost_stress`.
//! Nothing touches network or money.
#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use brokapi::bybit::limits::default_limits;
use brokapi::bybit::protocol::config::BybitConfig;
use brokapi::bybit::{UserDataConfig, UserDataConnector};
use brokapi::core::{
    ClientOrderId, Decimal, Envelope, Event, ExecutionSource, OrderExecutor, OrderType,
    PlaceOrderRequest, Price, Qty, ReplaceOrderRequest, Side, dec,
};
use brokapi::runtime::BrokerLimiter;
use brokapi_mocks::bybit::{DEFAULT_KEY, MockOptions, MockServer, SECRET};
use tokio::sync::mpsc;

fn f(d: &Decimal) -> f64 {
    d.to_string().parse().unwrap()
}

#[derive(Debug, Clone, Copy)]
pub struct GridRow {
    pub bps: f64,
    pub pf: f64,
    pub n: usize,
    pub ci_lo: f64,
}
#[derive(Debug)]
pub struct StressReport {
    pub grid: Vec<GridRow>,
    pub break_even_bps: Option<f64>,
    pub s2a_vwap_ok: bool,
    pub s2b_amend_ok: bool,
}

fn pf(net: &[f64]) -> f64 {
    let w: f64 = net.iter().filter(|x| **x > 0.0).sum();
    let l: f64 = net.iter().filter(|x| **x <= 0.0).map(|x| -x).sum();
    if l == 0.0 { f64::INFINITY } else { w / l }
}
fn ci_lo(net: &[f64], reps: usize, seed: u64) -> f64 {
    let mut s = seed;
    let n = net.len();
    let mut buf = vec![0.0; n];
    let mut samples = Vec::with_capacity(reps);
    for _ in 0..reps {
        for item in buf.iter_mut() {
            s = s
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            *item = net[(s >> 33) as usize % n];
        }
        samples.push(pf(&buf));
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    samples[reps / 20]
}

async fn start() -> (
    Arc<MockOptions>,
    MockServer,
    UserDataConnector,
    mpsc::Receiver<Envelope>,
) {
    let opts = Arc::new(MockOptions::default());
    let server = MockServer::start(Arc::clone(&opts)).await;
    let mut limits = default_limits();
    for b in limits.buckets.values_mut() {
        b.burst = b.burst.max(1000);
    }
    let (tx, rx) = mpsc::channel(256);
    let cfg = BybitConfig::for_mock(DEFAULT_KEY, SECRET, &server.http_base);
    let ud = UserDataConnector::start(
        UserDataConfig::new(cfg, "cost-stress"),
        BrokerLimiter::new(&limits),
        tx,
    )
    .await
    .expect("ud start");
    ud.reconcile(&[]).await.expect("reconcile");
    ud.subscribe_order_state().await.expect("sub order");
    ud.subscribe_executions().await.expect("sub exec");
    brokapi_mocks::time::wait_until("private socket up", || opts.event_sockets() > 0).await;
    (opts, server, ud, rx)
}

/// Volume-weighted fill price, filled qty and commission from Execution events of one cid.
async fn fills_for(
    rx: &mut mpsc::Receiver<Envelope>,
    cid: ClientOrderId,
    want: f64,
) -> (f64, f64, f64) {
    let (mut val, mut q, mut comm) = (0.0, 0.0, 0.0);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while q < want {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(env)) => {
                if let Event::Execution(e) = env.payload
                    && e.cid == Some(cid)
                {
                    let p = f(&e.price.decimal());
                    let n = f(&e.qty.decimal());
                    val += p * n;
                    q += n;
                    comm += f(&e.commission.decimal());
                }
            }
            _ => break,
        }
    }
    (if q > 0.0 { val / q } else { 0.0 }, q, comm)
}

async fn one_trade(
    ud: &UserDataConnector,
    server: &MockServer,
    rx: &mut mpsc::Receiver<Envelope>,
    lose: bool,
    bps: f64,
) -> f64 {
    let id = brokapi::bybit::util::instrument_id("MOCKUSDT", "linear");
    let slip = Decimal::from_f64_retain(bps / 10000.0).unwrap();
    let entry = (dec!(100) * (Decimal::ONE - slip)).round_dp(6);
    let exit = ((if lose { dec!(100.5) } else { dec!(99.7) }) * (Decimal::ONE + slip)).round_dp(6);
    let c1 = ClientOrderId::new_v4();
    ud.place(PlaceOrderRequest {
        cid: c1,
        instrument: id.clone(),
        side: Side::Sell,
        order_type: OrderType::Market,
        qty: Qty::from(dec!(10)),
        price: None,
    })
    .await
    .expect("place entry");
    server.fill(
        &c1.hyphenated().to_string(),
        Qty::from(dec!(10)),
        Price::new(entry),
    );
    let (ev, _, ec) = fills_for(rx, c1, 10.0).await;
    let c2 = ClientOrderId::new_v4();
    ud.place(PlaceOrderRequest {
        cid: c2,
        instrument: id,
        side: Side::Buy,
        order_type: OrderType::Market,
        qty: Qty::from(dec!(10)),
        price: None,
    })
    .await
    .expect("place exit");
    server.fill(
        &c2.hyphenated().to_string(),
        Qty::from(dec!(10)),
        Price::new(exit),
    );
    let (xv, _, xc) = fills_for(rx, c2, 10.0).await;
    ((ev - xv) * 10.0 - (ec + xc)) / 20.0 // risk = 2$ per unit * 10 units
}

pub async fn run() -> StressReport {
    let (_opts, server, ud, mut rx) = start().await;
    let mut grid = Vec::new();
    for bps in [0.0, 2.0, 5.0, 10.0] {
        let mut net = Vec::new();
        for k in 0..20 {
            net.push(one_trade(&ud, &server, &mut rx, k % 4 == 3, bps).await);
        }
        grid.push(GridRow {
            bps,
            pf: pf(&net),
            n: net.len(),
            ci_lo: ci_lo(&net, 2000, 7),
        });
    }
    let mut break_even = None;
    for w in grid.windows(2) {
        if w[0].pf >= 1.0 && w[1].pf < 1.0 {
            break_even =
                Some(w[0].bps + (w[1].bps - w[0].bps) * (w[0].pf - 1.0) / (w[0].pf - w[1].pf));
        }
    }
    // S2a: two fills at different prices, no amend -> VWAP must be volume-weighted.
    let id = brokapi::bybit::util::instrument_id("MOCKUSDT", "linear");
    let c = ClientOrderId::new_v4();
    ud.place(PlaceOrderRequest {
        cid: c,
        instrument: id.clone(),
        side: Side::Sell,
        order_type: OrderType::Limit,
        qty: Qty::from(dec!(10)),
        price: Some(Price::new(dec!(99.9))),
    })
    .await
    .expect("s2a place");
    server.fill(
        &c.hyphenated().to_string(),
        Qty::from(dec!(4)),
        Price::new(dec!(99.9)),
    );
    server.fill(
        &c.hyphenated().to_string(),
        Qty::from(dec!(6)),
        Price::new(dec!(100.1)),
    );
    let (vwap, q, _) = fills_for(&mut rx, c, 10.0).await;
    let s2a_vwap_ok = q == 10.0 && (vwap - 100.02).abs() < 1e-6;
    // S2b: partial fill, then amend the remainder in place (same cid, exchange semantics);
    // shared replace stays Unsupported on Bybit and is asserted as such.
    let c3 = ClientOrderId::new_v4();
    ud.place(PlaceOrderRequest {
        cid: c3,
        instrument: id.clone(),
        side: Side::Sell,
        order_type: OrderType::Limit,
        qty: Qty::from(dec!(10)),
        price: Some(Price::new(dec!(99.9))),
    })
    .await
    .expect("s2b place");
    server.fill(
        &c3.hyphenated().to_string(),
        Qty::from(dec!(4)),
        Price::new(dec!(99.9)),
    );
    let (v1, q1, _) = fills_for(&mut rx, c3, 4.0).await;
    let raw = ud.raw();
    let c3s = c3.hyphenated().to_string();
    let amend = raw
        .call_command("AmendOrder", |http| async move {
            http.amend_order(&brokapi::bybit::protocol::http::models::AmendOrderRequest {
                category: "linear".into(),
                symbol: "MOCKUSDT".into(),
                order_link_id: Some(c3s.clone()),
                price: Some("100.2".parse().unwrap()),
                ..Default::default()
            })
            .await
        })
        .await;
    let link = c3.hyphenated().to_string();
    let price_reached = match raw
        .call("GetOpenOrders", |http| async move {
            http.get_open_orders(
                "linear",
                Some("MOCKUSDT"),
                None,
                None,
                Some(&link),
                10,
                None,
            )
            .await
        })
        .await
    {
        Ok(page) => page
            .list
            .iter()
            .any(|o| o.price.is_some_and(|p| (f(&p) - 100.2).abs() < 1e-9)),
        Err(_) => false,
    };
    let mut s2b_amend_ok = amend.is_ok() && price_reached;
    if s2b_amend_ok {
        server.fill(
            &c3.hyphenated().to_string(),
            Qty::from(dec!(6)),
            Price::new(dec!(100.2)),
        );
        let (v2, q2, _) = fills_for(&mut rx, c3, 6.0).await;
        let combined = (q1 * v1 + q2 * v2) / (q1 + q2);
        let c4 = ClientOrderId::new_v4();
        let rep = ud
            .replace(ReplaceOrderRequest {
                cid: c4,
                original_cid: c3,
                qty: Some(Qty::from(dec!(6))),
                price: Some(Price::new(dec!(100.2))),
            })
            .await;
        let unsupported = matches!(rep, Err(brokapi::core::Error::Unsupported { .. }));
        s2b_amend_ok = q1 == 4.0
            && q2 == 6.0
            && (combined - 100.08).abs() < 1e-6
            && unsupported
            && price_reached;
    }
    StressReport {
        grid,
        break_even_bps: break_even,
        s2a_vwap_ok,
        s2b_amend_ok,
    }
}

#[tokio::main]
async fn main() {
    let r = run().await;
    for g in &r.grid {
        eprintln!(
            "bps={} PF={:.2} n={} ci_lo={:.2}",
            g.bps, g.pf, g.n, g.ci_lo
        );
    }
    eprintln!(
        "break_even={:?} s2a={} s2b={}",
        r.break_even_bps, r.s2a_vwap_ok, r.s2b_amend_ok
    );
    let s5 = run_s5().await;
    eprintln!("s5 ok={} {s5:?}", s5.ok());
}

// ---- S5 (increment 2): socket cut -> Reconnected -> reconcile. Metrics stay in the example. ----
#[derive(Debug)]
pub struct S5Report {
    /// Distinct private subscriptions that reported `Reconnected` after each cut.
    pub reconnected_subs: usize,
    /// Reconcile after a quiet cut confirms the resting order, nothing closed or foreign.
    pub confirmed_ok: bool,
    /// A cid the broker never saw lands in `closed_offline`; the resting order is `foreign`.
    pub ghost_ok: bool,
    /// A fill after the reconnect arrives as an event.
    pub fill_after_cut_ok: bool,
    /// No `Execution` event while the socket is down.
    pub offline_silent: bool,
    /// After `Reconnected`, reconcile puts the order filled while offline in `closed_offline`.
    pub offline_closed: bool,
    /// Fill history holds exactly one fill of that order.
    pub offline_history_ok: bool,
    /// Reconnecting does not replay or invent an `Execution` for that fill.
    pub offline_no_invented: bool,
}

impl S5Report {
    pub fn ok(&self) -> bool {
        self.reconnected_subs >= 2
            && self.confirmed_ok
            && self.ghost_ok
            && self.fill_after_cut_ok
            && self.offline_silent
            && self.offline_closed
            && self.offline_history_ok
            && self.offline_no_invented
    }
}

async fn place_resting(ud: &UserDataConnector) -> ClientOrderId {
    let c = ClientOrderId::new_v4();
    ud.place(PlaceOrderRequest {
        cid: c,
        instrument: brokapi::bybit::util::instrument_id("MOCKUSDT", "linear"),
        side: Side::Sell,
        order_type: OrderType::Limit,
        qty: Qty::from(dec!(10)),
        price: Some(Price::new(dec!(99.9))),
    })
    .await
    .expect("s5 place");
    c
}

/// Reads events until `want` distinct subscriptions report `Reconnected`, counting the
/// `Execution` events of `cid` seen meanwhile.
async fn wait_reconnected(
    rx: &mut mpsc::Receiver<Envelope>,
    want: usize,
    cid: ClientOrderId,
) -> (usize, usize) {
    let mut subs = Vec::new();
    let mut execs = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while subs.len() < want {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(env)) => match env.payload {
                Event::Reconnected { sub, .. } if !subs.contains(&sub) => subs.push(sub),
                Event::Execution(e) if e.cid == Some(cid) => execs += 1,
                _ => {}
            },
            _ => break,
        }
    }
    (subs.len(), execs)
}

/// Counts the `Execution` events of `cid` that arrive within `ms`.
async fn execs_within(rx: &mut mpsc::Receiver<Envelope>, cid: ClientOrderId, ms: u64) -> usize {
    let mut n = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
    while let Ok(Some(env)) = tokio::time::timeout_at(deadline, rx.recv()).await {
        if let Event::Execution(e) = env.payload
            && e.cid == Some(cid)
        {
            n += 1;
        }
    }
    n
}

pub async fn run_s5() -> S5Report {
    use std::sync::atomic::Ordering;
    let (opts, server, ud, mut rx) = start().await;

    // Quiet cut: nothing happens while the socket is down.
    let c = place_resting(&ud).await;
    server.cut_event_sockets();
    let (subs_quiet, _) = wait_reconnected(&mut rx, 2, c).await;
    let report = ud.reconcile(&[c]).await.expect("s5 reconcile");
    let confirmed_ok = report.confirmed.iter().any(|s| s.cid == c)
        && report.closed_offline.is_empty()
        && report.foreign.is_empty();
    let ghost = ClientOrderId::new_v4();
    let g = ud.reconcile(&[ghost]).await.expect("s5 reconcile ghost");
    let ghost_ok = g.closed_offline.contains(&ghost)
        && g.confirmed.is_empty()
        && g.foreign.iter().any(|s| s.cid == c);
    server.fill(
        &c.hyphenated().to_string(),
        Qty::from(dec!(10)),
        Price::new(dec!(99.9)),
    );
    let (_, q, _) = fills_for(&mut rx, c, 10.0).await;

    // Offline fill: the order fills while the socket is held down. After `Reconnected` the
    // robot reconciles: the order must be closed and the fill history must hold the fill;
    // reconnecting must not replay or invent an event for it.
    let o = place_resting(&ud).await;
    opts.refuse_ws_login.store(true, Ordering::SeqCst);
    server.cut_event_sockets();
    brokapi_mocks::time::wait_until("private sockets down", || opts.event_sockets() == 0).await;
    server.fill(
        &o.hyphenated().to_string(),
        Qty::from(dec!(10)),
        Price::new(dec!(99.9)),
    );
    let leaked = execs_within(&mut rx, o, 300).await;
    opts.refuse_ws_login.store(false, Ordering::SeqCst);
    let (subs_offline, mut replayed) = wait_reconnected(&mut rx, 2, o).await;
    let offline = ud.reconcile(&[o]).await.expect("s5 reconcile offline");
    let offline_closed = offline.closed_offline.contains(&o) && offline.confirmed.is_empty();
    let all = brokapi::core::TimeRange::new(
        brokapi::core::UnixNanos::ZERO,
        brokapi::core::UnixNanos(i64::MAX),
    );
    let history = ud.executions(all).await.expect("s5 executions");
    let offline_history_ok = history.iter().filter(|e| e.cid == Some(o)).count() == 1;
    replayed += execs_within(&mut rx, o, 300).await;

    S5Report {
        reconnected_subs: subs_quiet.min(subs_offline),
        confirmed_ok,
        ghost_ok,
        fill_after_cut_ok: q == 10.0,
        offline_silent: leaked == 0,
        offline_closed,
        offline_history_ok,
        offline_no_invented: replayed == 0,
    }
}

// ---- S6 (increment 3): refusals and rate limits. Metrics stay in the example. ----
#[derive(Debug)]
pub struct S6Report {
    pub rejected_code_ok: bool,
    pub rejected_not_unknown: bool,
    pub refused_not_created: bool,
    pub instrument_not_blocked: bool,
    pub broker_rate_limited: bool,
    pub broker_retry_after_ok: bool,
    pub broker_read_after_wait_ok: bool,
}

impl S6Report {
    pub fn ok(&self) -> bool {
        self.rejected_code_ok
            && self.rejected_not_unknown
            && self.refused_not_created
            && self.instrument_not_blocked
            && self.broker_rate_limited
            && self.broker_retry_after_ok
            && self.broker_read_after_wait_ok
    }
}

pub async fn run_s6() -> S6Report {
    let (opts, _server, ud, _rx) = start().await;
    let id = brokapi::bybit::util::instrument_id("MOCKUSDT", "linear");

    // Rejected: price outside the band (conformance REJECT_PRICE = 13.37), retCode 110003.
    let bad = ClientOrderId::new_v4();
    let refused = ud
        .place(PlaceOrderRequest {
            cid: bad,
            instrument: id.clone(),
            side: Side::Sell,
            order_type: OrderType::Limit,
            qty: Qty::from(dec!(10)),
            price: Some(Price::new(dec!(13.37))),
        })
        .await;
    let rejected_not_unknown = !matches!(refused, Err(brokapi::core::Error::Unknown));
    let rejected_code_ok = matches!(
        &refused,
        Err(brokapi::core::Error::Rejected { code, .. }) if code == "bybit_110003"
    );
    let rep = ud.reconcile(&[bad]).await.expect("s6 reconcile refused");
    let refused_not_created = rep.closed_offline.contains(&bad) && rep.confirmed.is_empty();
    let good = ClientOrderId::new_v4();
    let accepted = ud
        .place(PlaceOrderRequest {
            cid: good,
            instrument: id,
            side: Side::Sell,
            order_type: OrderType::Limit,
            qty: Qty::from(dec!(10)),
            price: Some(Price::new(dec!(99.9))),
        })
        .await;
    let instrument_not_blocked = accepted.is_ok();

    // Broker 429 on the order book read: wait retry_after, window passes, read succeeds.
    opts.enable_rate_limit_order_book();
    let rl = ud
        .raw()
        .call("GetOrderbook", |http| async move {
            http.get_order_book("linear", "MOCKUSDT", Some(1)).await
        })
        .await;
    let (broker_rate_limited, broker_retry_after_ok) = match &rl {
        Err(brokapi::core::Error::RateLimited { retry_after }) => {
            (true, *retry_after > Duration::ZERO)
        }
        _ => (false, false),
    };
    if let Err(brokapi::core::Error::RateLimited { retry_after }) = &rl {
        tokio::time::sleep(*retry_after).await;
    }
    opts.rate_limit_order_book
        .store(false, std::sync::atomic::Ordering::Relaxed);
    let after = ud
        .raw()
        .call("GetOrderbook", |http| async move {
            http.get_order_book("linear", "MOCKUSDT", Some(1)).await
        })
        .await;
    let broker_read_after_wait_ok = after.is_ok();

    S6Report {
        rejected_code_ok,
        rejected_not_unknown,
        refused_not_created,
        instrument_not_blocked,
        broker_rate_limited,
        broker_retry_after_ok,
        broker_read_after_wait_ok,
    }
}
// ---- S3 (increment 4): entry delay one bar, next bar fed by the scenario. Metrics stay in the example. ----
#[derive(Debug)]
pub struct S3Report {
    pub immediate_vwap: f64,
    pub delayed_vwap: f64,
    pub delay_bps: f64,
    pub delay_cost_ok: bool,
}

impl S3Report {
    pub fn ok(&self) -> bool {
        self.delay_cost_ok
    }
}

pub async fn run_s3() -> S3Report {
    let (_opts, server, ud, mut rx) = start().await;
    let id = brokapi::bybit::util::instrument_id("MOCKUSDT", "linear");
    // Bar t (signal): immediate entry at 100.
    let c0 = ClientOrderId::new_v4();
    ud.place(PlaceOrderRequest {
        cid: c0,
        instrument: id.clone(),
        side: Side::Buy,
        order_type: OrderType::Market,
        qty: Qty::from(dec!(10)),
        price: None,
    })
    .await
    .expect("s3 immediate place");
    server.fill(
        &c0.hyphenated().to_string(),
        Qty::from(dec!(10)),
        Price::new(dec!(100)),
    );
    let (v0, _, _) = fills_for(&mut rx, c0, 10.0).await;
    // Bar t+1 fed by the scenario: price moved 10 bps adverse; delayed entry fills there.
    let c1 = ClientOrderId::new_v4();
    ud.place(PlaceOrderRequest {
        cid: c1,
        instrument: id,
        side: Side::Buy,
        order_type: OrderType::Market,
        qty: Qty::from(dec!(10)),
        price: None,
    })
    .await
    .expect("s3 delayed place");
    server.fill(
        &c1.hyphenated().to_string(),
        Qty::from(dec!(10)),
        Price::new(dec!(100.1)),
    );
    let (v1, _, _) = fills_for(&mut rx, c1, 10.0).await;
    let delay_bps = (v1 - v0) / v0 * 1e4;
    let delay_cost_ok = v0 > 0.0 && v1 > 0.0 && (delay_bps - 10.0).abs() < 1e-3;
    S3Report {
        immediate_vwap: v0,
        delayed_vwap: v1,
        delay_bps,
        delay_cost_ok,
    }
}
// ---- S4 (increment 5): queue as scenario, cancel/trade prints. Metrics stay in the example. ----
#[derive(Debug)]
pub struct S4Report {
    pub queue_ahead: f64,
    pub queue_total: f64,
    pub filled_frac: f64,
    pub expected_frac: f64,
    pub queue_ok: bool,
    pub frac_ok: bool,
}

impl S4Report {
    pub fn ok(&self) -> bool {
        self.queue_ok && self.frac_ok
    }
}

/// Ground truth: does the queue ahead of us get consumed (trades) or removed (cancels)
/// enough for our lot to fill? The mock does not model the market; the script is the truth.
fn queue_fills(ahead: f64, our: f64, events: &[(&str, f64)]) -> bool {
    let mut ahead = ahead;
    let mut ours = 0.0_f64;
    for (kind, v) in events {
        if *kind == "cancel" {
            ahead = (ahead - v).max(0.0);
        } else {
            let mut consume = *v;
            if ahead > 0.0 {
                let take = ahead.min(consume);
                ahead -= take;
                consume -= take;
            }
            ours = (ours + consume).min(our);
        }
    }
    ours >= our
}

pub async fn run_s4() -> S4Report {
    let (_opts, server, ud, mut rx) = start().await;
    let id = brokapi::bybit::util::instrument_id("MOCKUSDT", "linear");
    let (tx_md, _rx_md) = mpsc::channel(256);
    let md = brokapi::bybit::MarketDataConnector::start(
        brokapi::bybit::MarketDataConfig::new(
            BybitConfig::for_mock(DEFAULT_KEY, SECRET, &server.http_base),
            "cost-stress-s4-md",
        ),
        BrokerLimiter::new(&default_limits()),
        tx_md,
    )
    .await
    .expect("s4 md start");
    let book = brokapi::core::OrderBookSource::order_book(&md, &id, 5)
        .await
        .expect("s4 book");
    let (bids, asks) = match &book {
        brokapi::core::OrderBook::Snapshot { bids, asks, .. } => (bids, asks),
        _ => panic!("s4 expected snapshot"),
    };
    let bid = bids.first().expect("s4 bid level");
    let ask = asks.first().expect("s4 ask level");
    let bid_p = bid.price.to_f64_lossy();
    let ask_p = ask.price.to_f64_lossy();
    let ahead = bid.qty.to_f64_lossy();
    let our = 10.0_f64;
    // Three scripts: (kind, volume). Ground truth decides whether we fill.
    let scripts: Vec<Vec<(&str, f64)>> = vec![
        vec![("trade", ahead + our)],
        vec![("cancel", ahead), ("trade", our)],
        vec![("trade", ahead * 0.5)],
    ];
    let mut filled = 0_usize;
    for (i, script) in scripts.iter().enumerate() {
        // A fresh resting order per scenario: a filled order is not active any more.
        let c = ClientOrderId::new_v4();
        ud.place(PlaceOrderRequest {
            cid: c,
            instrument: id.clone(),
            side: Side::Buy,
            order_type: OrderType::Limit,
            qty: Qty::from(dec!(10)),
            price: Some(bid.price),
        })
        .await
        .expect("s4 place");
        for (kind, v) in script {
            if *kind == "trade" {
                server.push_public_event(&format!(
                    r#"{{"topic":"publicTrade.MOCKUSDT","type":"snapshot","ts":0,"data":[{{"T":0,"s":"MOCKUSDT","S":"Buy","v":"{v}","p":"{bid_p}","L":"PlusTick","i":"t{i}","BT":false,"RPI":false,"seq":1}}]}}"#
                ));
            } else {
                server.push_public_event(&format!(
                    r#"{{"topic":"orderbook.5.MOCKUSDT","type":"snapshot","ts":0,"data":{{"s":"MOCKUSDT","b":[["{bid_p}","{}"]],"a":[["{ask_p}","1"]],"u":1,"seq":8}},"cts":0}}"#,
                    (ahead - v).max(0.0)
                ));
            }
        }
        if queue_fills(ahead, our, script) {
            filled += 1;
            server.fill(&c.hyphenated().to_string(), Qty::from(dec!(10)), bid.price);
            let (_, q, _) = fills_for(&mut rx, c, 10.0).await;
            assert!(q == 10.0, "s4 script {i} said fill but no event");
        }
    }
    let filled_frac = filled as f64 / scripts.len() as f64;
    let expected_frac = 2.0 / 3.0;
    S4Report {
        queue_ahead: ahead,
        queue_total: ahead + our,
        filled_frac,
        expected_frac,
        queue_ok: ahead > 0.0,
        frac_ok: (filled_frac - expected_frac).abs() < 1e-9,
    }
}
