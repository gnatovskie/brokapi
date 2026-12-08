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
}

// ---- S5 (increment 2): socket cut -> Reconnected -> reconcile. Metrics stay in the example. ----
#[derive(Debug)]
pub struct S5Report {
    pub reconnected_subs: usize,
    pub confirmed_ok: bool,
    pub ghost_ok: bool,
    pub fill_after_cut_ok: bool,
}

impl S5Report {
    pub fn ok(&self) -> bool {
        self.reconnected_subs >= 2 && self.confirmed_ok && self.ghost_ok && self.fill_after_cut_ok
    }
}

pub async fn run_s5() -> S5Report {
    let (_opts, server, ud, mut rx) = start().await;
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
    .expect("s5 place");
    server.cut_event_sockets();
    let mut subs: Vec<_> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while subs.len() < 2 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(env)) => {
                if let Event::Reconnected { sub, .. } = env.payload
                    && !subs.contains(&sub)
                {
                    subs.push(sub);
                }
            }
            _ => break,
        }
    }
    let report = ud.reconcile(&[c]).await.expect("s5 reconcile");
    let confirmed_ok = report.confirmed.iter().any(|s| s.cid == c)
        && report.closed_offline.is_empty()
        && report.foreign.is_empty();
    let ghost = ClientOrderId::new_v4();
    let g = ud.reconcile(&[ghost]).await.expect("s5 reconcile ghost");
    let ghost_ok = g.closed_offline.contains(&ghost) && g.confirmed.is_empty();
    server.fill(
        &c.hyphenated().to_string(),
        Qty::from(dec!(10)),
        Price::new(dec!(99.9)),
    );
    let (_, q, _) = fills_for(&mut rx, c, 10.0).await;
    S5Report {
        reconnected_subs: subs.len(),
        confirmed_ok,
        ghost_ok,
        fill_after_cut_ok: q == 10.0,
    }
}
