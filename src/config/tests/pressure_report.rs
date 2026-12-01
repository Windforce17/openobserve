// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! The heap profiler's pressure reports from activation to the log: the
//! environment, the trigger the memory sampler feeds, the reporter thread and
//! the report it writes. Activation is once per process, so each case runs in
//! a child process of this binary with its own environment.

use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

const GIB: usize = 1024 * 1024 * 1024;
const CASE: &str = "OO_TEST_PRESSURE_REPORT_CASE";

struct Capture(Mutex<Vec<(log::Level, String)>>);

impl log::Log for Capture {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }

    fn log(&self, record: &log::Record) {
        self.0
            .lock()
            .unwrap()
            .push((record.level(), record.args().to_string()));
    }

    fn flush(&self) {}
}

static LOG: Capture = Capture(Mutex::new(Vec::new()));

fn lines() -> Vec<(log::Level, String)> {
    LOG.0.lock().unwrap().clone()
}

/// Wait until `count` report headers have been logged.
fn wait_for_reports(count: usize) -> Vec<(log::Level, String)> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let lines = lines();
        let reports = lines
            .iter()
            .filter(|(_, line)| line.contains(" sample_every=64MB no samples yet"))
            .count();
        if reports >= count {
            return lines;
        }
        assert!(
            Instant::now() < deadline,
            "{count} reports expected, log: {lines:#?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Sample querier thresholds: 16 GiB limit, breaker ratio 90.
fn thresholds() -> (usize, usize) {
    (
        config::search_admission::low_watermark(16 * GIB, 90),
        16 * GIB / 100 * 90,
    )
}

fn pressure_case() {
    let (low, breaker) = thresholds();
    let mut trigger =
        config::heap_profile::pressure_trigger(low, breaker).expect("the profiler is active");

    // a healthy node: nothing but the activation line
    for _ in 0..5 {
        trigger.sample(6 * GIB);
    }
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        lines(),
        [(
            log::Level::Info,
            "heap-profile: ACTIVE sample_every=64MB report_every=3600s \
             pressure_report_min_interval=30s"
                .to_string()
        )]
    );

    // above the low watermark: one report, at once, through the report path
    // of the periodic report (this binary samples no allocation, so that
    // report is the profiler's "no samples yet" line)
    let started = Instant::now();
    trigger.sample(13 * GIB);
    let log = wait_for_reports(1);
    let first = started.elapsed();
    assert_eq!(
        log[1..],
        [
            (
                log::Level::Warn,
                "heap-profile: report#1 requested by memory pressure: process_memory=13312.0MB \
                 is above admission_low_watermark=11796.5MB"
                    .to_string()
            ),
            (
                log::Level::Info,
                "heap-profile: report#1 sample_every=64MB no samples yet".to_string()
            ),
        ]
    );

    // above the breaker threshold a moment later: a second report
    let started = Instant::now();
    trigger.sample(15 * GIB);
    let log = wait_for_reports(2);
    let second = started.elapsed();
    assert_eq!(
        log[3..],
        [
            (
                log::Level::Warn,
                "heap-profile: report#2 requested by memory pressure: process_memory=15360.0MB \
                 is above circuit_breaker=14745.6MB"
                    .to_string()
            ),
            (
                log::Level::Info,
                "heap-profile: report#2 sample_every=64MB no samples yet".to_string()
            ),
        ]
    );

    // hovering around both thresholds inside the interval: no further report
    for step in 0..200 {
        let bytes = match step % 4 {
            0 => 15 * GIB,
            1 => 13 * GIB,
            2 => 6 * GIB,
            _ => 13 * GIB,
        };
        trigger.sample(bytes);
    }
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(lines().len(), 5, "{:#?}", lines());
    println!(
        "pressure report latency (sample to logged report): low watermark {first:?}, breaker {second:?}"
    );
}

fn periodic_case() {
    let (low, breaker) = thresholds();
    let mut trigger =
        config::heap_profile::pressure_trigger(low, breaker).expect("the profiler is active");
    trigger.sample(13 * GIB);
    // one pressure report, and the periodic reports keep coming after it
    let log = wait_for_reports(3);
    let pressure: Vec<&String> = log
        .iter()
        .map(|(_, line)| line)
        .filter(|line| line.contains("requested by memory pressure"))
        .collect();
    assert_eq!(pressure.len(), 1, "{log:#?}");
    assert!(pressure[0].contains("report#1 "), "{log:#?}");
    for seq in 1..=3 {
        let header = format!("heap-profile: report#{seq} sample_every=64MB no samples yet");
        assert!(log.iter().any(|(_, line)| *line == header), "{log:#?}");
    }
}

fn disabled_case() {
    let (low, breaker) = thresholds();
    assert!(config::heap_profile::pressure_trigger(low, breaker).is_none());
    assert_eq!(
        lines(),
        [(
            log::Level::Info,
            "heap-profile: ACTIVE sample_every=64MB report_every=3600s \
             pressure_report_min_interval=0s"
                .to_string()
        )]
    );
}

/// The body of every case; does nothing unless a parent test below started
/// this process for it.
#[test]
fn pressure_report_child() {
    let Ok(case) = std::env::var(CASE) else {
        return;
    };
    log::set_logger(&LOG).unwrap();
    log::set_max_level(log::LevelFilter::Info);
    config::heap_profile::init();
    match case.as_str() {
        "pressure" => pressure_case(),
        "periodic" => periodic_case(),
        "disabled" => disabled_case(),
        other => panic!("unknown case {other}"),
    }
}

fn run_child(case: &str, report_secs: &str, pressure_secs: Option<&str>) -> String {
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", "pressure_report_child", "--nocapture"])
        .env(CASE, case)
        .env("ZO_HEAP_PROFILE_SAMPLE_EVERY_MB", "64")
        .env("ZO_HEAP_PROFILE_REPORT_SECS", report_secs)
        .env_remove("ZO_HEAP_PROFILE_PRESSURE_REPORT_SECS");
    if let Some(secs) = pressure_secs {
        child.env("ZO_HEAP_PROFILE_PRESSURE_REPORT_SECS", secs);
    }
    let output = child.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "case={case} stdout={stdout} stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(stdout.contains("1 passed"), "case={case} stdout={stdout}");
    stdout
}

#[test]
fn crossing_each_threshold_logs_one_report_at_once() {
    let stdout = run_child("pressure", "3600", None);
    let latency = stdout
        .lines()
        .find(|line| line.starts_with("pressure report latency"))
        .expect("the child prints the latency");
    println!("{latency}");
}

#[test]
fn periodic_reports_continue_beside_pressure_reports() {
    run_child("periodic", "1", Some("30"));
}

#[test]
fn zero_disables_pressure_reports() {
    run_child("disabled", "3600", Some("0"));
}
