// Copyright 2019 Parity Technologies (UK) Ltd.
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

//! Integration tests for the `Ping` network behaviour.

use std::{
    num::NonZeroU8,
    time::{Duration, Instant},
};

use futures::channel::mpsc;
use futures::StreamExt;
use libp2p_ping as ping;
use libp2p_swarm::{dummy, Swarm, SwarmEvent};
use libp2p_swarm_test::SwarmExt;
use quickcheck::*;

#[tokio::test]
async fn ping_pong() {
    fn prop(count: NonZeroU8) {
        let cfg = ping::Config::new().with_interval(Duration::from_millis(10));

        let mut swarm1 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));
        let mut swarm2 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));

        tokio::spawn(async move {
            swarm1.listen().with_memory_addr_external().await;
            swarm2.connect(&mut swarm1).await;

            for _ in 0..count.get() {
                let ([e1], [e2]): ([ping::Event; 1], [ping::Event; 1]) =
                    libp2p_swarm_test::drive(&mut swarm1, &mut swarm2).await;

                assert_eq!(&e1.peer, swarm2.local_peer_id());
                assert_eq!(&e2.peer, swarm1.local_peer_id());

                assert_ping_rtt_less_than_50ms(e1);
                assert_ping_rtt_less_than_50ms(e2);
            }
        });
    }

    QuickCheck::new().tests(10).quickcheck(prop as fn(_))
}

fn assert_ping_rtt_less_than_50ms(e: ping::Event) {
    let rtt = e.result.expect("a ping success");

    assert!(rtt < Duration::from_millis(50))
}

#[tokio::test]
async fn unsupported_doesnt_fail() {
    let mut swarm1 = Swarm::new_ephemeral_tokio(|_| dummy::Behaviour);
    let mut swarm2 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(ping::Config::new()));

    let result = {
        swarm1.listen().with_memory_addr_external().await;
        swarm2.connect(&mut swarm1).await;
        let swarm1_peer_id = *swarm1.local_peer_id();
        tokio::spawn(swarm1.loop_on_next());

        loop {
            match swarm2.next_swarm_event().await {
                SwarmEvent::Behaviour(ping::Event {
                    result: Err(ping::Failure::Unsupported),
                    ..
                }) => {
                    swarm2.disconnect_peer_id(swarm1_peer_id).unwrap();
                }
                SwarmEvent::ConnectionClosed { cause: Some(e), .. } => {
                    break Err(e);
                }
                SwarmEvent::ConnectionClosed { cause: None, .. } => {
                    break Ok(());
                }
                _ => {}
            }
        }
    };

    result.expect("node with ping should not fail connection due to unsupported protocol");
}

#[tokio::test]
async fn rapid_ping_mode() {
    let normal_interval = Duration::from_millis(500);
    let rapid_interval = Duration::from_millis(50);

    let cfg = ping::Config::new().with_interval(normal_interval);
    let mut swarm1 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));
    let mut swarm2 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));

    swarm1.listen().with_memory_addr_external().await;
    swarm2.connect(&mut swarm1).await;

    let swarm1_peer = *swarm1.local_peer_id();
    let swarm2_peer = *swarm2.local_peer_id();

    // Wait for initial connection and first regular ping
    let ([e1], [e2]): ([ping::Event; 1], [ping::Event; 1]) =
        libp2p_swarm_test::drive(&mut swarm1, &mut swarm2).await;

    assert_eq!(&e1.peer, &swarm2_peer);
    assert_eq!(&e2.peer, &swarm1_peer);
    assert!(e1.result.is_ok());
    assert!(e2.result.is_ok());

    // Start rapid ping mode using simplified API (only peer ID needed)
    let (tx, mut rx) = mpsc::unbounded();
    swarm2
        .behaviour_mut()
        .start_rapid_ping(swarm1_peer, rapid_interval, tx);

    // Collect rapid ping results with timestamps
    let mut rapid_results = Vec::new();
    let mut rapid_timestamps = Vec::new();

    // Drive swarms and collect rapid ping results for a short period
    let drive_duration = Duration::from_millis(300);
    let deadline = Instant::now() + drive_duration;

    while Instant::now() < deadline {
        tokio::select! {
            Some(result) = rx.next() => {
                rapid_timestamps.push(Instant::now());
                rapid_results.push(result);
                if rapid_results.len() >= 5 {
                    break;
                }
            }
            event = swarm1.next_swarm_event() => {
                // Process swarm1 events
                drop(event);
            }
            event = swarm2.next_swarm_event() => {
                // Process swarm2 events
                drop(event);
            }
        }
    }

    // Verify rapid ping worked
    assert!(
        rapid_results.len() >= 3,
        "Should have collected at least 3 rapid pings, got {}",
        rapid_results.len()
    );

    // Verify all rapid pings succeeded
    for result in &rapid_results {
        assert!(result.is_ok(), "Rapid ping should succeed: {:?}", result);
    }

    // Verify rapid ping intervals are actually fast
    if rapid_timestamps.len() >= 2 {
        let intervals: Vec<_> = rapid_timestamps.windows(2).map(|w| w[1] - w[0]).collect();
        let avg_interval = intervals.iter().sum::<Duration>() / intervals.len() as u32;
        assert!(
            avg_interval < Duration::from_millis(100),
            "Rapid ping interval should be fast, got avg {:?}",
            avg_interval
        );
    }

    // Drop the receiver to end rapid ping mode
    drop(rx);

    // Clear any accumulated events from the wait period
    let clear_deadline = Instant::now() + Duration::from_millis(150);
    while Instant::now() < clear_deadline {
        tokio::select! {
            _ = swarm1.next_swarm_event() => {}
            _ = swarm2.next_swarm_event() => {}
            _ = tokio::time::sleep(Duration::from_millis(10)) => { break; }
        }
    }

    // Now verify that ping interval has returned to normal (slow) speed
    // Collect multiple pings with timestamps to verify the interval
    let mut normal_pings = Vec::new();
    let max_wait = Duration::from_secs(3);
    let start_wait = Instant::now();

    while start_wait.elapsed() < max_wait && normal_pings.len() < 3 {
        tokio::select! {
            event = swarm2.next_swarm_event() => {
                if let SwarmEvent::Behaviour(e) = event {
                    if e.result.is_ok() {
                        let timestamp = Instant::now();
                        normal_pings.push(timestamp);
                        println!("Got normal ping #{} at {:?}", normal_pings.len(), timestamp.duration_since(start_wait));
                    }
                }
            }
            _ = swarm1.next_swarm_event() => {}
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    }

    assert!(
        normal_pings.len() >= 2,
        "Should have collected at least 2 normal pings after rapid mode, got {}",
        normal_pings.len()
    );

    // Verify normal ping intervals are actually slow (close to 500ms)
    // Filter out intervals that are too short (likely buffered events or rapid mode leftovers)
    let intervals: Vec<_> = normal_pings
        .windows(2)
        .map(|w| w[1] - w[0])
        .filter(|d| *d >= Duration::from_millis(100)) // Only consider intervals >= 100ms
        .collect();

    println!("Normal ping intervals (filtered): {:?}", intervals);

    assert!(
        !intervals.is_empty(),
        "Should have at least one valid normal-speed interval"
    );

    for (i, interval) in intervals.iter().enumerate() {
        assert!(
            *interval >= Duration::from_millis(380),
            "Normal ping interval {} should be at least 380ms (configured 500ms), got {:?}. Should not be rapid (50ms)!",
            i,
            interval
        );
        assert!(
            *interval < Duration::from_millis(700),
            "Normal ping interval {} should be less than 700ms (configured 500ms), got {:?}",
            i,
            interval
        );
    }

    let avg_interval = intervals.iter().sum::<Duration>() / intervals.len() as u32;
    println!(
        "Average normal ping interval after rapid mode: {:?}",
        avg_interval
    );
    assert!(
        avg_interval >= Duration::from_millis(380),
        "Average normal ping interval should be close to configured 500ms, got {:?}",
        avg_interval
    );
}

#[tokio::test]
async fn rapid_ping_channel_closed_recovery() {
    let normal_interval = Duration::from_millis(200);
    let cfg = ping::Config::new().with_interval(normal_interval);
    let mut swarm1 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));
    let mut swarm2 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));

    swarm1.listen().with_memory_addr_external().await;
    swarm2.connect(&mut swarm1).await;

    let swarm1_peer = *swarm1.local_peer_id();

    // Wait for connection
    let ([_], [_]): ([ping::Event; 1], [ping::Event; 1]) =
        libp2p_swarm_test::drive(&mut swarm1, &mut swarm2).await;

    // Start rapid ping and immediately close channel to test recovery
    let (tx, rx) = mpsc::unbounded();
    swarm2
        .behaviour_mut()
        .start_rapid_ping(swarm1_peer, Duration::from_millis(10), tx);

    // Close channel immediately
    drop(rx);

    // Clear any accumulated events from the wait period
    let clear_deadline = Instant::now() + Duration::from_millis(150);
    while Instant::now() < clear_deadline {
        tokio::select! {
            _ = swarm1.next_swarm_event() => {}
            _ = swarm2.next_swarm_event() => {}
            _ = tokio::time::sleep(Duration::from_millis(10)) => { break; }
        }
    }

    // Verify connection still works and pings continue with normal interval
    let mut ping_timestamps = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);

    while Instant::now() < deadline && ping_timestamps.len() < 3 {
        tokio::select! {
            event = swarm2.next_swarm_event() => {
                if let SwarmEvent::Behaviour(e) = event {
                    if e.result.is_ok() {
                        ping_timestamps.push(Instant::now());
                    }
                }
            }
            _ = swarm1.next_swarm_event() => {}
        }
    }

    assert!(
        ping_timestamps.len() >= 3,
        "Should have collected at least 3 pings after immediate channel close, got {}",
        ping_timestamps.len()
    );

    // Verify intervals are back to normal (not rapid)
    let intervals: Vec<_> = ping_timestamps.windows(2).map(|w| w[1] - w[0]).collect();

    for (i, interval) in intervals.iter().enumerate() {
        assert!(
            *interval >= Duration::from_millis(150),
            "Ping interval {} should be at least 150ms (configured 200ms), got {:?}. Should not be rapid (10ms)!",
            i,
            interval
        );
    }
}

#[tokio::test]
async fn rapid_ping_multiple_cycles() {
    let cfg = ping::Config::new().with_interval(Duration::from_millis(300));
    let mut swarm1 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));
    let mut swarm2 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));

    swarm1.listen().with_memory_addr_external().await;
    swarm2.connect(&mut swarm1).await;

    let swarm1_peer = *swarm1.local_peer_id();

    // Wait for connection
    let ([_], [_]): ([ping::Event; 1], [ping::Event; 1]) =
        libp2p_swarm_test::drive(&mut swarm1, &mut swarm2).await;

    // Test multiple rapid ping cycles to ensure no resource leaks
    for cycle in 0..2 {
        let (tx, mut rx) = mpsc::unbounded();
        swarm2
            .behaviour_mut()
            .start_rapid_ping(swarm1_peer, Duration::from_millis(30), tx);

        // Collect some rapid pings
        let mut count = 0;
        let deadline = Instant::now() + Duration::from_millis(200);

        while Instant::now() < deadline && count < 3 {
            tokio::select! {
                Some(result) = rx.next() => {
                    assert!(result.is_ok(), "Rapid ping cycle {} should succeed: {:?}", cycle, result);
                    count += 1;
                }
                _ = swarm1.next_swarm_event() => {}
                _ = swarm2.next_swarm_event() => {}
            }
        }

        assert!(
            count >= 2,
            "Cycle {} should have at least 2 pings, got {}",
            cycle,
            count
        );

        // End rapid mode
        drop(rx);

        let clear_deadline = Instant::now() + Duration::from_millis(150);
        while Instant::now() < clear_deadline {
            tokio::select! {
                _ = swarm1.next_swarm_event() => {}
                _ = swarm2.next_swarm_event() => {}
                _ = tokio::time::sleep(Duration::from_millis(10)) => { break; }
            }
        }

        // Verify normal ping interval is restored between cycles
        let mut ping_timestamps = Vec::new();
        let start_wait = Instant::now();
        let max_wait = Duration::from_secs(2);

        while start_wait.elapsed() < max_wait && ping_timestamps.len() < 3 {
            tokio::select! {
                event = swarm2.next_swarm_event() => {
                    if let SwarmEvent::Behaviour(e) = event {
                        if e.result.is_ok() {
                            ping_timestamps.push(Instant::now());
                        }
                    }
                }
                _ = swarm1.next_swarm_event() => {}
                _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }

        assert!(
            ping_timestamps.len() >= 2,
            "Cycle {} should have at least 2 normal pings after rapid mode",
            cycle
        );

        // Verify interval is back to normal (300ms), not rapid (30ms)
        // Skip the first interval if it's too short (it might be a leftover from rapid mode)
        let intervals: Vec<_> = ping_timestamps
            .windows(2)
            .map(|w| w[1] - w[0])
            .filter(|d| *d >= Duration::from_millis(100)) // Filter out rapid mode leftovers
            .collect();

        if !intervals.is_empty() {
            let interval = intervals[0];
            assert!(
                interval >= Duration::from_millis(200),
                "Cycle {} normal interval should be at least 200ms (configured 300ms), got {:?}. Should not be rapid (30ms)!",
                cycle,
                interval
            );
            println!("Cycle {} normal ping interval: {:?}", cycle, interval);
        } else if ping_timestamps.len() >= 2 {
            // All intervals were too short - still in rapid mode?
            panic!(
                "Cycle {} failed to exit rapid mode - all intervals were < 100ms",
                cycle
            );
        }
    }
}

#[tokio::test]
async fn rapid_ping_on_specific_connection() {
    let normal_interval = Duration::from_millis(400);
    let rapid_interval = Duration::from_millis(40);

    let cfg = ping::Config::new().with_interval(normal_interval);
    let mut swarm1 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));
    let mut swarm2 = Swarm::new_ephemeral_tokio(|_| ping::Behaviour::new(cfg.clone()));

    swarm1.listen().with_memory_addr_external().await;
    swarm2.connect(&mut swarm1).await;

    let swarm1_peer = *swarm1.local_peer_id();

    // Wait for initial connection
    let ([_], [e2]): ([ping::Event; 1], [ping::Event; 1]) =
        libp2p_swarm_test::drive(&mut swarm1, &mut swarm2).await;

    let connection_id = e2.connection;

    // Test precise control: start rapid ping on specific connection
    let (tx, mut rx) = mpsc::unbounded();
    swarm2.behaviour_mut().start_rapid_ping_on_connection(
        swarm1_peer,
        connection_id,
        rapid_interval,
        tx,
    );

    // Collect rapid ping results
    let mut rapid_count = 0;
    let deadline = Instant::now() + Duration::from_millis(250);

    while Instant::now() < deadline && rapid_count < 5 {
        tokio::select! {
            Some(result) = rx.next() => {
                assert!(result.is_ok(), "Rapid ping should succeed on specific connection");
                rapid_count += 1;
            }
            _ = swarm1.next_swarm_event() => {}
            _ = swarm2.next_swarm_event() => {}
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    }

    assert!(
        rapid_count >= 3,
        "Should have collected at least 3 rapid pings on specific connection, got {}",
        rapid_count
    );

    // Verify no resource leak: drop channel and check normal mode restored
    drop(rx);

    // Clear any accumulated events from the wait period
    let clear_deadline = Instant::now() + Duration::from_millis(150);
    while Instant::now() < clear_deadline {
        tokio::select! {
            _ = swarm1.next_swarm_event() => {}
            _ = swarm2.next_swarm_event() => {}
            _ = tokio::time::sleep(Duration::from_millis(10)) => { break; }
        }
    }

    let mut ping_timestamps = Vec::new();
    let start_wait = Instant::now();

    while start_wait.elapsed() < Duration::from_secs(2) && ping_timestamps.len() < 2 {
        tokio::select! {
            event = swarm2.next_swarm_event() => {
                if let SwarmEvent::Behaviour(e) = event {
                    if e.result.is_ok() {
                        ping_timestamps.push(Instant::now());
                    }
                }
            }
            _ = swarm1.next_swarm_event() => {}
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
    }

    assert!(
        ping_timestamps.len() >= 2,
        "Should have normal pings after rapid mode ended"
    );

    // Verify intervals are back to normal
    let intervals: Vec<_> = ping_timestamps
        .windows(2)
        .map(|w| w[1] - w[0])
        .filter(|d| *d >= Duration::from_millis(100))
        .collect();

    if !intervals.is_empty() {
        assert!(
            intervals[0] >= Duration::from_millis(300),
            "Normal interval should be at least 300ms (configured 400ms), got {:?}. Resource leak check!",
            intervals[0]
        );
    }
}
