//! Concurrent batches against an existing, verified write-latency fixture.
//! The coordinator on the host starts one probe per origin. Timers surround
//! only the same committed browser call as the serial write gate.

use super::*;
use std::sync::Barrier;

const BYTES: usize = 4096;

fn lanes(spec: &str) -> Result<Vec<(usize, &str)>, SinomoTestError> {
    let mut ids = BTreeSet::new();
    let mut result = Vec::new();
    for item in spec.split(',') {
        let (id, base) = item
            .split_once(':')
            .ok_or_else(|| SinomoTestError::failed("lane must be number:prepared-base"))?;
        let id = id
            .parse::<usize>()
            .map_err(|_| SinomoTestError::failed("invalid writer number"))?;
        validate_scoped_sifs_test_namespace(base)?;
        if ![
            "/cluster-tests/runs/",
            "/services/cluster-tests/runs/",
            "/users/cluster-tests/runs/",
        ]
        .iter()
        .any(|prefix| base.starts_with(prefix))
            || !base.ends_with("/write-latency")
            || id >= 8
            || !ids.insert(id)
        {
            return Err(SinomoTestError::failed(
                "expected unique writers 0..7 and write-latency fixtures",
            ));
        }
        result.push((id, base));
    }
    Ok(result)
}

fn readback(
    browser: &SifsBrowser,
    path: &str,
    bytes: &[u8],
    base: &str,
    expected: &DfsPlacementPolicy,
) -> Result<serde_json::Value, String> {
    let stat = browser.stat_current(path)?;
    let placement = stat.placement.ok_or("missing file placement")?;
    verify_write_latency_placement(&placement, base, expected)?;
    let hash = format!("blake3:{}", blake3::hash(bytes).to_hex());
    if stat.path != path
        || stat.size_bytes != Some(bytes.len() as u64)
        || stat.content_hash.as_ref() != Some(&hash)
        || browser.read_file(path)? != bytes
    {
        return Err(format!("readback mismatch at {path}"));
    }
    Ok(serde_json::json!({
        "object": stat.object_id,
        "version": stat.version,
        "hash": hash,
        "placement": placement,
        "locations": stat.current_locations,
    }))
}

pub(super) fn run(ctx: &mut SinomoTestContext) -> SinomoTestResult {
    let phase = ctx.parameter("phase").unwrap_or("").to_owned();
    let op = ctx.parameter("operation").unwrap_or("").to_owned();
    let tag = ctx.parameter("batch").unwrap_or("").to_owned();
    let policy = ctx.parameter("replication").unwrap_or("").to_owned();
    let expected = write_latency_placement_policy(&policy)?;
    let count = optional_usize_parameter(ctx, "per-writer", 1)?;
    let start = optional_u64_parameter(ctx, "start-ns")?.unwrap_or(0);
    let separate = optional_bool_parameter(ctx, "separate-parents", false)?;
    if !(1..=512).contains(&count)
        || tag.is_empty()
        || tag.len() > 64
        || !tag.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || !matches!(phase.as_str(), "prepare" | "write" | "verify")
        || !matches!(op.as_str(), "create" | "overwrite")
    {
        return Err(SinomoTestError::failed(
            "expected prepare/write/verify, create/overwrite, a safe batch name and 1..512 files per writer",
        ));
    }
    let spec = ctx.parameter("lanes").unwrap_or("").to_owned();
    let lanes = lanes(&spec)?;
    let mut workers = Vec::new();
    let gate = Barrier::new(lanes.len());
    let mut directories = Vec::new();
    for (id, base) in lanes {
        let browser = open_local_daemon_sifs_browser(ctx)?;
        // Keep directory population fixed between batches, including
        // warmups. Create and overwrite share the same batch only.
        let parent = format!("{base}/batch-{tag}");
        let dir = if separate {
            format!("{parent}/writer-{id:02}")
        } else {
            parent
        };
        if phase == "prepare" {
            if directories.contains(&dir) {
                continue;
            }
            browser
                .create_dir_all(&dir)
                .map_err(SinomoTestError::failed)?;
            let placement = browser
                .stat_current(&dir)
                .map_err(SinomoTestError::failed)?
                .placement
                .ok_or_else(|| SinomoTestError::failed("missing directory placement"))?;
            verify_write_latency_placement(&placement, base, &expected)
                .map_err(SinomoTestError::failed)?;
            directories.push(dir);
            continue;
        }
        let jobs = (0..count)
            .map(|index| {
                let path = format!("{dir}/parallel-{tag}-{id:02}-{index:06}.bin");
                let seed = write_latency_payload_seed(&op, index, &path);
                (path, pattern_payload(&seed, BYTES))
            })
            .collect::<Vec<_>>();
        workers.push((id, base, browser, jobs));
    }
    let unix = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
    };
    let clock = Instant::now();
    let epoch = unix();
    let delay = Duration::from_nanos(start.saturating_sub(epoch));
    if delay > Duration::from_secs(30) {
        return Err(SinomoTestError::failed(
            "start is more than 30 seconds away",
        ));
    }
    let verify = phase == "verify";
    let rows = std::thread::scope(|scope| {
        let mut tasks = Vec::new();
        for (id, base, browser, jobs) in workers {
            let gate = &gate;
            let expected = &expected;
            tasks.push(scope.spawn(move || {
                let mut samples = Vec::with_capacity(jobs.len());
                gate.wait();
                if !delay.is_zero() {
                    std::thread::sleep(delay.saturating_sub(clock.elapsed()));
                }
                for (index, (path, bytes)) in jobs.iter().enumerate() {
                    let began = clock.elapsed();
                    let outcome = if verify {
                        readback(&browser, path, bytes, base, expected).map(Some)
                    } else {
                        browser.write_file(path, bytes).map(|()| None)
                    };
                    let ended = clock.elapsed();
                    let failed = outcome.is_err();
                    samples.push((index, began, ended, outcome));
                    if failed {
                        break;
                    }
                }
                (id, browser.node_id().to_owned(), jobs, samples)
            }));
        }
        tasks
            .into_iter()
            .map(|h| {
                h.join()
                    .map_err(|_| SinomoTestError::failed("write worker panicked"))
            })
            .collect::<Result<Vec<_>, _>>()
    })?;
    let elapsed = clock.elapsed().as_nanos() as u64;
    let finished = unix();
    // Keep serialization outside every writer's measured interval.
    let rows = rows
        .into_iter()
        .map(|(id, node, jobs, observed)| {
            let samples = observed
                .into_iter()
                .map(|(index, began, ended, outcome)| {
                    serde_json::json!({
                        "index": index,
                        "path": jobs[index].0,
                        "start_ns": began.as_nanos() as u64,
                        "end_ns": ended.as_nanos() as u64,
                        "elapsed_us": (ended - began).as_micros() as u64,
                        "error": outcome.as_ref().err(),
                        "proof": outcome.as_ref().ok(),
                    })
                })
                .collect::<Vec<_>>();
            serde_json::json!({"lane":id, "node":node, "samples":samples})
        })
        .collect::<Vec<_>>();
    let failed = rows.iter().any(|row| {
        row["samples"].as_array().is_none_or(|samples| {
            samples.len() != count || samples.iter().any(|s| !s["error"].is_null())
        })
    });
    ctx.record("phase", phase);
    ctx.record("operation", op);
    ctx.record("batch", tag);
    ctx.record("replication_scenario", policy);
    ctx.record("per_writer", count);
    ctx.record("payload_bytes", BYTES);
    ctx.record("wait_for_commit", true);
    ctx.record("benchmark_retries", 0);
    ctx.record("directories", directories);
    ctx.record("requested_start_ns", start);
    ctx.record("epoch_ns", epoch);
    ctx.record("elapsed_ns", elapsed);
    ctx.record("unix_end_ns", finished);
    ctx.record("lanes", rows);
    if failed {
        Ok(SinomoTestOutcome::failed(
            "concurrent write or verification failed",
        ))
    } else {
        Ok(SinomoTestOutcome::passed(
            "concurrent write fixture phase complete",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_accept_scoped_unique_lanes() {
        let root = "/cluster-tests/runs/example/write-latency";
        assert_eq!(lanes(&format!("0:{root},2:{root}")).unwrap().len(), 2);
        for bad in [
            "",
            "0:/write-latency",
            "0:/cluster-tests/../write-latency",
            "8:/cluster-tests/a/write-latency",
            "0:/cluster-tests/other",
            &format!("0:{root},0:{root}"),
        ] {
            assert!(lanes(bad).is_err(), "{bad}");
        }
    }
}
