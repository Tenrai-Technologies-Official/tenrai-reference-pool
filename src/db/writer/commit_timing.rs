use std::{
    fmt::Write,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Duration,
};

const BOUNDS_MS: [u64; 7] = [1, 5, 10, 25, 100, 250, 500];
const PHASES: [&str; 4] = ["gather", "lock", "apply", "sync"];

#[derive(Default)]
pub(super) struct CommitTimings {
    phases: [Phase; PHASES.len()],
    failed: AtomicU64,
}

#[derive(Default)]
struct Phase {
    buckets: [AtomicU64; BOUNDS_MS.len() + 1],
    micros: AtomicU64,
}

impl CommitTimings {
    pub(super) fn observe(
        &self,
        gather: Duration,
        lock: Duration,
        apply: Duration,
        sync: Duration,
        committed: bool,
    ) {
        for (phase, duration) in self.phases.iter().zip([gather, lock, apply, sync]) {
            let bucket =
                BOUNDS_MS.partition_point(|bound| Duration::from_millis(*bound) < duration);
            phase.buckets[bucket].fetch_add(1, Relaxed);
            phase.micros.fetch_add(duration.as_micros() as u64, Relaxed);
        }
        if !committed {
            self.failed.fetch_add(1, Relaxed);
        }
    }

    pub(super) fn write_metrics(&self, out: &mut String) {
        const NAME: &str = "tenrai_pool_db_commit_phase_seconds";
        let _ = writeln!(out, "# HELP {NAME} Time in each database commit phase");
        let _ = writeln!(out, "# TYPE {NAME} histogram");
        for (label, phase) in PHASES.into_iter().zip(&self.phases) {
            let mut count = 0;
            for (bucket, bound) in phase.buckets.iter().zip(BOUNDS_MS) {
                count += bucket.load(Relaxed);
                let upper = bound as f64 / 1000.0;
                let _ = writeln!(
                    out,
                    "{NAME}_bucket{{phase=\"{label}\",le=\"{upper}\"}} {count}"
                );
            }
            count += phase.buckets[BOUNDS_MS.len()].load(Relaxed);
            let sum = phase.micros.load(Relaxed) as f64 / 1_000_000.0;
            let _ = writeln!(
                out,
                "{NAME}_bucket{{phase=\"{label}\",le=\"+Inf\"}} {count}"
            );
            let _ = writeln!(out, "{NAME}_count{{phase=\"{label}\"}} {count}");
            let _ = writeln!(out, "{NAME}_sum{{phase=\"{label}\"}} {sum}");
        }
        let _ = writeln!(out, "# TYPE tenrai_pool_db_commit_failures_total counter");
        let _ = writeln!(
            out,
            "tenrai_pool_db_commit_failures_total {}",
            self.failed.load(Relaxed)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_phases_keep_boundary_samples_and_failures() {
        let timings = CommitTimings::default();
        timings.observe(
            Duration::from_millis(5),
            Duration::from_millis(120),
            Duration::from_millis(2),
            Duration::from_millis(3),
            true,
        );
        timings.observe(
            Duration::ZERO,
            Duration::from_millis(600),
            Duration::ZERO,
            Duration::ZERO,
            false,
        );
        let mut output = String::new();
        timings.write_metrics(&mut output);
        assert!(output.contains(
            "tenrai_pool_db_commit_phase_seconds_bucket{phase=\"gather\",le=\"0.005\"} 2\n"
        ));
        assert!(
            output.contains(
                "tenrai_pool_db_commit_phase_seconds_bucket{phase=\"lock\",le=\"0.1\"} 0\n"
            )
        );
        assert!(output.contains(
            "tenrai_pool_db_commit_phase_seconds_bucket{phase=\"lock\",le=\"0.25\"} 1\n"
        ));
        assert!(output.contains(
            "tenrai_pool_db_commit_phase_seconds_bucket{phase=\"lock\",le=\"+Inf\"} 2\n"
        ));
        assert!(output.contains("tenrai_pool_db_commit_phase_seconds_sum{phase=\"lock\"} 0.72\n"));
        assert!(output.contains("tenrai_pool_db_commit_failures_total 1\n"));
    }
}
