//! Provided by the client: acceptance tests for any task manager and policy.
//! Add your own regression tests below them.
use std::collections::VecDeque;
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{self, Counters, RunReport, TaskRecord};
use crate::client::workload::{
    self, CPU_BUDGET, NUM_WORKERS, Task, TaskKind, Workload, random_arrival_times,
    random_duration_ms,
};
use crate::engine;
use crate::solution::Solution;

/// Reference policy for comparisons: dispatches the oldest waiting job when it
/// fits; otherwise waits, even if a later job would fit.
#[derive(Default)]
struct Baseline {
    waiting: VecDeque<WaitingTask>,
}

impl Policy for Baseline {
    fn push(&mut self, job: WaitingTask) {
        self.waiting.push_back(job);
    }

    fn pop(&mut self, free: Capacity, _now: Duration) -> Option<WaitingTask> {
        if free.fits(self.waiting.front()?) {
            self.waiting.pop_front()
        } else {
            None
        }
    }

    fn len(&self) -> usize {
        self.waiting.len()
    }
}

fn run_tasks(tasks: VecDeque<Task>, interval: Duration) -> RunReport {
    let arrival_times = (0..tasks.len() as u32).map(|i| interval * i).collect();
    run_tasks_at(tasks, arrival_times)
}

fn run_tasks_at(tasks: VecDeque<Task>, arrival_times: Vec<Duration>) -> RunReport {
    engine::run_workload(
        Workload {
            tasks,
            arrival_times,
        },
        Solution::default(),
    )
    .unwrap()
}

fn tasks(count: u32, cpu_cost: u32) -> VecDeque<Task> {
    let mut queue = VecDeque::new();
    for id in 1..=count {
        queue.push_back(Task {
            id,
            kind: TaskKind::Io,
            duration_ms: 20,
            cpu_cost,
        });
    }
    queue
}

#[test]
fn worker_slots_limit_low_cost_tasks() {
    let result = run_tasks(tasks(20, 10), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert!(result.counters.peak_cpu <= 80);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn cpu_budget_limits_expensive_tasks() {
    let result = run_tasks(tasks(7, 35), Duration::ZERO);
    assert_eq!(result.counters.completed, 7);
    assert!(result.counters.peak_workers <= 2);
    assert!(result.counters.peak_cpu <= CPU_BUDGET);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn zero_cost_tasks_still_need_worker_slots() {
    let result = run_tasks(tasks(20, 0), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert_eq!(result.counters.peak_cpu, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
fn empty_queue_shuts_down_cleanly() {
    let result = run_tasks(VecDeque::new(), Duration::ZERO);
    assert_eq!(result.counters.completed, 0);
    assert!(result.tasks.is_empty());
    assert_eq!(result.average_wait_ms(), 0.0);
    assert_eq!(result.average_turnaround_ms(), 0.0);
    assert_eq!(result.samples.last().unwrap().counters.arrived, 0);
    assert_eq!(result.counters.peak_workers, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
#[should_panic(expected = "task cost exceeds CPU budget")]
fn impossible_task_is_rejected() {
    run_tasks(tasks(1, CPU_BUDGET + 1), Duration::ZERO);
}

#[test]
fn workers_accept_tasks_when_arrivals_are_slower_than_processing() {
    let result = run_tasks(tasks(3, 10), Duration::from_millis(60));
    assert_eq!(result.counters.completed, 3);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn task_timings_follow_arrival_start_and_completion() {
    let result = run_tasks(tasks(6, 35), Duration::from_millis(1));
    assert_eq!(result.tasks.len(), 6);
    assert_eq!(result.counters.arrived, 6);
    assert_eq!(result.counters.dispatched, 6);
    assert_eq!(result.counters.started, 6);
    for (index, record) in result.tasks.iter().enumerate() {
        assert_eq!(record.id as usize, index + 1);
        assert!((1..=NUM_WORKERS).contains(&record.worker_id));
        assert_eq!(record.cpu_cost, 35);
        assert_eq!(record.requested_duration_ms, 20);
        assert!(record.arrival <= record.start);
        assert!(record.start <= record.finish && record.finish <= result.makespan());
        assert!(record.execution() >= Duration::from_millis(20));
        assert_eq!(record.wait() + record.execution(), record.turnaround());
    }
}

#[test]
fn monitor_snapshots_are_consistent_and_end_idle() {
    let result = run_tasks(tasks(12, 35), Duration::ZERO);
    assert!(result.samples.len() >= 2); // Initial state plus final state.
    assert_eq!(result.samples[0].elapsed, Duration::ZERO);
    assert_eq!(result.samples[0].counters.arrived, 0);
    let mut previous_time = Duration::ZERO;
    let mut previous_completed = 0;
    for sample in &result.samples {
        let state = sample.counters;
        assert!(sample.elapsed >= previous_time);
        assert!(state.arrived >= state.dispatched);
        assert!(state.dispatched >= state.started);
        assert!(state.started >= state.completed);
        assert!(state.completed >= previous_completed);
        assert_eq!(state.workers_reserved, state.dispatched - state.completed);
        assert!(state.workers_reserved <= NUM_WORKERS);
        assert!(state.cpu_reserved <= CPU_BUDGET);
        previous_time = sample.elapsed;
        previous_completed = state.completed;
    }
    let last = result.samples.last().unwrap().counters;
    assert_eq!(last.arrived, 12);
    assert_eq!(last.dispatched, 12);
    assert_eq!(last.started, 12);
    assert_eq!(last.completed, 12);
    assert_eq!(last.workers_reserved, 0);
    assert_eq!(last.cpu_reserved, 0);
}

#[test]
fn timing_calculations_and_csv_export_use_milliseconds() {
    let counters = Counters {
        arrived: 1,
        dispatched: 1,
        started: 1,
        completed: 1,
        peak_workers: 1,
        peak_cpu: 10,
        ..Counters::default()
    };
    let report = RunReport {
        counters,
        tasks: vec![TaskRecord {
            id: 1,
            kind: TaskKind::Io,
            worker_id: 2,
            cpu_cost: 10,
            requested_duration_ms: 50,
            arrival: Duration::from_millis(10),
            start: Duration::from_millis(30),
            finish: Duration::from_millis(80),
        }],
        samples: vec![recording::MonitorSample {
            elapsed: Duration::from_millis(90),
            counters,
        }],
    };
    assert_eq!(report.makespan(), Duration::from_millis(80));
    assert_eq!(report.average_wait_ms(), 20.0);
    assert_eq!(report.average_turnaround_ms(), 70.0);
    let mut task_csv = Vec::new();
    report.write_task_csv(&mut task_csv).unwrap();
    assert_eq!(
        String::from_utf8(task_csv).unwrap(),
        "task_id,kind,worker_id,cpu_cost,requested_duration_ms,arrival_ms,start_ms,finish_ms,wait_ms,execution_ms,turnaround_ms\n1,Io,2,10,50,10.000,30.000,80.000,20.000,50.000,70.000\n"
    );
    let mut monitor_csv = Vec::new();
    report.write_monitor_csv(&mut monitor_csv).unwrap();
    assert_eq!(
        String::from_utf8(monitor_csv).unwrap(),
        "elapsed_ms,arrived,dispatched,started,completed,waiting_for_dispatch,waiting_for_worker,running,workers_reserved,cpu_reserved\n90.000,1,1,1,1,0,0,0,0,0\n"
    );
}

#[test]
fn random_arrivals_start_at_zero_never_decrease_and_average_the_mean_gap() {
    let times = random_arrival_times(20_001, Duration::from_millis(20));
    assert_eq!(times.len(), 20_001);
    assert_eq!(times[0], Duration::ZERO);
    assert!(times.is_sorted());
    // 20,000 exponential gaps: the sample mean's standard error is about 0.14 ms.
    let mean_gap_ms = recording::milliseconds(*times.last().unwrap()) / 20_000.0;
    assert!(
        (19.0..21.0).contains(&mean_gap_ms),
        "mean gap {mean_gap_ms} ms"
    );
    assert!(random_arrival_times(0, Duration::from_millis(20)).is_empty());
}

#[test]
fn producer_follows_a_scheduled_arrival_time() {
    let arrival_times = vec![Duration::ZERO, Duration::from_millis(80)];
    let result = run_tasks_at(tasks(2, 10), arrival_times);
    // Thread scheduling may delay either arrival; neither order nor deadline
    // depends on how quickly this machine starts the producer.
    assert!(result.tasks[0].arrival <= result.tasks[1].arrival);
    assert!(result.tasks[1].arrival >= Duration::from_millis(80));
}

#[test]
fn random_durations_are_whole_milliseconds_at_least_one_and_average_the_mean() {
    let mean = Duration::from_millis(200);
    let durations: Vec<u64> = (0..20_000).map(|_| random_duration_ms(mean)).collect();
    assert!(durations.iter().all(|&ms| ms >= 1));
    // 20,000 exponential samples: the sample mean's standard error is about 1.4 ms.
    let average = durations.iter().sum::<u64>() as f64 / durations.len() as f64;
    assert!(
        (190.0..210.0).contains(&average),
        "mean duration {average} ms"
    );
    // Exponential spread: roughly 63% of tasks run shorter than the mean.
    let shorter = durations.iter().filter(|&&ms| ms < 200).count() as f64 / 20_000.0;
    assert!(
        (0.60..0.66).contains(&shorter),
        "share below mean {shorter}"
    );
}

// my test!! 50 jobs all at once and it passes every single time
#[test]
fn burst() {
    let r = run_tasks(tasks(50, 10), Duration::ZERO);
    assert_eq!(r.counters.completed, 50);
    assert!(r.counters.peak_cpu <= 100);
}

/// Largest number of jobs whose recorded [start, finish) intervals overlap.
fn max_overlap(records: &[TaskRecord], weight: impl Fn(&TaskRecord) -> u32) -> u32 {
    let mut events = Vec::new();
    for record in records {
        events.push((record.start, 1_i64, weight(record) as i64));
        events.push((record.finish, 0_i64, -(weight(record) as i64)));
    }
    // At equal times, process finishes (0) before starts (1).
    events.sort_by_key(|&(time, order, _)| (time, order));
    let (mut current, mut peak) = (0_i64, 0_i64);
    for (_, _, delta) in events {
        current += delta;
        peak = peak.max(current);
    }
    peak as u32
}

fn job(id: u32, kind: TaskKind, duration_ms: u64) -> Task {
    let cpu_cost = match kind {
        TaskKind::Io => 10,
        TaskKind::Cpu => 35,
    };
    Task {
        id,
        kind,
        duration_ms,
        cpu_cost,
    }
}

fn waiting(task: Task, arrived_ms: u64) -> WaitingTask {
    WaitingTask {
        task,
        arrived_at: Duration::from_millis(arrived_ms),
    }
}

/// Complaint 1: "it feels like only 1 worker is running". Eight cheap jobs
/// that all fit at once must run side by side, not one after another.
#[test]
fn eight_workers_run_jobs_in_parallel() {
    let mut queue = VecDeque::new();
    for id in 1..=8 {
        queue.push_back(job(id, TaskKind::Io, 150));
    }
    let result = run_tasks(queue, Duration::ZERO);
    assert_eq!(result.counters.completed, 8);
    let overlap = max_overlap(&result.tasks, |_| 1);
    assert!(overlap >= 4, "at most {overlap} jobs ever ran at once");
    // Serial execution would take 8 x 150 ms = 1.2 s.
    assert!(
        result.makespan() < Duration::from_millis(700),
        "makespan {:?}",
        result.makespan()
    );
}

/// Complaint 2: "the budget goes over 100 when lots of jobs show up". A burst
/// of expensive jobs may never reserve, or execute, more than the budget.
#[test]
fn budget_never_exceeds_limit_during_a_burst() {
    let mut queue = VecDeque::new();
    for id in 1..=12 {
        queue.push_back(job(id, TaskKind::Cpu, 40));
    }
    for id in 13..=30 {
        queue.push_back(job(id, TaskKind::Io, 40));
    }
    let result = run_tasks(queue, Duration::ZERO);
    assert_eq!(result.counters.completed, 30);
    assert!(
        result.counters.peak_cpu <= CPU_BUDGET,
        "peak budget {}",
        result.counters.peak_cpu
    );
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    let executing_cost = max_overlap(&result.tasks, |record| record.cpu_cost);
    assert!(
        executing_cost <= CPU_BUDGET,
        "jobs costing {executing_cost} executed at the same time"
    );
    for sample in &result.samples {
        assert!(sample.counters.cpu_reserved <= CPU_BUDGET);
    }
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn dispatch_reserves_slot_and_budget_before_start() {
    let mut counters = Counters::default();
    let task = job(1, TaskKind::Cpu, 10);
    Solution::on_dispatch(&mut counters, &task);
    assert_eq!(counters.dispatched, 1);
    assert_eq!(counters.workers_reserved, 1);
    assert_eq!(counters.cpu_reserved, 35);
    let free = Solution::free_cap(&counters);
    assert_eq!(
        (free.slots, free.budget),
        (NUM_WORKERS - 1, CPU_BUDGET - 35)
    );
    Solution::on_start(&mut counters, &task);
    assert_eq!(counters.started, 1);
    assert_eq!(counters.cpu_reserved, 35, "start must not reserve again");
    assert_eq!(counters.peak_cpu, 35);
}

/// Complaint 3: "jobs stop running if there's a quiet pause". Jobs arriving
/// after everything so far has finished must still run.
#[test]
fn jobs_after_a_quiet_pause_still_run() {
    let arrival_times = [0, 5, 250, 255, 500]
        .into_iter()
        .map(Duration::from_millis)
        .collect();
    let mut queue = VecDeque::new();
    for id in 1..=5 {
        queue.push_back(job(id, TaskKind::Io, 20));
    }
    let result = run_tasks_at(queue, arrival_times);
    assert_eq!(result.counters.completed, 5);
    assert_eq!(result.tasks.len(), 5);
    assert!(result.tasks[4].start >= Duration::from_millis(500));
}

/// The manager stops only when arrivals are closed and nothing waits.
#[test]
fn should_stop_requires_closed_arrivals() {
    let idle = Counters {
        arrived: 3,
        dispatched: 3,
        started: 3,
        completed: 3,
        ..Counters::default()
    };
    assert!(!Solution::should_stop(&idle, true, false));
    assert!(!Solution::should_stop(&idle, false, true));
    assert!(Solution::should_stop(&idle, true, true));
    assert!(Solution::should_stop(&Counters::default(), true, true));
}

// --- Dispatch policy -------------------------------------------------------

/// Free capacity while `cpu` Cpu jobs and `io` Io jobs are reserved.
fn free_with(cpu: u32, io: u32) -> Capacity {
    Capacity {
        slots: NUM_WORKERS - (cpu + io) as usize,
        budget: CPU_BUDGET - 35 * cpu - 10 * io,
    }
}

/// FIFO stalls behind a Cpu job that does not fit; the policy keeps the
/// budget busy with an Io job that fits instead.
#[test]
fn policy_does_not_block_behind_a_cpu_job_that_does_not_fit() {
    let mut policy = Solution::default();
    let mut baseline = Baseline::default();
    // Plenty of Io work, so the target is one running Cpu job.
    let jobs = || {
        let mut v = vec![waiting(job(1, TaskKind::Cpu, 100), 0)];
        v.extend((2..=12).map(|id| waiting(job(id, TaskKind::Io, 100), 0)));
        v
    };
    jobs().into_iter().for_each(|j| policy.push(j));
    jobs().into_iter().for_each(|j| baseline.push(j));
    // 1 Cpu + 4 Io running: 25 units free, the Cpu job at the front needs 35.
    let free = free_with(1, 4);
    assert!(baseline.pop(free, Duration::ZERO).is_none());
    let picked = policy.pop(free, Duration::ZERO).expect("an Io job fits");
    assert_eq!(picked.task.kind, TaskKind::Io);
    assert_eq!(picked.task.id, 2, "oldest Io job first");
    assert_eq!(policy.len(), 11);
}

#[test]
fn policy_holds_budget_for_waiting_cpu_jobs() {
    let mut policy = Solution::default();
    for id in 1..=4 {
        policy.push(waiting(job(id, TaskKind::Cpu, 500), 0));
    }
    policy.push(waiting(job(5, TaskKind::Io, 50), 0));
    assert!(policy.pop(free_with(1, 4), Duration::ZERO).is_none());
    let picked = policy.pop(free_with(1, 3), Duration::ZERO).unwrap();
    assert_eq!((picked.task.kind, picked.task.id), (TaskKind::Cpu, 1));
    assert!(policy.pop(free_with(2, 3), Duration::ZERO).is_none());
    let picked = policy.pop(free_with(2, 2), Duration::ZERO).unwrap();
    assert_eq!(picked.task.id, 5);
}

/// Randomized check against a model of the manager: every returned job fits,
/// jobs of one kind leave in arrival order, `len` stays exact, the policy
/// never stalls with nothing running, and every job is dispatched.
#[test]
fn policy_fits_keeps_kind_order_and_never_stalls() {
    use rand::{Rng, SeedableRng, rngs::StdRng};
    let mut rng = StdRng::seed_from_u64(2026);
    for _round in 0..200 {
        let mut policy = Solution::default();
        let total = rng.random_range(1..=60);
        let mut running: Vec<Task> = Vec::new();
        let (mut pushed, mut done) = (0, 0);
        let (mut last_cpu, mut last_io) = (0, 0);
        while done < total {
            match rng.random_range(0..3) {
                0 if pushed < total => {
                    pushed += 1;
                    let kind = if rng.random_bool(0.7) {
                        TaskKind::Io
                    } else {
                        TaskKind::Cpu
                    };
                    let duration = rng.random_range(1..=1000);
                    policy.push(waiting(job(pushed, kind, duration), 0));
                }
                1 if !running.is_empty() => {
                    running.swap_remove(rng.random_range(0..running.len()));
                    done += 1;
                }
                _ => {}
            }
            let closed = pushed == total;
            loop {
                let free = Capacity {
                    slots: NUM_WORKERS - running.len(),
                    budget: CPU_BUDGET - running.iter().map(|t| t.cpu_cost).sum::<u32>(),
                };
                let before = policy.len();
                let Some(next) = policy.pop(free, Duration::ZERO) else {
                    assert!(
                        !(closed && running.is_empty() && before > 0),
                        "policy stalled with {before} jobs waiting and nothing running"
                    );
                    break;
                };
                assert!(free.fits(&next), "returned a job that does not fit");
                assert_eq!(policy.len(), before - 1);
                let last = match next.task.kind {
                    TaskKind::Cpu => &mut last_cpu,
                    TaskKind::Io => &mut last_io,
                };
                assert!(next.task.id > *last, "jobs of one kind left out of order");
                *last = next.task.id;
                running.push(next.task);
            }
        }
        assert!(policy.is_empty());
    }
}

#[test]
fn policy_beats_baseline_on_a_mixed_burst() {
    let burst = || {
        let mut queue = VecDeque::new();
        for group in 0..6 {
            for k in 0..8 {
                let kind = if k < 3 { TaskKind::Cpu } else { TaskKind::Io };
                queue.push_back(job(group * 8 + k + 1, kind, 150));
            }
        }
        Workload {
            arrival_times: vec![Duration::ZERO; queue.len()],
            tasks: queue,
        }
    };
    let fifo = engine::run_workload(burst(), Baseline::default()).unwrap();
    let ours = engine::run_workload(burst(), Solution::default()).unwrap();
    assert_eq!(ours.counters.completed, 48);
    assert!(ours.counters.peak_cpu <= CPU_BUDGET);
    assert!(
        ours.makespan() + Duration::from_millis(150) < fifo.makespan(),
        "policy {:?} vs baseline {:?}",
        ours.makespan(),
        fifo.makespan()
    );
}


/// Every one of the 8 workers takes a job when 8 jobs fit at once.
/// Fails on the original code: one worker held the lock, so only 1-2 workers got jobs.
#[test]
fn all_eight_workers_take_a_job() {
    let mut queue = VecDeque::new();
    for id in 1..=8 {
        queue.push_back(job(id, TaskKind::Io, 200));
    }
    let result = run_tasks(queue, Duration::ZERO);
    let mut workers: Vec<usize> = result.tasks.iter().map(|r| r.worker_id).collect();
    workers.sort();
    workers.dedup();
    assert_eq!(workers.len(), NUM_WORKERS, "workers used: {workers:?}");
}

/// Jobs that were dispatched but not started already use budget, so a third
/// 35-unit job does not fit (the "3 x 35 = 105" example).
/// Fails on the original code: free budget still showed 100.
#[test]
fn dispatched_jobs_count_against_free_budget() {
    let mut counters = Counters::default();
    Solution::on_dispatch(&mut counters, &job(1, TaskKind::Cpu, 10));
    Solution::on_dispatch(&mut counters, &job(2, TaskKind::Cpu, 10));
    let free = Solution::free_cap(&counters);
    assert_eq!(free.budget, 30);
    let third = waiting(job(3, TaskKind::Cpu, 10), 0);
    assert!(!free.fits(&third), "a third 35-unit job must not fit");
    assert!(free.fits(&waiting(job(4, TaskKind::Io, 10), 0)));
    assert_eq!(counters.peak_cpu, 70, "peak is tracked at dispatch");
}

#[test]
#[ignore = "runs the full client workload twice"]
fn compare_solution_with_baseline() {
    let workload = workload::generate_workload();
    let reference = engine::run_workload(workload.clone(), Baseline::default()).unwrap();
    let baseline_dir = reference.save_csv().unwrap();
    let solution = engine::run_workload(workload.clone(), Solution::default()).unwrap();

    for report in [&reference, &solution] {
        assert_eq!(report.tasks.len(), workload.tasks.len());
        for ((record, planned), &due) in report
            .tasks
            .iter()
            .zip(&workload.tasks)
            .zip(&workload.arrival_times)
        {
            assert_eq!(record.id, planned.id);
            assert_eq!(record.kind, planned.kind);
            assert_eq!(record.cpu_cost, planned.cpu_cost);
            assert_eq!(record.requested_duration_ms, planned.duration_ms);
            assert!(record.arrival >= due);
        }
        assert!(report.counters.peak_workers <= NUM_WORKERS);
        assert!(report.counters.peak_cpu <= CPU_BUDGET);
        assert_eq!(report.counters.completed, workload.tasks.len());
    }

    let solution_dir = solution.save_csv().unwrap();
    println!(
        "Baseline records: {} | Solution records: {}",
        baseline_dir.display(),
        solution_dir.display()
    );
    let baseline = reference.makespan().as_secs_f64();
    let candidate = solution.makespan().as_secs_f64();
    println!(
        "Same {} jobs | baseline {baseline:.3} s | solution {candidate:.3} s | time saved {:+.2}%",
        workload.tasks.len(),
        100.0 * (baseline - candidate) / baseline
    );
}