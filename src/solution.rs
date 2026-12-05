use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{NUM_WORKERS, Task, TaskKind};
use crate::engine::Pool;

// my job manager!! first come first served, like the line at the store.
// whoever came first goes first and nobody cuts. thats the fairest so its the best
// served. but the next job is picked so the budget stays full: keep 1 or 2 Cpu jobs
// running (picked from how much work of each kind is waiting) and fill the rest with Io
#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
    cpu_ms: u64, 
    io_ms: u64,  
    two: bool,   
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        
        match j.task.kind {
            TaskKind::Cpu => self.cpu_ms += j.task.duration_ms,
            TaskKind::Io => self.io_ms += j.task.duration_ms,
        }
        self.q.push_back(j); // new jobs go to the back of the line
    }

    // made everybody wait while workers and budget sat idle
    fn pop(&mut self, f: Capacity, _t: Duration) -> Option<WaitingTask> {
        if self.q.is_empty() || f.slots == 0 {
            return None;
        }
        // 2 Cpu + 3 Io drains Io 1.5x as fast as Cpu, 1 Cpu + 6 Io drains it 6x as fast.
        // switch only past those ratios so the mix doesnt flip back and forth
        if self.io_ms * 2 < self.cpu_ms * 3 {
            self.two = true;
        } else if self.io_ms > self.cpu_ms * 6 {
            self.two = false;
        }
        let c = self.q.iter().position(|j| j.task.kind == TaskKind::Cpu); // oldest Cpu job
        let i = self.q.iter().position(|j| j.task.kind == TaskKind::Io); // oldest Io job
        let want: usize = match c {
            None => 0,
            Some(_) if self.two => 2,
            Some(_) => 1,
        };
        // running Cpu jobs: 35c + 10i = used budget and c + i = used slots
        let used_b = 100 - f.budget;
        let used_s = (NUM_WORKERS - f.slots) as u32;
        let running = (used_b.saturating_sub(10 * used_s) / 25) as usize;
        let missing = want.saturating_sub(running);
        let cpu_fits = c.is_some_and(|k| f.fits(&self.q[k]));

        let k = if missing > 0 && cpu_fits {
            c // below the target: start the oldest Cpu job
        } else if i.is_some_and(|k| {
            // Io job, but keep budget and slots free for the Cpu jobs we still want
            let held = c.map_or(0, |x| self.q[x].task.cpu_cost) * missing as u32;
            f.fits(&self.q[k]) && f.budget - self.q[k].task.cpu_cost >= held && f.slots > missing
        }) {
            i
        } else if cpu_fits {
            c // nothing better to do with this budget
        } else if f.slots == NUM_WORKERS && f.budget == 100 {
            Some(0) // nothing is running so anything fits, never get stuck
        } else {
            None // wait for a job to finish
        }?;

        let j = self.q.remove(k)?;
        match j.task.kind {
            TaskKind::Cpu => self.cpu_ms -= j.task.duration_ms,
            TaskKind::Io => self.io_ms -= j.task.duration_ms,
        }
        Some(j)
    }

    fn len(&self) -> usize {
        self.q.len()
    }
}

// the engine was missing some stuff so i put it all here, way easier to find :)
impl Solution {
    // job got sent to a worker so it takes a worker.
    // manager send too many jobs and the budget went past 100
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.workers_reserved += 1;
        c.cpu_reserved += t.cpu_cost; 
        c.dispatched += 1;
        if c.workers_reserved > c.peak_workers {
            c.peak_workers = c.workers_reserved;
        }
        if c.cpu_reserved > c.peak_cpu {
            c.peak_cpu = c.cpu_reserved;
        }
    }

    // ok NOW the job is actually running.
    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }

    // how many workers and how much budget are free.
    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS - c.workers_reserved,
            budget: 100 - c.cpu_reserved,
        }
    }

    // e = nothing waiting, z = producer is done.
    pub(crate) fn should_stop(_c: &Counters, e: bool, z: bool) -> bool {
        e && z
    }

    // every worker grabs the next job and runs it.
    pub(crate) fn run_worker(
        w: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        p: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut v = Vec::new();
        loop {
            let r = rx.lock().unwrap().recv(); // lock is released at the end of this line
            let Ok(x) = r else { break };
            let t = x.task;
            let a = p.start_task(w, &t);
            t.run();
            let b = p.finish_task(w, &t);
            v.push(TaskRecord {
                id: t.id,
                kind: t.kind,
                worker_id: w,
                cpu_cost: t.cpu_cost,
                requested_duration_ms: t.duration_ms,
                arrival: x.arrived_at,
                start: a - p.origin(),
                finish: b - p.origin(),
            });
        }
        v
    }
}