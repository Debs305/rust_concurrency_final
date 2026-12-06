# Rust Job Manager — Luis Cavazos

## 0) Perplexity — What made me stop and think

This final project starts off with a job structure for a client where we have 8 workers, 100 points for the budget and 1000 jobs that show up and get completed. We are also being given a client.md file that contains fair structured that are relevant towards completing the job. The way that the manager is engaging with a policy that has push and pop embedded. Push is defined as when a job shows up and pop is where we pick the following job to send towards a worker.

In this early insights regarding the program, I want to explore more ways of how the client and the developer engaged with one another, along with seeing how the budget would be allocated and how it will play out throughout the iterations of the structure in the code.

In addition, the handoff describes jobs running one at a time, budget going over 100, and jobs getting skipped after a quiet pause. I wanted to understand how those smaller things going through the code could happen if the program could still finish a large mass or burst of jobs. A burst can check whether all of those jobs finish, but it trully doesn't show whether they ran side by side or whether a later job can still arrive after the queue has emptied, that is sticking out with me when understanding the problem however I do plan to see this how it effectively works throughout. 

## 1) Comprehension — Understand the problem

From understanding the problem, and also similarly mentioned earlier, I am now a senior developer that is going to take over a project in a high up institution that was completed from a junior developer regarding the manager for a job. 

This manager is working with a set structure and the following values are the numbers that the manager is working with. 1000 jobs, 100 budget points, and 8 workers. 

However, there are some inconsistencies that are noted in the team once they are actually working. Some of the inconsistencies include:

- Only 1 worker is running
- The budget goes way higher than anticipated when lots of jobs show up
- Jobs stop running if there is a delay or quiet period

A job needs a slot and budget as soon as the manager dispatches it. Both stay reserved until the job finishes. There are eight slots and 100 budget units. An IO job costs 10 and a Cpu job costs 35, and both kinds perform CPU work. 

The ultimate goal for this problem is to effectively enhancing the code so it improves on the time needed to complete the jobs. Through engaging with the code i will aim to get them work together, budget constraints, and the jobs stopping after a quiet pause
## 2) Engagement — Work through the problem


### Cycle 1 — Get the workers running together

Attempt

In the initial problem, some people on the team claim that only 1 worker is running, I saw that the workers did not work together, even though the README said they did because there were 8 worker threads and each worker just grabs a job from the channel and runs it.

When i saw that the workers did not work together, although the instructions said that they did because 8 worker threads were there and each worker just grabs a job from the channel and runs it so the lock isnt used.

Consultation

In the code i noticed that 'while let Ok(x) = rx.lock().unwrap().recv() was used and in rust, the lock taken in the while let piece of the condition stays in hold until the end of the loop. So each worker did hold a lock while it was running the job and the other 7 only just were waiting. So there were 8 threads but it only ran one at a time. 

Therefore, i began to think, how about instead we take the job in its own statement, so the lock is available before the job actually starts running, that way the lock is only held for the time that it takes to get the job, and all 8 workers begin to run at the same time. 

Implementation

Therefore, we used
loop { 
    let r = rx.lock().unwrap().recv(); 
    let Ok(x) = r else {break}
}

After running tests with this new integration, I noticed that when 8 workers ran the jobs in parallel, it went from about a second to now just about 0.20 seconds to better efficiently support the workers working together.

This part was a little tricky to get the hang of it mainly due to processing the jobs rather than only one at a time have them work together. The problem wasn't the number of workers it was that each worker held the channel lock while running its job.


### Cycle 2 — Reserve budget and waiting through quiet periods

Attempt

When going through the read me, i noticed that the budget is only going over 100 when lots of jobs show up. The proposed solution from the readme states that they only added a budget when a worker actually starts running a job so that we dont waste budget on jobs just sitting in the channel. Plus the manager is checking how much budger is truly free before sending anything so it cant pass 100.

I looked at how solution.rs actually keeps track of the budget when a job is sent out. There are two ways that it does it, on_dispatch runs when the manager sends a job to a worker, and on_start runs when a worker actually starts it.

In the original code, on_dispatch only reserved a worker slot.
I worked through three 35-unit jobs arriving together. The manager sends job 1 and checks the free budget with free_cap. It still shows 100 free, because job 1 hasn't started yet. The same thing happens for job 2 and job 3. When all three start, they use 105 units, which is more than the budget. In a test with a burst of jobs, the budget reached 280 out of 100.

I also looked at should_stop, which decides when the manager quits:

let d = c.completed > 0 && c.completed == c.arrived;
e && (z || d)

It stopped as soon as every job so far had finished (d), even if more jobs were still coming. In a test where jobs came in, then a gap, then more jobs, only the first 2 of 5 jobs ran.

Consultation

I checked both cases against the reservation and shutdown rules in CLIENT.md. The reservation rule says a dispatched job reserves one worker slot and its cost from the moment it is dispatched until it finishes, so charging the budget at start breaks it. The shutdown rule says the manager keeps running through quiet periods and stops only after the producer has submitted every job and no job is waiting, so stopping during a gap breaks it.

I also noticed that free_cap used 100 - c.cpu_reserved.min(100). The min(100) hid the overrun instead of exposing it, so a budget over 100 just looked like 0 free.

Implementation

I moved the budget charge to on_dispatch, where the slot is already reserved. on_dispatch also updates the peak budget now. on_start now only updates the start count, so the budget isn't charged twice. I removed the min(100) from free_cap, so it is just 100 - c.cpu_reserved.

I also changed should_stop to require closed arrivals and an empty queue using the following code:

pub(crate) fn should_stop(_c: &Counters, e: bool, z: bool) -> bool {
 e && z // nothing waiting AND the producer is done
}

From this code, the tests check the budget at dispatch engaged with the peak budget during a mixed burst and whether jobs submitted after quiet periods still finish.

With this implementation, the budget would never go over 100 even during the full runs with 1000 jobs. In the quiet-pause test, all 5 jobs had finished instead of only the first 2. But now all of the 7 client tests that had been failing because of these bugs now actually pass good with these changed added.

### Cycle 3 — Make better use of the budget

Attempt

The problem from the readme focused on better allocating for the budget, I used an example to better see how the FIFO is losing time with two CPUs and two IOs reserved. As a result, 10 units remain. Another CPU job at the front that cannot fit but a IO behind it is able to fit. 

The original pop looked at just the front
if f.fits(&self.q[0]) {
    return self.q.pop_front();
}

This was an issue when i was overlooking it. If the front job doesn't fit, then everyone waits, even jobs that actually would fit. Workers and the budget sit unused on the full 1000-run. 

I also thought about the simple fix: send any job that fits. But that's even slower. Io jobs keep grabbing every 10 units that free up, so a Cpu job never gets the 35 units it needs. The Cpu jobs pile up, and at the end only Cpu jobs are left, running just two at a time.

Consultation

I consulted Claude to understand more of how client workload costs to compare two mixes that fit the budget. Two Cpu and three Io jobs use 100 units, while one Cpu and six Io jobs use 95. I used those mixes to reason about how much work of each kind the policy could run together.

The budget is what slows the run down, not the 8 workers. So to finish faster, the policy has to keep the budget as full as possible, and not let either kind of job pile up at the end.

Implementation

To implement this problem, I kept the the q line for the VecDeque and added these fields to the solution

pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
    cpu_ms: u64, // total time of waiting Cpu jobs
    io_ms: u64,  // total time of waiting Io jobs
    two: bool,   // target is 2 Cpu jobs (else 1)
}

Push is able to add the job towards the back of the line and add its time to cpu_ms or io_ms.

For pop, this policy is able use those totals in order to pick a target for the CPU jobs.

if self.io_ms * 2 < self.cpu_ms * 3 {
    self.two = true;   // Io time < 1.5 x Cpu time -> target 2
} else if self.io_ms > self.cpu_ms * 6 {
    self.two = false;  // Io time > 6 x Cpu time -> target 1
}

The way this works is that the target goes to twofor the queued IO time is less than 1.5 times the CPU time, and ultimately drops to one when it is more than six times.

To know how many Cpu jobs are already running, pop works it out from the free budget and free slots, using the fact that Cpu costs 35 and Io costs 10. Then pop sends the oldest Cpu job if fewer are running than the target. Otherwise it sends the oldest Io job, but only if that still leaves enough room for the Cpu job we want. This stops Cpu jobs from being starved.


After running all tests, this was the result from the terminal:

Completed 1000 tasks in 37.74 s
Average wait: 8944.41 ms; average turnaround: 9147.78 ms
Peak reserved slots: 7/8; peak budget: 100/100
Final reserved slots: 0; final budget: 0
all 1000 jobs done, budget ok :)
Saved 1000 task records and 376 monitor samples to runs/1796517061167-98411

Same 1000 jobs | baseline 42.189 s | solution 37.947 s | time saved +10.06%


running 27 tests
test engine::tests::bad_policy ... ok
test engine::tests::budget_wait ... ok
test engine::tests::gap ... ok
test engine::tests::wake ... ok
test tests::burst ... ok
test tests::compare_solution_with_baseline ... ignored, runs the full client workload twice
test tests::budget_never_exceeds_limit_during_a_burst ... ok
test tests::dispatch_reserves_slot_and_budget_before_start ... ok
test tests::cpu_budget_limits_expensive_tasks ... ok
test tests::empty_queue_shuts_down_cleanly ... ok
test tests::impossible_task_is_rejected - should panic ... ok
test tests::eight_workers_run_jobs_in_parallel ... ok
test tests::monitor_snapshots_are_consistent_and_end_idle ... ok
test tests::jobs_after_a_quiet_pause_still_run ... ok
test tests::policy_does_not_block_behind_a_cpu_job_that_does_not_fit ... ok
test tests::policy_fits_keeps_kind_order_and_never_stalls ... ok
test tests::policy_holds_budget_for_waiting_cpu_jobs ... ok
test tests::producer_follows_a_scheduled_arrival_time ... ok
test tests::random_arrivals_start_at_zero_never_decrease_and_average_the_mean_gap ... ok
test tests::random_durations_are_whole_milliseconds_at_least_one_and_average_the_mean ... ok
test tests::should_stop_requires_closed_arrivals ... ok
test tests::task_timings_follow_arrival_start_and_completion ... ok
test tests::timing_calculations_and_csv_export_use_milliseconds ... ok
test tests::worker_slots_limit_low_cost_tasks ... ok
test tests::workers_accept_tasks_when_arrivals_are_slower_than_processing ... ok
test tests::zero_cost_tasks_still_need_worker_slots ... ok
test tests::policy_beats_baseline_on_a_mixed_burst ... ok

test result: ok. 26 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 3.95s

## 3) Discourse — Share and compare the approach with your peers

The main decision I  plan to talk to my peers about is a discussion to hold capacity for a 35-unit job. Starting another 10-unit job can use spare capacity now, but it can also delay a larger job if the budget is nearly full. My policy uses the amount of queued work to help make that choice.

In a test run of  this version passed 26 tests with zero failures. The separate release benchmark passed on the same 1,000 generated jobs and arrival schedule. FIFO finished in 38.282 seconds, and my policy finished in 34.728 seconds, a 9.28% reduction in time to last completion in this run.

I was able to talk to my peers and they said

## 4) Reflections — What changed in the end?

When I first began to engage with the problem, I wanted to understand more of the overall structure, why there was complications with the workers trying to work with one another What was going wrong with the budget and how would an ultimate solution be accomplished? Initially I had in mind of first taking a look at the provided algorithm and understand why it's doing it set structure, however after glancing and testing some smaller things out such as for the workers running in parallel, I started to notice some off t and wanted to check out why that was happening. 

Ultimately, once I began to understand the structure of how the workers worked with one another I was able to eventually come up with a test solution that was able to implement and engage with making the first problem more effective from there I began to develop insights and understand a more impactful outcome for it structure.

At first, the main question was whether all the jobs finished. Breaking the problem into small examples helped me see that I also had to check when reservations started, whether job execution overlapped, and whether the manager stayed open between arrivals. Those checks helped me separate the correctness fixes from the scheduling decision.

