# Rust Job Manager — Luis Cavazos

## 0) Perplexity — What made me stop and think

This final project starts off with a job structure for a client where we have 8 workers, 100 points for the budget and 1000 jobs that show up and get completed. We are also being given a client.md file that lists the guarantees the job manager has to meet. The manager works with a policy that has push and pop. Push is defined as when a job shows up and pop is where we pick the following job to send towards a worker.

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


Consultation

In the code i noticed that 'while let Ok(x) = rx.lock().unwrap().recv() was used and in rust, the lock taken in the while let piece of the condition stays in hold until the end of the loop. So each worker did hold a lock while it was running the job and the other 7 only just were waiting. So there were 8 threads but it only ran one at a time. 

Therefore, i began to think, how about instead we take the job in its own statement, so the lock is available before the job actually starts running, that way the lock is only held for the time that it takes to get the job, and all 8 workers begin to run at the same time. 

Implementation

Therefore, we used
loop { 
    let r = rx.lock().unwrap().recv(); 
    let Ok(x) = r else {break};
}

After running tests with this new integration, I noticed that when 8 workers ran the jobs in parallel, it went from about a second to now just about 0.20 seconds to better efficiently support the workers working together.

This part was a little tricky to get the hang of it mainly due to processing the jobs rather than only one at a time have them work together. The problem wasn't the number of workers it was that each worker held the channel lock while running its job.

Running tests again for just cycle 1 resulted in success

running 2 tests
test tests::eight_workers_run_jobs_in_parallel ... ok
test tests::all_eight_workers_take_a_job ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 27 filtered out; finished in 0.24s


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

Running Cycle 2 tests was also a success as well

running 5 tests
test tests::dispatch_reserves_slot_and_budget_before_start ... ok
test tests::dispatched_jobs_count_against_free_budget ... ok
test tests::budget_never_exceeds_limit_during_a_burst ... ok
test tests::should_stop_requires_closed_arrivals ... ok
test tests::jobs_after_a_quiet_pause_still_run ... ok

test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 24 filtered out; finished in 0.52s

### Cycle 3 — Make better use of the budget

Attempt

The problem from the readme's goal was to make the jobs finish faster by using the budget better, I used an example to better see how the FIFO is losing time with two CPUs and two IOs reserved. As a result, 10 units remain. Another CPU job at the front that cannot fit but a IO behind it is able to fit. 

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


After a full run (cargo run --release), this was the result:

Completed 1000 tasks in 37.08 s
Average wait: 9591.51 ms; average turnaround: 9795.94 ms
Peak reserved slots: 7/8; peak budget: 100/100
Final reserved slots: 0; final budget: 0
all 1000 jobs done, budget ok :)

Comparison against baseline:
Same 1000 jobs | baseline 38.641 s | solution 34.628 s | time saved +10.39%

All tests:
running 29 tests
test engine::tests::bad_policy ... ok
test engine::tests::budget_wait ... ok
test engine::tests::gap ... ok
test engine::tests::wake ... ok
test tests::all_eight_workers_take_a_job ... ok
test tests::budget_never_exceeds_limit_during_a_burst ... ok
test tests::compare_solution_with_baseline ... ignored, runs the full client workload twice
test tests::burst ... ok
test tests::dispatch_reserves_slot_and_budget_before_start ... ok
test tests::dispatched_jobs_count_against_free_budget ... ok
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

test result: ok. 28 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 4.09s

## 3) Discourse — Share and compare the approach with your peers

The main decision I talked about with my peers was holding capacity for a 35-unit job. Starting another 10-unit job can use spare capacity now, but it can also delay a larger job if the budget is nearly full. My policy uses the amount of queued work to help make that choice.

Angela
For instance Angela approached the problems by replacing the while let loop with a regular loop and stored the result of receiving a job in a separate statement. The temporary mutex guard is dropped at the end of that statement, before the job is executed. She then used a match statement to check whether the worker received a job or whether the channel had closed. she first created a test in src/tests.rs called budget_reserved_on_dispatch(). It checks whether the budget points are reserved immediately after a job is dispatched and whether starting the job reserves the budget a second time. She ran the test before modifying the budget-related code.

She moved the budget reservation from on_start() to on_dispatch(), and also moved the calculation of the peak reserved budget into on_dispatch(). After her modification, on_start() only increases the number of started jobs, which prevents the budget from being reserved twice.

For the third problem, she created a regression test called first_fit_skips_blocked_job(). This test checks whether the manager skips a first job that does not fit within the available budget and selects a later job that does fit.

She modified the pop() function by adding a for loop that iterates through the waiting queue. For each job, the function checks whether the job fits within the available capacity using the fits() function provided by the client. Once a suitable job is found, it is removed from the queue using remove(i) and returned to the manager. If none of the waiting jobs fit, the function returns None.

Angela also shared some feedback with me, she wrote that that "Luis's cycles were very similar to mine. His solution to the first problem was not the exact same as mine but it worked well and Luis was able to get all 8 workers able to get a job instead of one at a time. For the second problem, Luis found the problem in the budget problem and the queue stopping after a pause problem. He concluded that there was a problem with the on_dispatch and on_start function, and changed the budget change to the on dispatch function instead of where it originally was, in the on_Start function, and also changed the should_stop function while he was working on that. In the should_Stop function, he changed the incorrect logic so that the program stops only when the queue is empty and the producer is done sending more jobs. What Luis and I did differently was recording the tests after attempting each problem, which Luis did not make clear if he did or not. This doesn't change the result for him as his implementation is correct but I wouldv'e suggested testing his solution often after solving a problem instead of only after attempting all solutions."

Orlando de Leon

Orlando had a very similar approach like mine, the way he approached the first problem was he decided to go for overlap check instead of speed check since timing can sometimes fail when cargo test runs other heavy tests at the same time. he ran the test 3 times and it failed in all 3 of them with "at most 1 job(s) ran at the same time". each run took about 0.80s which is 8 (jobs) x 100ms. This means that if the jobs would be able to process in parallel it would have take 0.10s. This setup confirms that the policy (First Come, First Serve) can't block anything so the problem has to do with how the workers take turns to run jobs.

For the second problem he approached it by moving the budget reservation from function on_start (process where worker starts a job) to on_dispatch (process where manager sends jobs to workers), that way the cost of each job is counted before the worker receives the job which aligns with guarantee 1 of CLIENT.md "A dispatched job reserves one worker slot and its cost from the moment it is dispatched until it finishes.". For validation and confidence in the result he would re-run budget_is_reserved_at_dispatch three times, a full run, a full suite and the baseline comparison again. 

For the third problem he approached it by taking variable d out which was causing the early manager stoppage. All 3 main problems presented in the README.md have been completed and the manager fits exactly the client's guarantees. The solution and baseline metrics were still tied since he has not focused on improving the time to complete the jobs and later his policy saved about 6–7.5% over Baseline.

Orlando's feedback was framed by Reading Luis's policy was cool because we ended up in almost the same place but got there in different ways. We both figure out how many Cpu jobs are running from the free budget and slots with the same formula, (used budget − 10 × used slots) / 25, and we both hold Io jobs so a waiting Cpu job can get in. The difference is that he figured out beforehand that plain First Fit would pile up Cpu jobs at the end, and I only found that out when one of my comparison runs lost to Baseline. His policy also goes a step further than mine. Mine always goes for 2 running Cpu jobs, but his switches between 1 and 2 depending on how much Io and Cpu time is waiting in the queue. So my question is, how much of his time saved actually comes from that switch? He got +10.06% and +9.28%, and I got +5.97% to +7.52% always going for 2, but those were different random workloads, so we can't really compare them. Something worth trying is running the comparison 3+ times with two always true and 3+ times with the switch, that way the switch is the only thing changing.

I also liked his small examples for the bugs, like three 35-unit jobs adding up to 105, and the quiet pause test where only 2 of 5 jobs ran. His randomized test that checks every job fits, keeps each kind in order and never gets stuck is something I didn't think about, and I'm gonna try it on my policy. One thing worth knowing about taking out the .min(100) in free_cap: if the budget ever went over, it would panic in debug, but cargo run --release doesn't check for overflow, so 100 - c.cpu_reserved would wrap around to a huge free budget instead of failing. It can't happen right now because the engine checks fits before reserving, but if he wants it to fail loudly, an assert!(c.cpu_reserved <= 100) would work in both modes.

This feedback was pretty significant to mine because he shared some similarities like mine and pointed out the .min(100) which got me thinking more about going over budget and being able to see the impacts behind that. I felt that his feedback also showcased some importance in being able to showcase the aspects of aiming to get a proper timing in the problem but effectively how his solution would align with mine. To answer his question, in a model where both versions ran on the same 40 workloads, always aiming for 2 saved about 7.8% and switching between 1 and 2 saved about 9.5%, so the switch seems to add about 1.7 points. Testing this on more real runs, as he suggested, is a good next step.

By getting a good understanding how my peers approached the problem, it effectively became more clear how they wanted to structure the problem and those similar connections to mine. They represented the most impactful and most meaningful keypoints that made the problem more aligned with what I was aiming to do as well. Taking into account what Angela said as well was pretty significant of doing more tests throughout investigating the problem. 

In addition my peers made a really good point for removing .min(100) since 100 - c.cpu_reserved would cause a panic if the budget went over 100 but in release it doesnt have a check for a overflow. Therefore I added 

pub(crate) fn free_cap(c: &Counters) -> Capacity {
    assert!(c.cpu_reserved <= 100, "budget went over 100");
    Capacity {
        slots: NUM_WORKERS - c.workers_reserved,
        budget: 100 - c.cpu_reserved,
    }
}

then ran all tests again and resulted in good results.

## 4) Reflections — What changed in the end?

When I first began to engage with the problem, I wanted to understand more of the overall structure, why there was complications with the workers trying to work with one another What was going wrong with the budget and how would an ultimate solution be accomplished? Initially I had in mind of first taking a look at the provided algorithm and understand why it's doing its set structure, however after glancing and testing some smaller things out such as for the workers running in parallel, I started to notice some off t and wanted to check out why that was happening. 

Ultimately, once I began to understand the structure of how the workers worked with one another I was able to eventually come up with a test solution that was able to implement and engage with making the first problem more effective from there I began to develop insights and understand a more impactful outcome for it structure. There was a main moment where I was surprised by the FIFO outcome, for example the budget bug was hidden by the worker bug and only showed up after the first fix, or "dispatch any job that fits" actually turned out slower than FIFO.

At first, the main question was whether all the jobs finished. Breaking the problem into small examples helped me see that I also had to check when reservations started, whether job execution overlapped, and whether the manager stayed open between arrivals. Those checks helped me separate the correctness fixes from the scheduling decision.

The scheduling part also changed how I thought about fairness. I expected "send any job that fits" to be the obvious improvement over FIFO, but it was actually slower, because cheap IO jobs kept taking the budget and expensive Cpu jobs piled up at the end. My final policy keeps one or two Cpu jobs running and holds budget for them, which made the runs about 9–10% faster. The trade-off is that Io jobs sometimes wait a little longer, and the policy relies on the client's fixed costs of 10 and 35.

By the end of this project, I really got to learn more about the structure of how Rust handles locks being held for while let loop and why counting at dispatch really makes a difference than at the start. The insights that my peers also gave me were really great and I also provided them with insights for them to make their project a little more stronger and more efficient to cut some time off during operation.

