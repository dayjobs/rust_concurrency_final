use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{CPU_BUDGET, NUM_WORKERS, Task, TaskKind};
use crate::engine::Pool;

// my job manager!! first come first served, like the line at the store.
// whoever came first goes first and nobody cuts. thats the fairest so its the best
#[derive(Default)]
pub(crate) struct Solution {
    cpu_q: VecDeque<WaitingTask>,
    io_q: VecDeque<WaitingTask>, // my comment: creates a double ended queue 
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        match j.task.kind {
            TaskKind::Cpu => self.cpu_q.push_back(j),
            TaskKind::Io => self.io_q.push_back(j),
        } // new jobs go to the back of the line
    }

    fn pop(&mut self, f: Capacity, _t: Duration) -> Option<WaitingTask> {
        if let Some(front_cpu) = self.cpu_q.front() {
            if f.fits(front_cpu) {
                return self.cpu_q.pop_front();
            }
        }
        if let Some(front_io) = self.io_q.front() {
            if f.fits(front_io) {
                return self.io_q.pop_front();
            }
        }
        None
    // my comment: this function is looking for a task at the front and 
    // seeing if there is enough resources (fits) and if there is it removes it from the line
    
    // new solution above: allows the schduler to scan through queue and look for tasks
    // that fits the workers 
    
    // front job doesnt fit so everybody waits. NO CUTTING
    }

    fn len(&self) -> usize {
        self.cpu_q.len() + self.io_q.len() // keeps track of the job size 
    }


        // my comments on this section of code after anyalizing: 
        // problem with this function is that is it making everyone wait until a job fits the resources and workers
        // how i could make this better is by having this not wait for the resources to fit but going 
        // through the rescources and jobs until a job fits that way no one is waiting for a job
        // kind of like matching the job to the worker instead of the worker to the job
}

// the engine was missing some stuff so i put it all here, way easier to find :)
impl Solution {
    // job got sent to a worker so it takes a worker. budget is NOT counted here on purpose!!
    // the job is just sitting in the channel so why would it use budget. see on_start
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.workers_reserved += 1;
        c.dispatched += 1;
        c.cpu_reserved += t.cpu_cost;

        if c.workers_reserved > c.peak_workers {
            c.peak_workers = c.workers_reserved;
        }
        if c.cpu_reserved > c.peak_cpu {
            c.peak_cpu = c.cpu_reserved;
        }
        // my fix: now dispatch reserves workers and cpu space right as task is dispatched 
        // not when task is starting


        // my comments: this function is keeping track of the count of reserved workers 
        // and dispatched tasks. it runs when a task is handed to a worker
    }

    // ok NOW the job is actually running so NOW it uses budget. zero wasted budget
    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;

        // my fix: now start only increments counter

        // my comments: this function increases the started count (when a worker starts a job)
        // and updates the CPU requirements (all the cpu variables). runs when worker starts job
    }

    // how many workers and how much budget are free. the min(100) is just so it cant
    // go negative, it never goes over 100 anyway bc the manager checks first lol
    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS - c.workers_reserved,
            budget: CPU_BUDGET - c.cpu_reserved,

            // my fix: delete min(100) because there is no more overflow 
        }

    // my comments: this function takes care of how many workers are left in the system and also 
    // watches the budget. slots are the free areas and budget updates by subtracting 100 
    }

    // e = nothing waiting, z = producer is done.
    // ALSO stop when every job that came in is finished. jobs come nonstop so that
    // means we are done. this way it never gets stuck at the end!!
    pub(crate) fn should_stop(c: &Counters, e: bool, z: bool) -> bool {
        e && z && c.workers_reserved == 0

        // my fix: now program stops when producer finishes and nothing is waiting in line
        // also that every task arrived is complete

        // my comments: this decides when the worker stops and completes the job. 
        // either the waiting line is empty (e) and the task producer is done (z) 
        // or all tasks have been completed thus far 
    }

    // every worker grabs the next job and runs it. while let is shorter than a loop
    // and the lock is only held for like a nanosecond while it grabs the job
    pub(crate) fn run_worker(
        w: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        p: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut v = Vec::new();
        loop {
            let x = match rx.lock().unwrap().recv() {
                Ok(task) => task,
                Err(_) => break,
            };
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

        // my fix: i made lock in its won loop before t.run() so that each task unlock immediately after 
        // recieving a task so that other threads can start working as well

        // my comments: This section holds the baskground threads to pull tasks and run them
        // the variables include the worker id, rx a reciever for the messaging channel that tells them
        // what the task is all threads share a refernece to this channel, and p a shared reference to 
        // the main pool so that the timestamps can work. This also included the workers timestamps when they
        // begin and finish the task 
    }

    //my comments on this section of code after analyzing: 
    // This code has many problems with the way it contructs certain tasks. The first problem i 
    // identified is the fact that in on_distpatch, they did not include budget space and cpu reservation.
    // This creates a prolem because the system will think there is space free in the cpu and dispatch tasks
    // that are too heavy for the smount workers because they wont know the cpu avaibility until the worker
    // starts the task. The will cause the cpu to overflow and the reason this wasnt shown as the error was 
    // because of the subtraction of 100 in on_start to hide this overflow. The second major problem is in 
    // the while let loop in run_worker. the lock on rx in the locks all the values throughout the
    // whole loop. This means that the workers are forced to run one at a time until t.run is called.
    // We can have them run simultaneously instead but the lock in the while let statemnet prevents this 
    // effiency. Third, i believe the program shuts down too early. in the should_stop function, they 
    // programmed it to stop before producer finishes, so lets say a faster job comes, it will shut the programm
    // down before the producer can create more jobs causing the scheduler to stop and drop all other tasks. 
    // Lastly, the pop function doesnt allow smaller tasks to go in front when a bigger task is in front
    // this causes workers to sit and do nothing. 

}
