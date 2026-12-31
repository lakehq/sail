// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use indexmap::IndexSet;
use log::{error, warn};

use crate::driver::task_assigner::state::{TaskSlot, WorkerResource};
use crate::driver::task_assigner::{TaskAssigner, TaskRegion};
use crate::error::{ExecutionError, ExecutionResult};
use crate::id::{JobId, TaskKey, WorkerId};
use crate::job_graph::TaskPlacement;
use crate::task::scheduling::{
    TaskAssignment, TaskAssignmentGetter, TaskSetAssignment, TaskStreamAssignment,
};

impl TaskAssigner {
    pub fn count_worker_demands(&self) -> usize {
        let enqueued_slots = self.enqueued_worker_slots();
        let vacant_slots = self
            .workers
            .values()
            .map(|worker| match worker {
                WorkerResource::Active { task_slots, .. } => {
                    task_slots.iter().filter(|x| x.is_vacant()).count()
                }
                WorkerResource::Inactive => 0,
            })
            .sum::<usize>();
        let required_slots = enqueued_slots.saturating_sub(vacant_slots);
        let active_workers = self
            .workers
            .values()
            .filter(|worker| matches!(worker, WorkerResource::Active { .. }))
            .count();
        let allowed_workers = if self.options.worker_max_count == 0 {
            usize::MAX
        } else {
            self.options.worker_max_count.saturating_sub(active_workers)
        };
        required_slots
            .div_ceil(self.options.worker_task_slots)
            .min(allowed_workers)
    }

    pub fn request_initial_workers(&self, worker_initial_count: usize) -> usize {
        let active_workers = self
            .workers
            .values()
            .filter(|worker| matches!(worker, WorkerResource::Active { .. }))
            .count();
        let requested_workers = worker_initial_count.saturating_sub(active_workers);
        if self.options.worker_max_count == 0 {
            requested_workers
        } else {
            requested_workers.min(self.options.worker_max_count.saturating_sub(active_workers))
        }
    }

    pub fn activate_worker(&mut self, worker_id: WorkerId) {
        let resource = WorkerResource::Active {
            task_slots: vec![TaskSlot::default(); self.options.worker_task_slots],
            local_streams: IndexSet::new(),
        };
        match self.workers.entry(worker_id) {
            indexmap::map::Entry::Vacant(entry) => {
                warn!("worker {worker_id} was not pending");
                entry.insert(resource);
            }
            indexmap::map::Entry::Occupied(mut entry) => match entry.get() {
                WorkerResource::Active { .. } => warn!("worker {worker_id} is already active"),
                WorkerResource::Inactive => {
                    warn!("worker {worker_id} was inactive");
                    entry.insert(resource);
                }
            },
        }
    }

    pub fn deactivate_worker(&mut self, worker_id: WorkerId) {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            warn!("worker {worker_id} not found");
            return;
        };
        match worker {
            WorkerResource::Active { .. } => {
                *worker = WorkerResource::Inactive;
            }
            WorkerResource::Inactive => {
                warn!("worker {worker_id} is already inactive");
            }
        }
    }

    pub fn enqueue_tasks(&mut self, region: &TaskRegion) -> ExecutionResult<()> {
        let required_slots = region
            .tasks
            .iter()
            .filter(|(placement, _)| matches!(placement, TaskPlacement::Worker))
            .count();
        let max_slots = self
            .options
            .worker_max_count
            .saturating_mul(self.options.worker_task_slots);
        if self.options.worker_max_count != 0 && required_slots > max_slots {
            return Err(ExecutionError::InvalidArgument(format!(
                "task region requires {required_slots} worker task slots, but the configured maximum is \
                 {max_slots} given a maximum of {} workers with {} task slots per worker",
                self.options.worker_max_count, self.options.worker_task_slots,
            )));
        }
        self.task_queue.push_back(region.clone());
        Ok(())
    }

    pub fn exclude_task(&mut self, key: &TaskKey) {
        self.task_queue.retain(|x| !x.contains(key));
    }

    #[cfg(test)]
    pub(crate) fn assign_tasks(&mut self) -> Vec<TaskSetAssignment> {
        self.assign_pending_tasks(|_| true)
    }

    /// Drop obsolete regions as they reach the front of the queue, stopping at
    /// the first pending region that cannot fit in the available slots.
    pub fn assign_pending_tasks(
        &mut self,
        mut is_pending: impl FnMut(&TaskRegion) -> bool,
    ) -> Vec<TaskSetAssignment> {
        let mut assignments = vec![];
        let mut assigner = self.build_worker_task_slot_assigner();

        while let Some(region) = self.task_queue.pop_front() {
            if !is_pending(&region) {
                continue;
            }
            match assigner.try_assign_task_region(region) {
                Ok(x) => assignments.extend(x),
                Err(region) => {
                    // The region cannot be successfully assigned as a whole
                    // due to insufficient worker task slots.
                    // Put the region back to the queue and try again later.
                    // We must put the region back to the front of the queue to
                    // avoid starvation.
                    // This does result in head-of-line blocking, but we would
                    // like the regions to be assigned in the same order as they
                    // are enqueued.
                    self.task_queue.push_front(region);
                    break;
                }
            }
        }

        // Update the driver and worker based on the assignments.
        for assignment in assignments.iter() {
            match assignment.assignment {
                TaskAssignment::Driver => {
                    self.driver.add_task_set(assignment.set.clone());
                }
                TaskAssignment::Worker { worker_id, slot } => {
                    let Some(worker) = self.workers.get_mut(&worker_id) else {
                        error!("worker {worker_id} not found");
                        continue;
                    };
                    worker.add_task_set(slot, assignment.set.clone());
                }
            }
            for key in assignment.set.tasks() {
                self.task_assignments
                    .entry(key.job_id)
                    .or_default()
                    .insert(key.clone(), assignment.assignment.clone());
            }
        }

        assignments
    }

    /// Drops queued regions, stored task locations, and any remaining slot reservations
    /// for a closed job. Returns active workers whose task slots were freed.
    pub fn forget_job_assignments(&mut self, job_id: JobId) -> Vec<WorkerId> {
        self.task_queue
            .retain(|region| !region.contains_job(job_id));
        self.task_assignments.remove(&job_id);
        self.driver.remove_job_tasks(job_id);
        let mut affected_workers = Vec::new();
        for (worker_id, worker) in self.workers.iter_mut() {
            if worker.remove_job_tasks(job_id) {
                affected_workers.push(*worker_id);
            }
        }
        affected_workers
    }

    pub fn unassign_task(&mut self, key: &TaskKey) -> Option<TaskAssignment> {
        let assignment = self.task_assignments.get(&key.job_id)?.get(key)?;
        match assignment {
            TaskAssignment::Driver => {
                self.driver.remove_task(key);
            }
            TaskAssignment::Worker { worker_id, slot } => {
                let Some(worker) = self.workers.get_mut(worker_id) else {
                    warn!("worker {worker_id} not found");
                    return None;
                };
                worker.remove_task(key, *slot);
            }
        }
        Some(assignment.clone())
    }

    /// Records stream ownership for each resource based on task assignments.
    pub fn track_streams(&mut self, assignments: &[TaskSetAssignment]) {
        for assignment in assignments {
            self.driver.track_storage_streams(&assignment.set);
            self.driver.track_external_streams(&assignment.set);
            match &assignment.assignment {
                TaskAssignment::Driver => {
                    self.driver.track_local_streams(&assignment.set);
                }
                TaskAssignment::Worker { worker_id, .. } => {
                    if let Some(worker) = self.workers.get_mut(worker_id) {
                        worker.track_local_streams(&assignment.set);
                    } else {
                        error!("worker {worker_id} not found");
                    }
                }
            }
        }
    }

    pub fn untrack_local_streams(
        &mut self,
        job_id: JobId,
        stage: Option<usize>,
    ) -> HashSet<TaskStreamAssignment> {
        let mut assignments = HashSet::new();
        if self.driver.untrack_local_streams(job_id, stage) {
            assignments.insert(TaskStreamAssignment::Driver);
        }
        for (worker_id, worker) in self.workers.iter_mut() {
            if matches!(worker, WorkerResource::Active { .. })
                && worker.untrack_local_streams(job_id, stage)
            {
                assignments.insert(TaskStreamAssignment::Worker {
                    worker_id: *worker_id,
                });
            }
        }
        assignments
    }

    pub fn untrack_storage_streams(&mut self, job_id: JobId, stage: Option<usize>) -> bool {
        self.driver.untrack_storage_streams(job_id, stage)
    }

    pub fn untrack_external_streams(&mut self, job_id: JobId, stage: Option<usize>) -> bool {
        self.driver.untrack_external_streams(job_id, stage)
    }

    pub fn active_worker_ids(&self) -> Vec<WorkerId> {
        self.workers
            .iter()
            .filter_map(|(worker_id, worker)| {
                matches!(worker, WorkerResource::Active { .. }).then_some(*worker_id)
            })
            .collect()
    }

    pub fn is_worker_idle(&self, worker_id: WorkerId) -> bool {
        let Some(worker) = self.workers.get(&worker_id) else {
            warn!("worker {worker_id} not found");
            return false;
        };
        match worker {
            WorkerResource::Active {
                task_slots: slots,
                local_streams: streams,
            } => slots.iter().all(|s| s.is_vacant()) && streams.is_empty(),
            WorkerResource::Inactive => false,
        }
    }

    pub fn find_worker_tasks(&self, worker_id: WorkerId) -> Vec<TaskKey> {
        let Some(worker) = self.workers.get(&worker_id) else {
            warn!("worker {worker_id} not found");
            return vec![];
        };
        match worker {
            WorkerResource::Active {
                task_slots: slots, ..
            } => slots
                .iter()
                .flat_map(|x| x.list_tasks().cloned().collect::<Vec<_>>())
                .collect(),
            WorkerResource::Inactive => vec![],
        }
    }

    fn enqueued_worker_slots(&self) -> usize {
        self.task_queue
            .iter()
            .map(|region| {
                region
                    .tasks
                    .iter()
                    .filter(|(placement, _)| matches!(placement, TaskPlacement::Worker))
                    .count()
            })
            .sum()
    }

    /// Builds a snapshot of available task slots across the driver and active workers for assignment.
    fn build_worker_task_slot_assigner(&self) -> TaskSlotAssigner {
        let slots = self
            .workers
            .iter()
            .filter_map(|(id, worker)| {
                let slots = match worker {
                    WorkerResource::Inactive => vec![],
                    WorkerResource::Active {
                        task_slots: slots, ..
                    } => slots
                        .iter()
                        .enumerate()
                        .filter_map(|(i, s)| s.is_vacant().then_some(i))
                        .collect(),
                };
                if !slots.is_empty() {
                    Some((*id, slots))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        TaskSlotAssigner::new(slots)
    }
}

impl TaskAssignmentGetter for TaskAssigner {
    fn get(&self, key: &TaskKey) -> Option<&TaskAssignment> {
        self.task_assignments.get(&key.job_id)?.get(key)
    }
}

/// Assigns task regions to driver or worker slots, consuming available slots as tasks are placed.
struct TaskSlotAssigner {
    /// The available task slots on workers.
    slots: Vec<(WorkerId, Vec<usize>)>,
}

impl TaskSlotAssigner {
    fn new(slots: Vec<(WorkerId, Vec<usize>)>) -> Self {
        Self { slots }
    }

    fn next(&mut self) -> Option<(WorkerId, usize)> {
        // All workers have the same slot capacity. Prefer the least occupied
        // worker, accounting for both existing tasks and this assignment batch.
        self.slots
            .iter_mut()
            .max_by_key(|(_, slots)| slots.len())
            .and_then(|(worker_id, slots)| slots.pop().map(|slot| (*worker_id, slot)))
    }

    fn try_assign_task_region(
        &mut self,
        region: TaskRegion,
    ) -> Result<Vec<TaskSetAssignment>, TaskRegion> {
        let mut assignments = vec![];

        for (placement, set) in &region.tasks {
            match placement {
                TaskPlacement::Driver => {
                    assignments.push(TaskSetAssignment {
                        set: set.clone(),
                        assignment: TaskAssignment::Driver,
                    });
                }
                TaskPlacement::Worker => {
                    if let Some((worker_id, slot)) = self.next() {
                        assignments.push(TaskSetAssignment {
                            set: set.clone(),
                            assignment: TaskAssignment::Worker { worker_id, slot },
                        });
                    } else {
                        // The worker task slots are not enough for assigning all the
                        // worker tasks in this region. So we return the region back
                        // to indicate the error.
                        return Err(region);
                    }
                }
            }
        }
        Ok(assignments)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use crate::driver::task_assigner::{TaskAssigner, TaskAssignerOptions};
    use crate::id::{JobId, TaskKey, WorkerId};
    use crate::job_graph::TaskPlacement;
    use crate::task::scheduling::{
        TaskAssignment, TaskAssignmentGetter, TaskOutputKind, TaskRegion, TaskSet, TaskSetEntry,
    };

    fn task_assigner(worker_task_slots: usize, worker_max_count: usize) -> TaskAssigner {
        TaskAssigner::new(TaskAssignerOptions::new(
            worker_task_slots,
            worker_max_count,
        ))
    }

    fn worker_region(slots: usize) -> TaskRegion {
        TaskRegion {
            tasks: (0..slots)
                .map(|partition| {
                    (
                        TaskPlacement::Worker,
                        TaskSet {
                            entries: vec![TaskSetEntry {
                                key: TaskKey {
                                    job_id: JobId::from(1),
                                    stage: 0,
                                    partition,
                                    attempt: 0,
                                },
                                output: TaskOutputKind::Local,
                            }],
                        },
                    )
                })
                .collect(),
        }
    }

    #[test]
    fn task_locations_survive_unassignment_until_job_closure() {
        let mut assigner = task_assigner(2, 1);
        assigner.activate_worker(WorkerId::from(1));
        let first = worker_region(1);
        let mut second = worker_region(1);
        second.tasks[0].1.entries[0].key.job_id = JobId::from(2);
        let a = &first.tasks[0].1.entries[0].key;
        let b = &second.tasks[0].1.entries[0].key;
        assert!(assigner.enqueue_tasks(&first).is_ok());
        assert!(assigner.enqueue_tasks(&second).is_ok());
        assert_eq!(assigner.assign_tasks().len(), 2);
        assert!(assigner.unassign_task(a).is_some());
        assert!(assigner.get(a).is_some());

        assigner.forget_job_assignments(a.job_id);
        assert!(assigner.get(a).is_none());
        assert!(assigner.unassign_task(b).is_some());
    }

    #[test]
    fn worker_demand_accounts_for_vacant_slots() {
        let mut assigner = task_assigner(8, 4);
        assert!(assigner.enqueue_tasks(&worker_region(8)).is_ok());

        assert_eq!(assigner.count_worker_demands(), 1);
        assigner.activate_worker(WorkerId::from(1));
        assert_eq!(assigner.count_worker_demands(), 0);
    }

    #[test]
    fn worker_demand_respects_active_worker_limit() {
        let mut assigner = task_assigner(1, 2);
        for tasks in worker_region(4).tasks.chunks(2) {
            assert!(
                assigner
                    .enqueue_tasks(&TaskRegion {
                        tasks: tasks.to_vec(),
                    })
                    .is_ok()
            );
        }
        assigner.activate_worker(WorkerId::from(1));

        assert_eq!(assigner.count_worker_demands(), 1);
    }

    #[test]
    fn initial_workers_respect_the_worker_limit() {
        let mut assigner = task_assigner(8, 4);
        assigner.activate_worker(WorkerId::from(1));

        assert_eq!(assigner.request_initial_workers(4), 3);
    }

    #[test]
    fn assignments_spread_across_workers_with_excess_capacity() {
        let mut assigner = task_assigner(128, 4);
        for id in 1..=4 {
            assigner.activate_worker(WorkerId::from(id));
        }
        let region = worker_region(8);
        // Assign separate regions to also exercise balancing across batches.
        for tasks in region.tasks.chunks(2) {
            assert!(
                assigner
                    .enqueue_tasks(&TaskRegion {
                        tasks: tasks.to_vec(),
                    })
                    .is_ok()
            );
            assert_eq!(assigner.assign_tasks().len(), 2);
        }
        for id in 1..=4 {
            assert_eq!(assigner.find_worker_tasks(WorkerId::from(id)).len(), 2);
        }
    }

    #[test]
    fn assignments_prefer_workers_with_more_free_slots() {
        let mut assigner = task_assigner(8, 2);
        assigner.activate_worker(WorkerId::from(1));
        assert!(assigner.enqueue_tasks(&worker_region(6)).is_ok());
        assert_eq!(assigner.assign_tasks().len(), 6);

        assigner.activate_worker(WorkerId::from(2));
        let mut region = worker_region(8);
        for (_, set) in &mut region.tasks {
            for entry in &mut set.entries {
                entry.key.stage = 1;
            }
        }
        assert!(assigner.enqueue_tasks(&region).is_ok());
        let assignments = assigner.assign_tasks();
        let slots = assignments
            .iter()
            .filter_map(|assignment| match assignment.assignment {
                TaskAssignment::Worker { worker_id, slot } => Some((worker_id, slot)),
                TaskAssignment::Driver => None,
            })
            .collect::<HashSet<_>>();
        assert_eq!(slots.len(), 8);
        for id in 1..=2 {
            assert_eq!(assigner.find_worker_tasks(WorkerId::from(id)).len(), 7);
        }
    }

    #[test]
    fn regions_wait_for_capacity_without_partial_assignment() {
        let mut assigner = task_assigner(2, 2);
        assigner.activate_worker(WorkerId::from(1));
        assert!(assigner.enqueue_tasks(&worker_region(4)).is_ok());
        assert!(assigner.assign_tasks().is_empty());
        assert!(assigner.find_worker_tasks(WorkerId::from(1)).is_empty());

        assigner.activate_worker(WorkerId::from(2));
        assert_eq!(assigner.assign_tasks().len(), 4);
    }

    #[test]
    fn impossible_regions_are_rejected_even_behind_waiting_regions() {
        let mut assigner = task_assigner(2, 2);
        assert!(assigner.enqueue_tasks(&worker_region(4)).is_ok());
        assert!(matches!(
            assigner.enqueue_tasks(&worker_region(5)),
            Err(error) if error.to_string().contains(
                "task region requires 5 worker task slots, but the configured maximum is 4"
            )
        ));
        assert_eq!(assigner.task_queue.len(), 1);
        assert_eq!(assigner.count_worker_demands(), 2);
    }

    #[test]
    fn capacity_check_counts_worker_sets_only() {
        let mut assigner = task_assigner(1, 1);
        let mut region = worker_region(2);
        region.tasks[0].0 = TaskPlacement::Driver;
        let entry = region.tasks[1].1.entries[0].clone();
        region.tasks[1].1.entries.push(TaskSetEntry {
            key: TaskKey {
                stage: 1,
                ..entry.key
            },
            output: entry.output,
        });
        assert!(assigner.enqueue_tasks(&region).is_ok());
        assigner.activate_worker(WorkerId::from(1));
        assert_eq!(assigner.assign_tasks().len(), 2);
    }

    #[test]
    fn capacity_check_allows_unlimited_workers_and_large_limits() {
        assert!(
            task_assigner(1, 0)
                .enqueue_tasks(&worker_region(10))
                .is_ok()
        );
        assert!(
            task_assigner(2, usize::MAX)
                .enqueue_tasks(&worker_region(10))
                .is_ok()
        );
    }

    #[test]
    fn forget_job_assignments_purges_queued_regions_and_slot_reservations() {
        let mut assigner = task_assigner(1, 1);
        let worker_id = WorkerId::from(1);
        assigner.activate_worker(worker_id);

        let running = worker_region(1);
        let running_key = running.tasks[0].1.entries[0].key.clone();
        assert!(assigner.enqueue_tasks(&running).is_ok());
        assert_eq!(assigner.assign_tasks().len(), 1);

        let mut queued = worker_region(1);
        queued.tasks[0].1.entries[0].key.job_id = JobId::from(2);
        assert!(assigner.enqueue_tasks(&queued).is_ok());
        assert_eq!(assigner.task_queue.len(), 1);

        // Forgetting a closed job drops its queued region without touching other jobs.
        assert!(assigner.forget_job_assignments(JobId::from(2)).is_empty());
        assert!(assigner.task_queue.is_empty());
        assert_eq!(assigner.count_worker_demands(), 0);
        assert_eq!(
            assigner.find_worker_tasks(worker_id),
            vec![running_key.clone()]
        );

        // Forgetting a job that still holds a slot frees the slot and reports the worker.
        assert_eq!(
            assigner.forget_job_assignments(running_key.job_id),
            vec![worker_id]
        );
        assert!(assigner.find_worker_tasks(worker_id).is_empty());
        assert!(assigner.get(&running_key).is_none());
        assert!(assigner.is_worker_idle(worker_id));

        // A new job can immediately take the freed slot.
        let mut next = worker_region(1);
        next.tasks[0].1.entries[0].key.job_id = JobId::from(3);
        assert!(assigner.enqueue_tasks(&next).is_ok());
        let assigned = assigner.assign_tasks();
        assert_eq!(assigned.len(), 1);
        assert_eq!(assigned[0].set.entries[0].key.job_id, JobId::from(3));
    }

    #[test]
    fn exclude_task_removes_queued_single_task_region() {
        let mut assigner = task_assigner(1, 2);
        assigner.activate_worker(WorkerId::from(1));
        assert!(assigner.enqueue_tasks(&worker_region(1)).is_ok());
        assert_eq!(assigner.assign_tasks().len(), 1);

        let mut queued = worker_region(1);
        queued.tasks[0].1.entries[0].key.job_id = JobId::from(2);
        let queued_key = queued.tasks[0].1.entries[0].key.clone();
        assert!(assigner.enqueue_tasks(&queued).is_ok());
        assert_eq!(assigner.count_worker_demands(), 1);

        assigner.exclude_task(&queued_key);
        assert!(assigner.task_queue.is_empty());
        assert_eq!(assigner.count_worker_demands(), 0);
    }

    #[test]
    fn assignment_skips_stale_regions_and_stops_at_capacity() {
        let mut assigner = task_assigner(1, 1);
        assigner.activate_worker(WorkerId::from(1));

        let mut stale = worker_region(1);
        stale.tasks[0].1.entries[0].key.job_id = JobId::from(2);
        let mut valid = worker_region(1);
        valid.tasks[0].1.entries[0].key.job_id = JobId::from(3);
        assert!(assigner.enqueue_tasks(&stale).is_ok());
        assert!(assigner.enqueue_tasks(&valid).is_ok());

        for id in 4..1028 {
            let mut queued = worker_region(1);
            queued.tasks[0].1.entries[0].key.job_id = JobId::from(id);
            assert!(assigner.enqueue_tasks(&queued).is_ok());
        }

        let mut visits = 0;
        let assigned = assigner.assign_pending_tasks(|region| {
            visits += 1;
            !region.contains_job(JobId::from(2))
        });
        assert_eq!(assigned.len(), 1);
        assert_eq!(assigned[0].set.entries[0].key.job_id, JobId::from(3));
        // Stop validation at the first region blocked on capacity.
        assert_eq!(visits, 3);
        assert_eq!(assigner.task_queue.len(), 1024);
    }
}
