// SPDX-License-Identifier: Apache-2.0

//! Actor-owned in-memory backend.

use std::borrow::{Borrow, BorrowMut};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;

use crate::access::{
    DirectStoreBackend, IndexReader, IndexWriter, SeriesReader, SeriesWriter, StoreReader,
    StoreWriter, TableReader, TableWriter,
};
use crate::catalog::{JobRow, OptionRow, SessionRow, StageRow, TaskRow, WorkerRow};
use crate::model::{
    JobPrimaryKey, JobTable, MetricAttributeIndex, MetricAttributeKey, MetricFloatPointSeries,
    MetricHistogramPointSeries, MetricIntegerPointSeries, MetricNameIndex, MetricPoint,
    MetricPointValue, MetricPointValues, MetricSeriesId, MetricSeriesIdentityTable,
    MetricSeriesKey, MetricSeriesMetadata, MetricSeriesTable, NextMetricSeriesIdTable,
    OptionPrimaryKey, OptionTable, SessionPrimaryKey, SessionTable, StagePrimaryKey, StageTable,
    TaskPrimaryKey, TaskTable, WorkerPrimaryKey, WorkerTable,
};

/// All in-memory backend state.
#[derive(Debug, Default)]
pub(crate) struct MemoryBackendState {
    options: BTreeMap<OptionPrimaryKey, OptionRow>,
    sessions: BTreeMap<SessionPrimaryKey, SessionRow>,
    jobs: BTreeMap<JobPrimaryKey, JobRow>,
    max_completed_jobs: usize,
    completed_jobs: VecDeque<JobPrimaryKey>,
    stages: BTreeMap<StagePrimaryKey, StageRow>,
    tasks: BTreeMap<TaskPrimaryKey, TaskRow>,
    workers: BTreeMap<WorkerPrimaryKey, WorkerRow>,
    next_metric_series_id: BTreeMap<(), MetricSeriesId>,
    metric_series: BTreeMap<MetricSeriesId, MetricSeriesMetadata>,
    metric_series_identities: BTreeMap<MetricSeriesKey, MetricSeriesId>,
    metric_names: BTreeMap<String, BTreeSet<MetricSeriesId>>,
    metric_attributes: BTreeMap<MetricAttributeKey, BTreeSet<MetricSeriesId>>,
    metric_integer_points:
        BTreeMap<MetricSeriesId, Vec<MetricPoint<MetricPointValues<MetricPointValue<i64>>>>>,
    metric_float_points:
        BTreeMap<MetricSeriesId, Vec<MetricPoint<MetricPointValues<MetricPointValue<f64>>>>>,
    metric_histogram_points: BTreeMap<
        MetricSeriesId,
        Vec<MetricPoint<MetricPointValues<MetricPointValue<crate::types::MetricHistogram>>>>,
    >,
}

/// Adapts borrowed in-memory state to the typed store contracts.
pub(crate) struct MemoryAccessor<S> {
    state: S,
}

pub(crate) type MemoryReader<'a> = MemoryAccessor<&'a MemoryBackendState>;
pub(crate) type MemoryWriter<'a> = MemoryAccessor<&'a mut MemoryBackendState>;

/// Actor-owned in-memory backend. Its accessors are deliberately infallible in practice.
#[derive(Default)]
pub(crate) struct MemoryBackend {
    state: MemoryBackendState,
}

impl MemoryBackend {
    pub(crate) fn new(max_completed_jobs: usize) -> Self {
        Self {
            state: MemoryBackendState {
                max_completed_jobs,
                ..Default::default()
            },
        }
    }
}

impl DirectStoreBackend for MemoryBackend {
    type Reader<'a> = MemoryReader<'a>;
    type Writer<'a> = MemoryWriter<'a>;

    fn read(&self) -> Self::Reader<'_> {
        MemoryAccessor { state: &self.state }
    }

    fn write(&mut self) -> Self::Writer<'_> {
        MemoryAccessor {
            state: &mut self.state,
        }
    }
}

macro_rules! table_reader {
    ($marker:ty, $key:ty, $value:ty, $field:ident) => {
        impl<S> TableReader<$marker, !> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState>,
        {
            fn get(&self, key: &$key) -> Result<Option<$value>, !> {
                Ok(self.state.borrow().$field.get(key).cloned())
            }

            fn scan(
                &self,
                lower: Bound<$key>,
                upper: Bound<$key>,
                visitor: &mut dyn FnMut($key, $value) -> bool,
            ) -> Result<(), !> {
                for (key, value) in self.state.borrow().$field.range((lower, upper)) {
                    if !visitor(key.clone(), value.clone()) {
                        break;
                    }
                }
                Ok(())
            }
        }
    };
}

macro_rules! table {
    ($marker:ty, $key:ty, $value:ty, $field:ident) => {
        table_reader!($marker, $key, $value, $field);
        impl<S> TableWriter<$marker, !> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState> + BorrowMut<MemoryBackendState>,
        {
            fn put(&mut self, key: $key, value: $value) -> Result<(), !> {
                self.state.borrow_mut().$field.insert(key, value);
                Ok(())
            }
        }
    };
}

table!(OptionTable, OptionPrimaryKey, OptionRow, options);
table!(SessionTable, SessionPrimaryKey, SessionRow, sessions);
table_reader!(JobTable, JobPrimaryKey, JobRow, jobs);

impl<S> TableWriter<JobTable, !> for MemoryAccessor<S>
where
    S: Borrow<MemoryBackendState> + BorrowMut<MemoryBackendState>,
{
    fn put(&mut self, key: JobPrimaryKey, value: JobRow) -> Result<(), !> {
        let state = self.state.borrow_mut();
        let completed = value.stopped_at.is_some();
        let previous = state.jobs.insert(key.clone(), value);
        if state.max_completed_jobs == 0
            || !completed
            || previous.is_some_and(|row| row.stopped_at.is_some())
        {
            return Ok(());
        }
        state.completed_jobs.push_back(key);
        if state.completed_jobs.len() > state.max_completed_jobs
            && let Some(oldest) = state.completed_jobs.pop_front()
        {
            state.jobs.remove(&oldest);
            // The job is a prefix of both primary keys. Visit only this job's rows.
            let stage = |stage| StagePrimaryKey {
                session_id: oldest.session_id.clone(),
                job_id: oldest.job_id,
                stage,
            };
            let task = |n| TaskPrimaryKey {
                session_id: oldest.session_id.clone(),
                job_id: oldest.job_id,
                stage: n,
                partition: n,
                attempt: n,
            };
            state
                .stages
                .extract_if(stage(0)..=stage(u64::MAX), |_, _| true)
                .for_each(drop);
            state
                .tasks
                .extract_if(task(0)..=task(u64::MAX), |_, _| true)
                .for_each(drop);
        }
        Ok(())
    }
}

table!(StageTable, StagePrimaryKey, StageRow, stages);
table!(TaskTable, TaskPrimaryKey, TaskRow, tasks);
table!(WorkerTable, WorkerPrimaryKey, WorkerRow, workers);
table!(
    NextMetricSeriesIdTable,
    (),
    MetricSeriesId,
    next_metric_series_id
);
table!(
    MetricSeriesTable,
    MetricSeriesId,
    MetricSeriesMetadata,
    metric_series
);
table!(
    MetricSeriesIdentityTable,
    MetricSeriesKey,
    MetricSeriesId,
    metric_series_identities
);

macro_rules! index {
    ($marker:ty, $key:ty, $field:ident) => {
        impl<S> IndexReader<$marker, !> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState>,
        {
            fn scan(
                &self,
                lower: Bound<$key>,
                upper: Bound<$key>,
                visitor: &mut dyn FnMut($key, MetricSeriesId) -> bool,
            ) -> Result<(), !> {
                'entries: for (key, ids) in self.state.borrow().$field.range((lower, upper)) {
                    for id in ids {
                        if !visitor(key.clone(), *id) {
                            break 'entries;
                        }
                    }
                }
                Ok(())
            }
        }

        impl<S> IndexWriter<$marker, !> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState> + BorrowMut<MemoryBackendState>,
        {
            fn put(&mut self, key: $key, value: MetricSeriesId) -> Result<(), !> {
                self.state
                    .borrow_mut()
                    .$field
                    .entry(key)
                    .or_default()
                    .insert(value);
                Ok(())
            }
        }
    };
}

index!(MetricNameIndex, String, metric_names);
index!(MetricAttributeIndex, MetricAttributeKey, metric_attributes);

macro_rules! series {
    ($marker:ty, $value:ty, $field:ident) => {
        impl<S> SeriesReader<$marker, !> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState>,
        {
            fn scan(
                &self,
                series: &MetricSeriesId,
                lower: Bound<crate::predicate::TimestampMicros>,
                upper: Bound<crate::predicate::TimestampMicros>,
                visitor: &mut dyn FnMut(crate::predicate::TimestampMicros, $value) -> bool,
            ) -> Result<(), !> {
                if let Some(points) = self.state.borrow().$field.get(series) {
                    let start = match lower {
                        Bound::Included(timestamp) => {
                            points.partition_point(|point| point.timestamp < timestamp)
                        }
                        Bound::Excluded(timestamp) => {
                            points.partition_point(|point| point.timestamp <= timestamp)
                        }
                        Bound::Unbounded => 0,
                    };
                    for point in &points[start..] {
                        let within_upper_bound = match &upper {
                            Bound::Included(timestamp) => point.timestamp <= *timestamp,
                            Bound::Excluded(timestamp) => point.timestamp < *timestamp,
                            Bound::Unbounded => true,
                        };
                        if !within_upper_bound {
                            break;
                        }
                        for value in &point.value {
                            if !visitor(point.timestamp, value.clone()) {
                                return Ok(());
                            }
                        }
                    }
                }
                Ok(())
            }
        }

        impl<S> SeriesWriter<$marker, !> for MemoryAccessor<S>
        where
            S: Borrow<MemoryBackendState> + BorrowMut<MemoryBackendState>,
        {
            fn put(
                &mut self,
                series: MetricSeriesId,
                timestamp: crate::predicate::TimestampMicros,
                value: $value,
            ) -> Result<(), !> {
                let points = self.state.borrow_mut().$field.entry(series).or_default();
                match points.binary_search_by_key(&timestamp, |point| point.timestamp) {
                    Ok(index) => points[index].value.push(value),
                    Err(index) => points.insert(
                        index,
                        MetricPoint {
                            timestamp,
                            value: MetricPointValues::from_buf([value]),
                        },
                    ),
                }
                Ok(())
            }
        }
    };
}

series!(
    MetricIntegerPointSeries,
    MetricPointValue<i64>,
    metric_integer_points
);
series!(
    MetricFloatPointSeries,
    MetricPointValue<f64>,
    metric_float_points
);
series!(
    MetricHistogramPointSeries,
    MetricPointValue<crate::types::MetricHistogram>,
    metric_histogram_points
);

impl<S> StoreReader for MemoryAccessor<S>
where
    S: Borrow<MemoryBackendState>,
{
    type Error = !;
}

impl<S> StoreWriter for MemoryAccessor<S> where
    S: Borrow<MemoryBackendState> + BorrowMut<MemoryBackendState>
{
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;
    use crate::SystemEvent;
    use crate::engine::write_event;

    #[test]
    fn completed_jobs_are_evicted_with_their_children_in_completion_order() {
        for limit in [0, 1] {
            let mut backend = MemoryBackend::new(limit);
            let mut writer = backend.write();
            let now = Utc::now();
            for (name, job_id) in [("a", 1), ("a", 2), ("b", 1)] {
                let session_id = name.to_string();
                let Ok(()) = write_event(
                    &mut writer,
                    SystemEvent::JobCreated {
                        session_id: session_id.clone(),
                        job_id,
                        status: "RUNNING".into(),
                        created_at: now,
                    },
                );
                let Ok(()) = write_event(
                    &mut writer,
                    SystemEvent::StageCreated {
                        session_id: session_id.clone(),
                        job_id,
                        stage: 0,
                        partitions: 1,
                        inputs: vec![],
                        group: String::new(),
                        mode: String::new(),
                        distribution: String::new(),
                        placement: String::new(),
                        status: "ACTIVE".into(),
                        created_at: now,
                    },
                );
                let Ok(()) = write_event(
                    &mut writer,
                    SystemEvent::TaskCreated {
                        session_id,
                        job_id,
                        stage: 0,
                        partition: 0,
                        attempt: 0,
                        status: "RUNNING".into(),
                        created_at: now,
                    },
                );
            }
            for (name, status) in [("a", "SUCCEEDED"), ("a", "SUCCEEDED"), ("b", "FAILED")] {
                let Ok(()) = write_event(
                    &mut writer,
                    SystemEvent::JobUpdated {
                        session_id: name.into(),
                        job_id: 1,
                        status: status.into(),
                        updated_at: now,
                    },
                );
            }
            let state = &backend.state;
            let expected = if limit == 0 {
                vec![("a", 1), ("a", 2), ("b", 1)]
            } else {
                vec![("a", 2), ("b", 1)]
            };
            assert_eq!(
                state
                    .jobs
                    .keys()
                    .map(|k| (k.session_id.as_str(), k.job_id))
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(
                state
                    .stages
                    .keys()
                    .map(|k| (k.session_id.as_str(), k.job_id))
                    .collect::<Vec<_>>(),
                expected
            );
            assert_eq!(
                state
                    .tasks
                    .keys()
                    .map(|k| (k.session_id.as_str(), k.job_id))
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
}
