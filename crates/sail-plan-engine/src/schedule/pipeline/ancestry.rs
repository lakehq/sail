// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_analyzer::analysis::{
    ResolvedSourceEntry, ResolvedSourcePayload, count_fragment_sites,
};
use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{Origin, SiteId};

pub(super) struct ViewSiteRange {
    start_site: u32,
    end_site: u32,
    child_ancestry: Vec<String>,
}

pub(super) fn collect_and_check_view_ancestry(
    ancestries: &[(SiteId, Vec<String>)],
    resolved: &[ResolvedSourceEntry],
    next_site_before: u32,
) -> PlanResult<Vec<ViewSiteRange>> {
    let mut cursor = next_site_before;
    let mut ranges = Vec::new();
    let mut i = 0usize;
    while i < resolved.len() {
        if let Some(range) = step_view_ancestry(ancestries, &resolved[i], &mut cursor)? {
            ranges.push(range);
        }
        i += 1;
    }
    Ok(ranges)
}

pub(super) fn record_child_view_ancestries(
    ancestries: &mut Vec<(SiteId, Vec<String>)>,
    ranges: &[ViewSiteRange],
    scan_sites: &[SiteId],
) {
    if ranges.is_empty() {
        return;
    }
    let mut i = 0usize;
    while i < scan_sites.len() {
        let site = scan_sites[i];
        if let Some(child_ancestry) = find_ancestry_for_new_site(ranges, site) {
            ancestries.push((site, child_ancestry));
        }
        i += 1;
    }
}

fn step_view_ancestry(
    ancestries: &[(SiteId, Vec<String>)],
    entry: &ResolvedSourceEntry,
    cursor: &mut u32,
) -> PlanResult<Option<ViewSiteRange>> {
    let ResolvedSourcePayload::View(view) = &entry.payload else {
        return Ok(None);
    };
    let count = count_fragment_sites(&view.fragment);
    let mut child_ancestry = find_site_ancestry(ancestries, entry.site);
    if let Some(id_sym) = view.view_identity
        && let Some(key) = view.fragment.symbols().get(id_sym)
    {
        if contains_view_key(child_ancestry.as_slice(), key) {
            return Err(PlanError::CycleDetected {
                origin: Origin::none(),
            });
        }
        child_ancestry.push(String::from(key));
    }
    let start_site = *cursor;
    let end_site = start_site.saturating_add(count);
    *cursor = end_site;
    if !child_ancestry.is_empty() && count > 0 {
        Ok(Some(ViewSiteRange {
            start_site,
            end_site,
            child_ancestry,
        }))
    } else {
        Ok(None)
    }
}

fn find_site_ancestry(ancestries: &[(SiteId, Vec<String>)], site: SiteId) -> Vec<String> {
    let mut i = 0usize;
    while i < ancestries.len() {
        if ancestries[i].0 == site {
            return ancestries[i].1.clone();
        }
        i += 1;
    }
    Vec::new()
}

fn contains_view_key(ancestry: &[String], key: &str) -> bool {
    let mut i = 0usize;
    while i < ancestry.len() {
        if ancestry[i].as_str() == key {
            return true;
        }
        i += 1;
    }
    false
}

fn find_ancestry_for_new_site(ranges: &[ViewSiteRange], site: SiteId) -> Option<Vec<String>> {
    let mut i = 0usize;
    while i < ranges.len() {
        if site.0 >= ranges[i].start_site && site.0 < ranges[i].end_site {
            return Some(ranges[i].child_ancestry.clone());
        }
        i += 1;
    }
    None
}
