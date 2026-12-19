// SPDX-License-Identifier: Apache-2.0

use sail_common::datetime::timezone::SparkTimeZone;

/// Returns whether Spark accepts `id` as the value of `spark.sql.session.timeZone` per
/// `SparkDateTimeUtils.getZoneId` (`ZoneId.of(formattedZoneId, ZoneId.SHORT_IDS)`).
pub(super) fn is_valid_time_zone(id: &str) -> bool {
    SparkTimeZone::parse(id).is_ok()
}
