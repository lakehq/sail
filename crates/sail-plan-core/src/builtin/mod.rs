// SPDX-License-Identifier: Apache-2.0

//! Shared built-in function primitive identifiers and versions.

/// Default version for built-in function primitives.
pub const BUILTIN_PRIMITIVE_VERSION: u32 = 1;

/// Built-in function primitive identifiers.
pub struct PrimitiveFunctionNames;

impl PrimitiveFunctionNames {
    /// Built-in primitive identifier for numeric absolute value.
    pub const ABS: &str = "sail.abs";

    /// Built-in primitive identifier for ASCII/UTF-8 lowercase conversion.
    pub const LOWER: &str = "sail.lower";

    /// Built-in primitive identifier for ASCII/UTF-8 uppercase conversion.
    pub const UPPER: &str = "sail.upper";

    /// Built-in primitive identifier for character string length.
    pub const LENGTH: &str = "sail.length";

    /// Built-in primitive identifier for first non-null selection.
    pub const COALESCE: &str = "sail.coalesce";
}
