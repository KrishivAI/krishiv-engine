// SPDX-License-Identifier: Apache-2.0
//! Stands in for the `js-sys` crate (`[patch]` in ../Cargo.toml), whose functions are imports of a browser: the host
//! gives the modules none. `oxc-browserslist` is the only user, for today's date in browser queries, which the
//! TypeScript stripper never makes; so the date is always 1970-01-01.

/// A date of a browser.
#[derive(Debug, Clone, Copy)]
pub struct Date;

impl Date {
    /// Milliseconds since 1970: always 0.
    #[must_use]
    pub fn now() -> f64 {
        0.0
    }

    /// Today.
    #[must_use]
    pub fn new_0() -> Self {
        Self
    }

    /// The year.
    #[must_use]
    pub fn get_full_year(&self) -> u32 {
        1970
    }

    /// The month, from 0.
    #[must_use]
    pub fn get_month(&self) -> u32 {
        0
    }

    /// Sets the time: ignored.
    pub fn set_time(&self, _: f64) {}

    /// Sets the year and the month: never a valid date.
    #[must_use]
    pub fn set_full_year_with_month(&self, _: u32, _: i32) -> f64 {
        f64::NAN
    }
}
