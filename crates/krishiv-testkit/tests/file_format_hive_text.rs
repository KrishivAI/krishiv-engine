// SPDX-License-Identifier: Apache-2.0
//! The text files of a Hive table pass the generic `FileFormat` conformance suite,
//! through the framework's scan loop and end to end through the executor.

use krishiv_testkit::file_format::drive::ThroughExecutor;
use krishiv_testkit::file_format::hive_text::HiveTextFixture;

krishiv_testkit::file_format_conformance!(hive_text, HiveTextFixture);
krishiv_testkit::file_format_conformance!(hive_text_exec, ThroughExecutor(HiveTextFixture));
