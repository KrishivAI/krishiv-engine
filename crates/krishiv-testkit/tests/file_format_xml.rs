// SPDX-License-Identifier: Apache-2.0
//! The XML format passes the generic `FileFormat` conformance suite,
//! through the framework's scan loop and end to end through the executor.

use krishiv_testkit::file_format::drive::ThroughExecutor;
use krishiv_testkit::file_format::xml::XmlFixture;

krishiv_testkit::file_format_conformance!(xml, XmlFixture);
krishiv_testkit::file_format_conformance!(xml_exec, ThroughExecutor(XmlFixture));
