// SPDX-License-Identifier: Apache-2.0
(function propertiesbuilder(attr) {
    var props = {};
    props["user"] = attr[connectionHelper.attributeUsername];
    props["password"] = attr[connectionHelper.attributePassword];
    // Plaintext only when "Require SSL" is unchecked (an empty value); a missing value encrypts.
    props["useEncryption"] =
        attr[connectionHelper.attributeSSLMode] === "" ? "false" : "true";
    return props;
})
