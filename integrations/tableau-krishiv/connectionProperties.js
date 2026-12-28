// SPDX-License-Identifier: Apache-2.0
(function propertiesbuilder(attr) {
    var props = {};
    props["user"] = attr[connectionHelper.attributeUsername];
    props["password"] = attr[connectionHelper.attributePassword];
    // The driver encrypts unless told otherwise.
    props["useEncryption"] =
        attr[connectionHelper.attributeSSLMode] == "require" ? "true" : "false";
    return props;
})
