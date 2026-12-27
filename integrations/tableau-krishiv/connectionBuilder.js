// SPDX-License-Identifier: Apache-2.0
(function dsbuilder(attr) {
    var url = "jdbc:arrow-flight-sql://" + attr[connectionHelper.attributeServer] + ":" +
        attr[connectionHelper.attributePort];
    return [url];
})
