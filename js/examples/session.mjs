// SPDX-License-Identifier: Apache-2.0
// Shared by the examples: embedded by default; set KRISHIV_REMOTE (and KRISHIV_SERVER_TOKEN) to use a server.
import { Session } from "@krishivai/krishiv";

export function openSession() {
  const builder = Session.builder();
  const url = process.env.KRISHIV_REMOTE;
  if (url) {
    builder.remote(url);
    if (process.env.KRISHIV_SERVER_TOKEN) builder.token(process.env.KRISHIV_SERVER_TOKEN);
  }
  return builder.getOrCreate();
}
