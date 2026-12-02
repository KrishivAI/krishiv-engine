// SPDX-License-Identifier: Apache-2.0
// `krishiv/platform`: the Krishiv Platform client, a subpath of the same npm package (like Python's
// `krishiv.platform`). This is the 0.3.1 stub: the names exist so imports and bundlers resolve, and every call
// fails with a clear error until the generated client from the platform's API spec ships with Platform 0.1.
import { KrishivError } from "../errors.js";

/** True once the generated platform client is part of this package. */
export const available = false;

/** Options of a platform connection. */
export interface PlatformOptions {
  /** Base URL of the platform API, for example `https://platform.example.com`. */
  url: string;
  /** API token. */
  token?: string;
}

/** The platform client. Not implemented in this release. */
export class PlatformClient {
  constructor(readonly options: PlatformOptions) {
    throw new KrishivError(
      "The Krishiv Platform client is not part of this release of the krishiv npm package; it ships with Platform 0.1.",
    );
  }
}

/** Connects to a Krishiv Platform. Not implemented in this release. */
export function connect(options: PlatformOptions): PlatformClient {
  return new PlatformClient(options);
}
