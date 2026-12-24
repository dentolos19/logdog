import { DurableObject } from "cloudflare:workers";

import { serveMegabase } from "#/lib/data-bridge.server";
import { objectExecutor } from "#/lib/database/sqlite";

/** One log group's parsed tables, in their own SQLite database. The Python server creates them (decision 0012). */
export class Megabase extends DurableObject {
  override fetch(request: Request) {
    return serveMegabase(request, objectExecutor(this.ctx.storage), () => this.ctx.storage.deleteAll());
  }
}
