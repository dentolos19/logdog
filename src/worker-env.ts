import type { AppEnv } from "../alchemy.run.ts";

declare global {
  namespace Cloudflare {
    interface Env extends AppEnv {}
  }
}
