/** The `limit` method of a Workers rate limit binding. */
export type Limiter = Pick<RateLimit, "limit">;

/** Counts a request against its key. A limiter that fails allows the request, so an outage never locks users out. */
export async function withinLimit(limiter: Limiter, key: string) {
  try {
    return (await limiter.limit({ key })).success;
  } catch (error) {
    console.error(JSON.stringify({ event: "rate_limit_failed", reason: String(error) }));
    return true;
  }
}
