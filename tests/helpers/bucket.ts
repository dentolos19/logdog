type Stored = { key: string; bytes: Uint8Array; contentType?: string; etag: string; uploaded: Date };
type Range = { offset?: number; length?: number; suffix?: number };

function parseRange(headers: Headers, size: number): Range | undefined {
  const match = headers.get("Range")?.match(/^bytes=(\d*)-(\d*)$/);
  if (!match) return undefined;
  if (!match[1]) return { suffix: Number(match[2]) };
  const offset = Number(match[1]);
  return { offset, length: (match[2] ? Number(match[2]) + 1 : size) - offset };
}

function object(stored: Stored, range?: Range, body = true) {
  const start = range?.suffix === undefined ? (range?.offset ?? 0) : stored.bytes.length - range.suffix;
  const end =
    range?.suffix === undefined ? start + (range?.length ?? stored.bytes.length - start) : stored.bytes.length;
  const slice = stored.bytes.slice(start, end);
  return {
    key: stored.key,
    size: stored.bytes.length,
    etag: stored.etag,
    httpEtag: `"${stored.etag}"`,
    uploaded: stored.uploaded,
    range,
    writeHttpMetadata(headers: Headers) {
      if (stored.contentType) headers.set("Content-Type", stored.contentType);
    },
    ...(body ? { body: new Response(slice).body, text: async () => new TextDecoder().decode(slice) } : {}),
  };
}

/** An in-memory stand-in for the R2 bucket binding, covering the calls Logdog makes. */
export class MemoryBucket {
  objects = new Map<string, Stored>();
  reads: string[] = [];
  failure?: Error;

  async put(key: string, value: ReadableStream | ArrayBuffer | string | null, options?: R2PutOptions) {
    if (this.failure) throw this.failure;
    const bytes = new Uint8Array(await new Response(value).arrayBuffer());
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    const etag = Array.from(digest.slice(0, 16), (byte) => byte.toString(16).padStart(2, "0")).join("");
    const contentType = (options?.httpMetadata as R2HTTPMetadata | undefined)?.contentType;
    const stored = { key, bytes, contentType, etag, uploaded: new Date() };
    this.objects.set(key, stored);
    return object(stored, undefined, false);
  }

  async get(key: string, options?: { range?: Headers; onlyIf?: Headers }) {
    if (this.failure) throw this.failure;
    this.reads.push(key);
    const stored = this.objects.get(key);
    if (!stored) return null;
    const match = options?.onlyIf?.get("If-Match");
    if (match && match.replaceAll('"', "") !== stored.etag) return object(stored, undefined, false);
    return object(stored, options?.range ? parseRange(options.range, stored.bytes.length) : undefined);
  }

  async head(key: string) {
    const stored = this.objects.get(key);
    return stored ? object(stored, undefined, false) : null;
  }

  async delete(key: string) {
    this.objects.delete(key);
  }

  async list({ prefix = "", cursor, limit = 1000 }: { prefix?: string; cursor?: string; limit?: number } = {}) {
    const keys = [...this.objects.keys()].filter((key) => key.startsWith(prefix)).sort();
    const start = cursor ? Number(cursor) : 0;
    const page = keys.slice(start, start + limit);
    const truncated = start + limit < keys.length;
    return {
      objects: page.map((key) => object(this.objects.get(key)!, undefined, false)),
      truncated,
      cursor: truncated ? String(start + limit) : undefined,
    };
  }

  binding() {
    return this as unknown as R2Bucket;
  }
}
