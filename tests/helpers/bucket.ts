type Stored = { key: string; bytes: Uint8Array; contentType?: string; etag: string; uploaded: Date };
function object({ key, bytes, contentType, etag, uploaded }: Stored) {
  return {
    key,
    size: bytes.length,
    etag,
    httpEtag: `"${etag}"`,
    uploaded,
    writeHttpMetadata(headers: Headers) {
      if (contentType) headers.set("Content-Type", contentType);
    },
  };
}

/** An in-memory stand-in for the R2 bucket binding, covering the calls Logdog makes. */
export class MemoryBucket {
  objects = new Map<string, Stored>();

  async put(key: string, value: ReadableStream | ArrayBuffer | string | null, options?: R2PutOptions) {
    const bytes = new Uint8Array(await new Response(value).arrayBuffer());
    const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
    const etag = Array.from(digest.slice(0, 16), (byte) => byte.toString(16).padStart(2, "0")).join("");
    const contentType = (options?.httpMetadata as R2HTTPMetadata | undefined)?.contentType;
    const stored = { key, bytes, contentType, etag, uploaded: new Date() };
    this.objects.set(key, stored);
    return object(stored);
  }

  async get(key: string) {
    const stored = this.objects.get(key);
    return stored ? { ...object(stored), body: new Response(stored.bytes.slice()).body } : null;
  }

  async head(key: string) {
    const stored = this.objects.get(key);
    return stored ? object(stored) : null;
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
      objects: page.map((key) => object(this.objects.get(key)!)),
      truncated,
      cursor: truncated ? String(start + limit) : undefined,
    };
  }

  binding() {
    return this as unknown as R2Bucket;
  }
}
