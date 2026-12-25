import { once } from "node:events";
import { lstatSync, unlinkSync } from "node:fs";
import { createConnection, type Server } from "node:net";
import { dirname } from "node:path";

/** The CLI already holds its exclusive HTTP port. A crashed predecessor
 * may have left a socket inode in the router's private runtime directory. */
export async function listenRelay(server: Server, path: string): Promise<void> {
  const bind = async () => {
    server.listen(path);
    await once(server, "listening");
  };
  try { await bind(); return; }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "EADDRINUSE") throw error;
    const uid = process.getuid?.();
    const parent = lstatSync(dirname(path));
    const prior = lstatSync(path, { bigint: true });
    if (uid === undefined || parent.uid !== uid || !parent.isDirectory() || (parent.mode & 0o077) !== 0 ||
        !prior.isSocket() || prior.uid !== BigInt(uid)) throw error;
    const probe = createConnection(path);
    try {
      await once(probe, "connect", { signal: AbortSignal.timeout(2000) });
      throw error; // The listener is alive.
    } catch (failure) {
      if ((failure as NodeJS.ErrnoException).code !== "ECONNREFUSED") throw failure;
    } finally { probe.destroy(); }
    const current = lstatSync(path, { bigint: true });
    if (!current.isSocket() || current.dev !== prior.dev || current.ino !== prior.ino ||
        current.ctimeNs !== prior.ctimeNs) throw error;
    unlinkSync(path);
    await bind();
  }
}
