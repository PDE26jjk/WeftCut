// Ownership spans the reader, postMessage transfer and worker consumption.
// Retained pixels are budgeted again in the next packet, even on a hit.
import { RESOURCE_CAPACITY_EXCEEDED } from "../../../shared/resource-policy";
import { decodeExportFault, type FaultOf } from "../../../shared/exportFault";
import { ExportFaultError } from "../../../shared/exportFaultError";
import { MotifError } from "../../../shared/motifs/errors";
export interface InjectedMotifFrame { frame: number; bitmap: ImageBitmap }
export type InjectedMotifFrames = readonly ImageBitmap[] | InjectedMotifFrame;
export interface MotifFramePacket {
  index: number;
  reuse?: Record<string, number>;
  retain?: string[];
  frames: Record<string, InjectedMotifFrame>;
}

export function closeMotifPacket(packet: MotifFramePacket): void {
  const bitmaps = new Set(Object.values(packet.frames).map(frame => frame.bitmap));
  for (const bitmap of bitmaps) bitmap.close();
}

/** What a failed read names: the Motif, its layer and the timeline time. */
export type MotifFrameSubject = Pick<FaultOf<"MotifFrameFailed">, "motif_id" | "layer_id" | "t_us">;

export interface MotifReadTask {
  layerId: string;
  frame: number;
  pixelKey?: string;
  bytes: number;
  subject: MotifFrameSubject;
  read(signal: AbortSignal): Promise<ImageBitmap>;
}

/** A read's Motif failure as `MotifFrameFailed` naming `subject`. A failure
 *  that already has a kind (a `capacity` refusal still reads as the resource
 *  admission that refused it) or is no `MotifError` stays as it is. */
function motifFrameFault(error: unknown, subject: MotifFrameSubject): unknown {
  if (!(error instanceof MotifError) || decodeExportFault(error).error !== "ExportFailed") return error;
  return new ExportFaultError({ error: "MotifFrameFailed", ...subject, cause: error.code, detail: error.detail });
}

export class MotifFrameProducer {
  private controller = new AbortController();
  private outstanding = new Map<number, number>();
  private next = 0;
  private planned: MotifReadTask[] | undefined;
  private carry = new Set<string>();
  private bytes = 0;
  private pumping = false;
  readonly stats = { peakBytes: 0, framesRead: 0 };

  constructor(private readonly deps: {
    totalFrames: number;
    plan(index: number): MotifReadTask[];
    send(packet: MotifFramePacket): void;
    fail(error: unknown): void;
    maxBytes?: number;
    maxFrames?: number;
  }) {}

  start(): void { this.pump(); }

  release(index: number): void {
    const bytes = this.outstanding.get(index);
    if (bytes === undefined) return;
    this.outstanding.delete(index);
    this.bytes -= bytes;
    this.pump();
  }

  dispose(): void { this.controller.abort(); }

  private pump(): void {
    if (this.pumping || this.controller.signal.aborted) return;
    this.pumping = true;
    try {
      while (!this.controller.signal.aborted && this.next < this.deps.totalFrames &&
        this.outstanding.size < (this.deps.maxFrames ?? 3)) {
        const index = this.next;
        const tasks = (this.planned ??= this.deps.plan(index));
        // Reserve a second pixel surface for readback / cache persistence too.
        const bytes = tasks.reduce((n, task) => n + task.bytes * 2, 0);
        const limit = this.deps.maxBytes ?? 128 * 1024 * 1024;
        if (bytes > limit) throw new Error(`${RESOURCE_CAPACITY_EXCEEDED}: This frame exceeds the memory target (${bytes} bytes required, ${limit} bytes available).`);
        if (this.bytes + bytes > limit) break;
        this.next++;
        this.bytes += bytes;
        this.stats.peakBytes = Math.max(this.stats.peakBytes, this.bytes);
        this.outstanding.set(index, bytes);
        // Only retain pixels charged to the immediately following frame.
        // Decide in admission order: reads may finish in any order.
        this.planned = index + 1 < this.deps.totalFrames && tasks.some(t => t.pixelKey)
          ? this.deps.plan(index + 1) : undefined;
        const nextKeys = new Map(this.planned?.map(t => [t.layerId, t.pixelKey]));
        const reuse = this.carry;
        this.carry = new Set(tasks.filter(t => t.pixelKey && nextKeys.get(t.layerId) === t.pixelKey)
          .map(t => t.layerId));
        void this.load(index, tasks, reuse, [...this.carry]);
      }
    } catch (error) {
      this.dispose();
      this.deps.fail(error);
    } finally { this.pumping = false; }
  }

  private async load(index: number, tasks: MotifReadTask[], reuse: Set<string>, retain: string[]): Promise<void> {
    const packet: MotifFramePacket = { index, frames: {} };
    if (retain.length) packet.retain = retain;
    let reading: MotifReadTask | null = null;
    try {
      for (const task of tasks) {
        if (this.controller.signal.aborted) break;
        if (reuse.has(task.layerId)) {
          (packet.reuse ??= {})[task.layerId] = task.frame;
          continue;
        }
        reading = task;
        const bitmap = await task.read(this.controller.signal);
        reading = null;
        packet.frames[task.layerId] = { frame: task.frame, bitmap };
        this.stats.framesRead++;
      }
      if (this.controller.signal.aborted) closeMotifPacket(packet);
      else this.deps.send(packet); // transfers ownership; keep credit reserved
    } catch (error) {
      closeMotifPacket(packet);
      if (!this.controller.signal.aborted) {
        this.dispose();
        this.deps.fail(reading ? motifFrameFault(error, reading.subject) : error);
      }
    }
  }
}

/** One export, sequential consumption only. A held raster can have a new
 * layer-local frame number even when the content frame has not advanced. */
export class MotifCarry {
  private held = new Map<string, ImageBitmap>();

  bind(packet: MotifFramePacket): void {
    for (const [id, frame] of Object.entries(packet.reuse ?? {})) {
      const bitmap = this.held.get(id);
      if (!bitmap) throw new Error("Missing retained Motif frame: " + id);
      this.held.delete(id);
      packet.frames[id] = { frame, bitmap };
    }
  }

  release(packet: MotifFramePacket): void {
    for (const id of packet.retain ?? []) {
      const entry = packet.frames[id];
      if (entry) {
        this.held.set(id, entry.bitmap);
        delete packet.frames[id];
      }
    }
    closeMotifPacket(packet);
  }

  dispose(): void {
    for (const bitmap of this.held.values()) bitmap.close();
    this.held.clear();
  }
}

/** Worker inbox. Arrival may be out of order; rendering may never skip a frame. */
export class MotifFrameInbox {
  private packets = new Map<number, MotifFramePacket>();
  private waiting = new Map<number, { resolve: (p: MotifFramePacket) => void; reject: (e: Error) => void }>();
  private error: Error | null = null;

  push(packet: MotifFramePacket): void {
    if (this.error) { closeMotifPacket(packet); return; }
    const waiter = this.waiting.get(packet.index);
    if (waiter) { this.waiting.delete(packet.index); waiter.resolve(packet); }
    else this.packets.set(packet.index, packet);
  }

  take(index: number): Promise<MotifFramePacket> {
    if (this.error) return Promise.reject(this.error);
    const packet = this.packets.get(index);
    if (packet) { this.packets.delete(index); return Promise.resolve(packet); }
    return new Promise((resolve, reject) => this.waiting.set(index, { resolve, reject }));
  }

  dispose(error = new Error("export cancelled")): void {
    this.error = error;
    for (const packet of this.packets.values()) closeMotifPacket(packet);
    this.packets.clear();
    for (const waiter of this.waiting.values()) waiter.reject(error);
    this.waiting.clear();
  }
}
