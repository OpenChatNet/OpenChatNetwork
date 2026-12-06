// @vitest-environment jsdom
// The two raw IPC entry points (V1.3 spec §8.1) over the stubbed shell.
import { afterEach, describe, expect, it, vi } from "vitest";
import { invokeBytes, invokeRaw, onLockedError } from "./bindings";
import { installDomStubs, stubTauri, type InvokeRaw } from "./testShell";

installDomStubs();

afterEach(() => onLockedError(null));

describe("raw IPC", () => {
  it("sends_bytes_as_the_body_and_the_metadata_as_headers", async () => {
    const bodies: (InvokeRaw | undefined)[] = [];
    stubTauri({
      send_media: (_args, raw) => {
        bodies.push(raw);
        return 41;
      },
    });
    expect(await invokeRaw<number>("send_media", new Uint8Array([1, 2, 3]), { "x-ocn-kind": "1" })).toBe(41);
    expect(bodies).toHaveLength(1);
    expect([...bodies[0]!.bytes]).toEqual([1, 2, 3]);
    expect(bodies[0]!.headers).toEqual({ "x-ocn-kind": "1" });
  });

  it("reads_a_raw_answer_as_bytes_from_an_ArrayBuffer_or_a_typed_array", async () => {
    stubTauri({ media_data: () => new Uint8Array([9, 8]).buffer, sticker_data: () => new Uint8Array([7]) });
    expect([...(await invokeBytes("media_data", { localSeq: 1 }))]).toEqual([9, 8]);
    expect([...(await invokeBytes("sticker_data", { stickerId: 1 }))]).toEqual([7]);
  });

  it("a_raw_command_refused_with_locked_reaches_the_lock_handler", async () => {
    const locked = vi.fn();
    onLockedError(locked);
    stubTauri({ sticker_data: () => Promise.reject({ code: "locked", message: "locked" }) });
    await expect(invokeBytes("sticker_data", { stickerId: 1 })).rejects.toMatchObject({ code: "locked" });
    expect(locked).toHaveBeenCalledTimes(1);
  });
});
