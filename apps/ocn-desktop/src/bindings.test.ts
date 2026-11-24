import { afterEach, describe, expect, it, vi } from "vitest";
import { cmd } from "./bindings";

type Invoke = (name: string, args?: Record<string, unknown>) => Promise<unknown>;

/** Stand-in for the injected Tauri global: only `core.invoke` is observed. */
function shell(invoke: Invoke) {
  vi.stubGlobal("window", { __TAURI__: { core: { invoke } } });
}

afterEach(() => vi.unstubAllGlobals());

describe("pickBackupFile", () => {
  it("asks the native dialog for one backup file and returns its path", async () => {
    const calls: [string, unknown][] = [];
    shell(async (name, args) => {
      calls.push([name, args]);
      return "/Users/me/Documents/ocn-backup.ocnbk";
    });

    await expect(cmd.pickBackupFile("OCN backup")).resolves.toBe(
      "/Users/me/Documents/ocn-backup.ocnbk",
    );
    expect(calls).toEqual([
      [
        "plugin:dialog|open",
        {
          options: {
            multiple: false,
            directory: false,
            filters: [{ name: "OCN backup", extensions: ["ocnbk"] }],
          },
        },
      ],
    ]);
  });

  it("returns null when the dialog is cancelled", async () => {
    shell(async () => null);

    await expect(cmd.pickBackupFile("OCN backup")).resolves.toBeNull();
  });
});
