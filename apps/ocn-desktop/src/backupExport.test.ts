// @vitest-environment jsdom
// Component test: which scope is chosen and what the status line says
// are rendering outcomes.
import { describe, expect, it, vi } from "vitest";
import { buttonNamed, flush, installDomStubs, mountApp, stubPlugin, titledButton } from "./testShell";
import type { CommandTable } from "./testShell";
import { t } from "./i18n";

installDomStubs();

async function openMe(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  titledButton(app.root, t("nav.me")).click();
  await flush();
  return app.root;
}

const pathField = (root: HTMLElement) =>
  root.querySelector('[data-testid="backup-path"]') as HTMLInputElement;

const liteRadio = (root: HTMLElement) =>
  root.querySelector('input[type="radio"][value="lite"]') as HTMLInputElement;

const exportNow = async (root: HTMLElement) => {
  buttonNamed(root, t("me.exportBtn")).click();
  await flush();
};

describe("backup export", () => {
  it("exports the full backup by default and shows the file it landed in", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const root = await openMe({
      export_backup: (args) => {
        calls.push(args);
        return { bytes: 1234, path: "/tmp/ocn-backup-1.ocnbk" };
      },
    });
    const suggested = pathField(root).value;
    expect(suggested).toMatch(/^~\/Documents\/ocn-backup-\d{4}-\d{2}-\d{2}-\d{4}\.ocnbk$/);

    await exportNow(root);

    expect(calls).toEqual([{ outPath: suggested, includeHistory: true }]);
    expect(root.textContent).toContain("/tmp/ocn-backup-1.ocnbk");
    expect(root.textContent).toContain("1234");
  });

  it("the lite scope renames the suggested file, warns, and exports without history", async () => {
    const calls: Array<Record<string, unknown> | undefined> = [];
    const root = await openMe({
      export_backup: (args) => {
        calls.push(args);
        return { bytes: 99, path: "/tmp/lite.ocnbk" };
      },
    });
    expect(root.textContent).not.toContain(t("me.scope.liteNote"));

    liteRadio(root).click();
    await flush();

    expect(pathField(root).value).toMatch(/-lite\.ocnbk$/);
    expect(root.textContent).toContain(t("me.scope.liteNote"));
    expect(root.textContent).toContain(t("me.scope.ageNote"));
    await exportNow(root);
    expect(calls).toEqual([{ outPath: pathField(root).value, includeHistory: false }]);
  });

  it("the suggested name follows the scope after the clock moves on", async () => {
    // Final-review finding: the name is compared with a fresh suggestion.
    // Across a minute boundary that comparison missed and the file kept
    // the other scope's name.
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(new Date(2026, 10, 26, 20, 5));
      const root = await openMe();
      expect(pathField(root).value).toBe("~/Documents/ocn-backup-2026-11-26-2005.ocnbk");
      vi.setSystemTime(new Date(2026, 10, 26, 20, 6));

      liteRadio(root).click();
      await flush();

      expect(pathField(root).value).toBe("~/Documents/ocn-backup-2026-11-26-2005-lite.ocnbk");
    } finally {
      vi.useRealTimers();
    }
  });

  it("a path the user edited survives a change of scope", async () => {
    const root = await openMe();
    const field = pathField(root);
    field.value = "~/usb/my-backup.ocnbk";
    field.dispatchEvent(new Event("input", { bubbles: true }));
    await flush();

    liteRadio(root).click();
    await flush();

    expect(pathField(root).value).toBe("~/usb/my-backup.ocnbk");
  });

  it("an unknown failure shows the friendly line, never the raw message", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const root = await openMe({
      export_backup: () => {
        throw { code: "internal", message: "sqlite error: disk I/O error" };
      },
    });
    await exportNow(root);
    expect(root.textContent).toContain(t("me.exportFailed"));
    expect(root.textContent).not.toContain("sqlite");
    expect(warn).toHaveBeenCalled();
    warn.mockRestore();
  });

  it("a name that is taken too many times gets its own line", async () => {
    const root = await openMe({
      export_backup: () => {
        throw { code: "backup_too_many_copies", message: "" };
      },
    });
    await exportNow(root);
    expect(root.textContent).toContain(t("me.exportTooMany"));
  });

  it("the native panel's path lands in the field", async () => {
    const app = await mountApp();
    const calls = stubPlugin("plugin:dialog|save", () => "/Volumes/USB/keep.ocnbk");
    titledButton(app.root, t("nav.me")).click();
    await flush();
    const bare = pathField(app.root).value.replace(/^.*\//, "");

    app.root.querySelector<HTMLButtonElement>('[data-testid="backup-pick-location"]')!.click();
    await flush();

    expect(calls).toEqual([["plugin:dialog|save", { options: { defaultPath: bare } }]]);
    expect(pathField(app.root).value).toBe("/Volumes/USB/keep.ocnbk");
  });

  it("a cancelled native panel leaves the field alone", async () => {
    const app = await mountApp();
    stubPlugin("plugin:dialog|save", () => null);
    titledButton(app.root, t("nav.me")).click();
    await flush();
    const before = pathField(app.root).value;

    app.root.querySelector<HTMLButtonElement>('[data-testid="backup-pick-location"]')!.click();
    await flush();

    expect(pathField(app.root).value).toBe(before);
  });
});
