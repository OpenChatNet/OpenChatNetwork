// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vitest";
import { t } from "./i18n";
import { buttonNamed, flush, flushUntil, installDomStubs, mountApp, type CommandTable } from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const SEED = "/ip4/104.129.182.79/udp/4001/quic-v1/p2p/12D3KooWAqws1yPKLKUaezVGLjtW7X152158xUJzvgc1GWrySDQt";
const MINE = "/ip4/10.0.0.2/udp/4001/quic-v1/p2p/12D3KooWAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

type Saves = { text: string }[];

/** Mounts the app on the relays page with the bootstrap editor's commands stubbed. */
async function openEditor(commands: CommandTable = {}, saves: Saves = []) {
  const app = await mountApp({
    bootstrap_view: () => ({ source: "builtIn", text: "", replacesSeed: false }),
    bootstrap_save: (args) => {
      saves.push({ text: String(args?.text) });
      return { invalidLines: [] };
    },
    bootstrap_reset: () => null,
    ...commands,
  });
  (app.root.querySelector<HTMLButtonElement>('[data-testid="status-dot"]')!).click();
  // The field is disabled until the view has loaded.
  await flushUntil(() => field(app)?.disabled === false);
  return app;
}

function field(app: { root: HTMLElement }): HTMLTextAreaElement {
  return app.root.querySelector<HTMLTextAreaElement>('[data-testid="bootstrap-text"]')!;
}

function note(app: { root: HTMLElement }): string {
  return app.root.querySelector('[data-testid="bootstrap-note"]')?.textContent ?? "";
}

async function type(app: { root: HTMLElement }, text: string) {
  const el = field(app);
  el.value = text;
  el.dispatchEvent(new Event("input", { bubbles: true }));
  await flush();
}

describe("bootstrap list editor on the relays page", () => {
  it("starts empty when only the built-in seed is dialled, and saves the added list verbatim", async () => {
    // The seed is always dialled and is not the user's to keep or lose:
    // the field holds the extra relays only.
    const saves: Saves = [];
    const app = await openEditor({}, saves);
    expect(field(app).value).toBe("");
    expect(app.root.textContent).not.toContain(SEED);
    expect(field(app).readOnly).toBe(false);

    // Unchanged: nothing to save yet.
    expect(buttonNamed(app.root, t("relays.bootstrap.save")).disabled).toBe(true);

    const text = `# my relays\n${MINE}\n${SEED}\n`;
    await type(app, text);
    expect(buttonNamed(app.root, t("relays.bootstrap.save")).disabled).toBe(false);
    buttonNamed(app.root, t("relays.bootstrap.save")).click();
    await flush();
    expect(saves).toEqual([{ text }]);
    expect(note(app)).toBe(t("relays.bootstrap.saved"));
    // Saved: the button rests until the next edit.
    expect(buttonNamed(app.root, t("relays.bootstrap.save")).disabled).toBe(true);
  });

  it("names the lines that are not addresses and saves nothing on a rejection", async () => {
    const saves: Saves = [];
    const app = await openEditor({
      bootstrap_save: (args) => {
        saves.push({ text: String(args?.text) });
        return { invalidLines: [2, 4] };
      },
    });
    await type(app, `${MINE}\njunk\n${SEED}\n://bad\n`);
    buttonNamed(app.root, t("relays.bootstrap.save")).click();
    await flush();
    expect(note(app)).toBe(t("relays.bootstrap.invalidLines", { lines: "2, 4" }));
    expect(note(app)).not.toContain(t("relays.bootstrap.saved"));
  });

  it("is read-only while OCN_BOOTSTRAP is set and says why", async () => {
    const app = await openEditor({ bootstrap_view: () => ({ source: "env", text: MINE }) });
    expect(field(app).value).toBe(MINE);
    expect(field(app).readOnly).toBe(true);
    expect(buttonNamed(app.root, t("relays.bootstrap.save")).disabled).toBe(true);
    expect(app.root.textContent).toContain(t("relays.bootstrap.envNote"));
  });

  it("reset drops the added list and leaves the field empty", async () => {
    let reset = 0;
    let resetDone = false;
    const app = await openEditor({
      bootstrap_view: () =>
        resetDone ? { source: "builtIn", text: "" } : { source: "file", text: `${MINE}\n` },
      bootstrap_reset: () => {
        reset++;
        resetDone = true;
        return null;
      },
    });
    expect(field(app).value).toBe(`${MINE}\n`);
    buttonNamed(app.root, t("relays.bootstrap.reset")).click();
    await flush();
    expect(reset).toBe(1);
    expect(field(app).value).toBe("");
    expect(note(app)).toBe(t("relays.bootstrap.resetDone"));
  });

  it("turns a no-address rejection into friendly copy, with the raw code kept off the screen", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const app = await openEditor({
      bootstrap_save: () => {
        throw { code: "bootstrap_no_address", message: "raw detail that must stay in the console" };
      },
    });
    await type(app, "# nothing\n");
    buttonNamed(app.root, t("relays.bootstrap.save")).click();
    await flush();
    expect(note(app)).toBe(t("relays.bootstrap.noAddress"));
    expect(app.root.textContent).not.toContain("bootstrap_no_address");
    expect(app.root.textContent).not.toContain("raw detail");
    expect(warn).not.toHaveBeenCalled();
  });

  it("gives an unknown code the generic line and the console the code and message", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const app = await openEditor({
      bootstrap_save: () => {
        throw { code: "bootstrap_write_failed", message: "relays.txt could not be written: permission_denied" };
      },
    });
    await type(app, `${MINE}\n`);
    buttonNamed(app.root, t("relays.bootstrap.save")).click();
    await flush();
    expect(note(app)).toBe(t("relays.bootstrap.saveFailed"));
    expect(app.root.textContent).not.toContain("permission_denied");
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0])).toContain("bootstrap_write_failed");
    expect(String(warn.mock.calls[0])).toContain("permission_denied");
  });

  it("explains a replacing file and keeps the directive through a save", async () => {
    const saves: Saves = [];
    const text = `replace\n${MINE}\n`;
    // Like the backend, the loader answers what is on disk now — the last
    // save, or the file's original text before one — and what the file
    // means follows its first effective line (blank lines and # comments
    // are skipped).
    const replacesSeedOf = (saved: string) => {
      const first = saved
        .split("\n")
        .find((line) => line.trim() !== "" && !line.trim().startsWith("#"));
      return first?.trim() === "replace";
    };
    const viewOf = () => {
      const onDisk = saves.length > 0 ? saves[saves.length - 1].text : text;
      return { source: "file" as const, text: onDisk, replacesSeed: replacesSeedOf(onDisk) };
    };
    const app = await openEditor({ bootstrap_view: () => viewOf() }, saves);
    const noteEl = () => app.root.querySelector('[data-testid="bootstrap-replace-note"]');
    expect(noteEl()?.textContent).toBe(t("relays.bootstrap.replaceNote"));

    // The directive is a line of the user's text like any other: it stays
    // first and is saved with the rest (docs/13 §9.3).
    await type(app, `${text}${SEED}\n`);
    buttonNamed(app.root, t("relays.bootstrap.save")).click();
    await flush();
    expect(saves).toEqual([{ text: `${text}${SEED}\n` }]);
    expect(field(app).value).toBe(`${text}${SEED}\n`);
    expect(noteEl()).not.toBeNull();

    // Deleting the directive stops the file from replacing the seed, and
    // the note goes with it.
    await type(app, `${MINE}\n${SEED}\n`);
    buttonNamed(app.root, t("relays.bootstrap.save")).click();
    await flush();
    expect(saves).toEqual([
      { text: `${text}${SEED}\n` },
      { text: `${MINE}\n${SEED}\n` },
    ]);
    expect(field(app).value).toBe(`${MINE}\n${SEED}\n`);
    expect(noteEl()).toBeNull();
  });

  it("leaves a file that adds to the seed without anything to explain", async () => {
    const plain = await openEditor({
      bootstrap_view: () => ({ source: "file", text: `${MINE}\n`, replacesSeed: false }),
    });
    expect(plain.root.querySelector('[data-testid="bootstrap-replace-note"]')).toBeNull();
  });
});
