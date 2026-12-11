// @vitest-environment jsdom
// The update strip and the About row (secure auto-update V1 spec §6.2, §9):
// what each state says, what the buttons ask of the shell, and that the
// page never names a path.
import { afterEach, describe, expect, it } from "vitest";
import type { UpdateDto } from "./bindings";
import { formatBytes } from "./bytes";
import UpdateBar from "./components/UpdateBar";
import { setLocalePref, t } from "./i18n";
import { buttonNamed, flush, flushUntil, installDomStubs, mountApp, mountComponent, titledButton, type CommandTable } from "./testShell";

installDomStubs();

afterEach(() => setLocalePref("auto"));

const VERSION = "0.9.0-beta.10";
const SIZE = 52_000_000;
const AVAILABLE: UpdateDto = { status: "available", version: VERSION, size: SIZE, notesZh: "zh notes", notesEn: "English notes" };
const DOWNLOADING: UpdateDto = { status: "downloading", version: VERSION, size: SIZE, received: 13_010_000 };
const READY: UpdateDto = { status: "ready", version: VERSION, size: SIZE };
const PROGRESS = t("update.downloading", { received: formatBytes(13_010_000), total: formatBytes(SIZE) });

const byId = (root: HTMLElement, id: string) => root.querySelector(`[data-testid="${id}"]`) as HTMLElement | null;
const status = (root: HTMLElement, id: string) => (byId(root, id)!.querySelector('[data-testid="update-status"]')!.textContent ?? "").trim();
const click = (el: Element) => el.dispatchEvent(new MouseEvent("click", { bubbles: true }));
const rowShown = (root: HTMLElement) => [...root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer"));

type BarProps = Parameters<typeof UpdateBar>[0];

/** One bar on its own: what its handlers were asked, by name. */
function mountBar(state: UpdateDto, over: Partial<BarProps> = {}) {
  const calls: string[] = [];
  const props: BarProps = {
    variant: "strip",
    state,
    busy: false,
    onCheck: () => void calls.push("check"),
    onDownload: () => void calls.push("download"),
    onInstall: () => void calls.push("install"),
    onLater: () => void calls.push("later"),
    ...over,
  };
  const root = mountComponent(() => <UpdateBar {...props} />);
  return { root, calls };
}

const stripShown = (root: HTMLElement) => byId(root, "update-strip") !== null;

describe("the update strip", () => {
  it("says_nothing_while_there_is_nothing_to_do", () => {
    const quiet: UpdateDto[] = [
      { status: "idle" },
      { status: "checking" },
      { status: "none" },
      { status: "failed", error: "update.network", canDownload: false },
    ];
    for (const state of quiet) expect(stripShown(mountBar(state).root)).toBe(false);
  });

  it("announces_a_new_version_and_offers_download_or_later", () => {
    setLocalePref("en");
    const { root, calls } = mountBar(AVAILABLE);
    expect(status(root, "update-strip")).toBe(`${t("update.available", { version: VERSION })} · English notes`);
    click(byId(root, "update-action")!);
    click(byId(root, "update-later")!);
    expect(calls).toEqual(["download", "later"]);
  });

  it("shows_the_notes_as_text_in_the_interface_language", () => {
    setLocalePref("zh-CN");
    const { root } = mountBar({ ...AVAILABLE, notesEn: "<b>English</b> notes" });
    const line = byId(root, "update-status")!;
    // The notes follow the status on the line and sit in `title`; nothing parses them.
    expect(line.textContent?.trim()).toBe(`${t("update.available", { version: VERSION })} · zh notes`);
    expect(line.getAttribute("title")).toBe("zh notes");
    expect(line.querySelector("b")).toBeNull();
    setLocalePref("en");
    expect(line.getAttribute("title")).toBe("<b>English</b> notes");
    expect(line.querySelector("b")).toBeNull();
  });

  it("shows_the_download_progress_without_a_button_and_then_install", () => {
    const { root } = mountBar(DOWNLOADING);
    expect(status(root, "update-strip")).toBe(PROGRESS);
    expect(byId(root, "update-action")).toBeNull();
    const ready = mountBar(READY);
    expect(status(ready.root, "update-strip")).toBe(t("update.ready", { version: VERSION }));
    click(byId(ready.root, "update-action")!);
    expect(ready.calls).toEqual(["install"]);
  });

  it("offers_the_download_again_after_it_failed", () => {
    const { root, calls } = mountBar({ status: "failed", error: "update.download", canDownload: true });
    expect(status(root, "update-strip")).toBe(t("update.error.download"));
    click(byId(root, "update-action")!);
    expect(calls).toEqual(["download"]);
  });

  it("waits_while_a_command_is_in_flight", () => {
    const { root, calls } = mountBar(AVAILABLE, { busy: true });
    const action = byId(root, "update-action") as HTMLButtonElement;
    expect(action.disabled).toBe(true);
    click(action);
    expect(calls).toEqual([]);
  });
});

describe("the About row", () => {
  it("is_always_there_offers_a_check_and_has_no_later", () => {
    const { root, calls } = mountBar({ status: "idle" }, { variant: "about", onLater: undefined });
    expect(byId(root, "update-about")).not.toBeNull();
    expect(status(root, "update-about")).toBe("");
    expect(byId(root, "update-later")).toBeNull();
    click(byId(root, "update-action")!);
    expect(calls).toEqual(["check"]);
  });
});

describe("the update in the app", () => {
  it("asks_the_shell_without_ever_naming_a_path", async () => {
    // Baseline 1, the page's side: both commands go out with no argument at all.
    const asked: unknown[] = [];
    const commands: CommandTable = {
      download_update: (args) => {
        asked.push(args);
        return READY;
      },
      open_installer: (args) => {
        asked.push(args);
      },
    };
    const app = await mountApp(commands);
    await flushUntil(() => rowShown(app.root));
    app.emit("app://update", AVAILABLE);
    await flush();
    click(buttonNamed(app.root, t("update.download")));
    await flush();
    expect(status(app.root, "update-strip")).toBe(t("update.ready", { version: VERSION }));
    click(buttonNamed(app.root, t("update.install")));
    await flush();
    expect(asked).toEqual([undefined, undefined]);
  });

  it("later_hides_the_strip_until_the_state_changes", async () => {
    const app = await mountApp();
    await flushUntil(() => rowShown(app.root));
    app.emit("app://update", AVAILABLE);
    await flush();
    click(buttonNamed(app.root, t("update.later")));
    await flush();
    expect(stripShown(app.root)).toBe(false);
    app.emit("app://update", DOWNLOADING);
    await flush();
    expect(status(app.root, "update-strip")).toBe(PROGRESS);
  });

  it("yields_to_the_about_row_on_the_settings_page_and_comes_back", async () => {
    const app = await mountApp();
    await flushUntil(() => rowShown(app.root));
    app.emit("app://update", AVAILABLE);
    await flush();
    titledButton(app.root, t("nav.settings")).click();
    await flush();
    expect(stripShown(app.root)).toBe(false);
    expect(status(app.root, "update-about")).toContain(t("update.available", { version: VERSION }));
    titledButton(app.root, t("nav.chats")).click();
    await flush();
    expect(stripShown(app.root)).toBe(true);
  });

  it("is_not_rendered_behind_the_lock_screen", async () => {
    const app = await mountApp();
    await flushUntil(() => rowShown(app.root));
    app.emit("app://update", AVAILABLE);
    await flush();
    expect(stripShown(app.root)).toBe(true);
    app.emit("app://locked", { reason: "idle" });
    await flush();
    expect(stripShown(app.root)).toBe(false);
    expect(app.root.textContent).not.toContain(t("update.available", { version: VERSION }));
  });

  it("shows_a_friendly_line_for_a_refused_download_and_keeps_the_detail_out", async () => {
    const app = await mountApp({
      download_update: () =>
        Promise.reject({ code: "update.network", message: "ureq: https://updates.example/good.dmg: connection refused" }),
    });
    await flushUntil(() => rowShown(app.root));
    app.emit("app://update", AVAILABLE);
    await flush();
    click(buttonNamed(app.root, t("update.download")));
    await flushUntil(() => status(app.root, "update-strip") === t("update.error.network"));
    expect(app.root.textContent).not.toContain("connection refused");
    // The manifest is still on the table: the download can be tried again, no new check.
    expect(byId(app.root, "update-action")!.textContent).toContain(t("update.download"));
  });

  it("keeps_its_state_when_the_shell_was_already_busy", async () => {
    // Ruling R11: an answer that is only a snapshot of a running operation must not
    // park the About row on "checking" with no button.
    const app = await mountApp({ check_update: () => ({ status: "checking" }) });
    await flushUntil(() => rowShown(app.root));
    titledButton(app.root, t("nav.settings")).click();
    await flush();
    const action = byId(app.root, "update-about")!.querySelector('[data-testid="update-action"]')!;
    click(action);
    await flush();
    expect(status(app.root, "update-about")).toBe("");
    expect(action.textContent).toContain(t("update.check"));
  });

  it("about_shows_the_version_the_shell_answers_with", async () => {
    const asked: unknown[] = [];
    const app = await mountApp({
      app_version: () => "1.2.3-test",
      check_update: (args) => {
        asked.push(args);
        return { status: "none" };
      },
    });
    await flushUntil(() => rowShown(app.root));
    titledButton(app.root, t("nav.settings")).click();
    await flushUntil(() => byId(app.root, "settings-about-version")?.textContent === t("settings.about.version", { version: "1.2.3-test" }));
    click(byId(app.root, "update-about")!.querySelector('[data-testid="update-action"]')!);
    await flush();
    expect(asked).toEqual([undefined]);
    expect(status(app.root, "update-about")).toBe(t("update.none"));
  });
});
