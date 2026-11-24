// @vitest-environment jsdom
// Component test (the one deliberate exception to the node-only strategy,
// see vite.config.ts): the gap bar's visibility is a rendering outcome, and
// the defect it guards — a bar that never appears — is invisible to any
// pure-function test.
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { render } from "solid-js/web";
import App from "./App";
import { t } from "./i18n";

const GROUP = "ab".repeat(32);
const CONVERSATION = {
  groupId: GROUP,
  kind: "dm",
  displayName: "Peer",
  pendingPeer: false,
  lastMessagePreview: null,
  lastMessageAtMs: null,
};

type Handler<T = unknown> = (event: { payload: T }) => void;

/**
 * Stand-in for the injected Tauri global: `core.invoke` answers from a
 * table, `event.listen` keeps the handlers so a test can emit an event the
 * way the pump does.
 */
function shell(commands: Record<string, () => unknown>): Handler[] {
  const chatHandlers: Handler[] = [];
  window.__TAURI__ = {
    core: {
      invoke: async <T>(name: string) => {
        const answer = commands[name] ?? (() => null);
        return answer() as T;
      },
    },
    event: {
      listen: async <T>(event: string, handler: Handler<T>) => {
        if (event === "chat://event") chatHandlers.push((e) => handler(e as { payload: T }));
        return () => {};
      },
    },
  };
  return chatHandlers;
}

async function flush(rounds = 8) {
  for (let i = 0; i < rounds; i += 1) await Promise.resolve();
}

function buttonNamed(root: HTMLElement, text: string): HTMLButtonElement {
  const button = [...root.querySelectorAll("button")].find((b) =>
    (b.textContent ?? "").includes(text),
  );
  expect(button, `button "${text}" rendered`).toBeTruthy();
  return button!;
}

const disposers: (() => void)[] = [];

// jsdom implements no layout, so the timeline's scroll-to-bottom is a no-op.
beforeAll(() => {
  Object.defineProperty(window.HTMLElement.prototype, "scrollTo", {
    value: () => {},
    configurable: true,
  });
});

afterEach(() => {
  delete window.__TAURI__;
  for (const dispose of disposers.splice(0)) dispose();
});

async function mountApp(commands: Record<string, () => unknown>) {
  const emit = shell({
    startup_state: () => ({ state: "open" }),
    conversations: () => [CONVERSATION],
    timeline: () => [],
    ...commands,
  });
  const root = document.createElement("div");
  document.body.append(root);
  disposers.push(() => root.remove());
  disposers.push(render(App, root));
  await flush();
  buttonNamed(root, "Peer").click();
  await flush();
  return { root, emit };
}

describe("gap notice", () => {
  it("appears when the gap is detected while the conversation is already open", async () => {
    const { root, emit } = await mountApp({});
    expect(root.textContent).not.toContain(t("gap.notice"));

    for (const handler of emit) {
      handler({ payload: { type: "gap_detected", groupId: GROUP, throughSequence: 833 } });
    }
    await flush();

    expect(root.textContent).toContain(t("gap.notice"));
  });

  it("clears once resolve reports the gap gone", async () => {
    const resolved: string[] = [];
    const { root, emit } = await mountApp({
      resolve_gap: () => {
        resolved.push("resolve_gap");
        return { merged: 0, gapsRemaining: false };
      },
    });
    for (const handler of emit) {
      handler({ payload: { type: "gap_detected", groupId: GROUP, throughSequence: 833 } });
    }
    await flush();
    expect(root.textContent).toContain(t("gap.notice"));

    buttonNamed(root, t("gap.resolve")).click();
    await flush();

    expect(resolved).toEqual(["resolve_gap"]);
    expect(root.textContent).not.toContain(t("gap.notice"));
  });
});
