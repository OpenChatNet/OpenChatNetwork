// @vitest-environment jsdom
// Component test: the optional greeting on the add-contact form (2026-12-01)
// rides both ways of adding, typed or imported, and clears with the card.
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AddContactOutcome } from "./bindings";
import { t } from "./i18n";
import { flush, flushUntil, installDomStubs, mountApp, buttonNamed, titledButton, type CommandTable } from "./testShell";

installDomStubs();

afterEach(() => vi.restoreAllMocks());

const CARD = "ab".repeat(40);
const REQUESTED: AddContactOutcome = { kind: "requested", userId: "cd".repeat(32) };

/** The contacts page with the conversation list already loaded. */
async function openContacts(commands: CommandTable = {}) {
  const app = await mountApp(commands);
  await flushUntil(() => [...app.root.querySelectorAll("button")].some((b) => (b.textContent ?? "").includes("Peer")));
  titledButton(app.root, t("nav.contacts")).click();
  await flush();
  return app;
}

function textarea(root: HTMLElement, placeholder: string): HTMLTextAreaElement {
  return root.querySelector<HTMLTextAreaElement>(`textarea[placeholder="${placeholder}"]`)!;
}

function type(box: HTMLTextAreaElement, value: string) {
  box.value = value;
  box.dispatchEvent(new Event("input", { bubbles: true }));
}

describe("the greeting on an application", () => {
  it("is optional, at most 80 characters, and goes with the typed card", async () => {
    const addContact = vi.fn(() => REQUESTED);
    const app = await openContacts({ add_contact: addContact });
    const greeting = textarea(app.root, t("friends.greetingPlaceholder"));
    expect(greeting.maxLength).toBe(80);
    const card = textarea(app.root, t("contacts.addPlaceholder"));

    // No greeting: null goes out, the application is sent all the same.
    type(card, CARD);
    buttonNamed(app.root, t("contacts.addBtn")).click();
    await flushUntil(() => addContact.mock.calls.length === 1);
    expect(addContact).toHaveBeenLastCalledWith({ cardHex: CARD, greeting: null });

    type(greeting, "  Hi, it's Ada  ");
    buttonNamed(app.root, t("contacts.addBtn")).click();
    await flushUntil(() => addContact.mock.calls.length === 2);
    expect(addContact).toHaveBeenLastCalledWith({ cardHex: CARD, greeting: "Hi, it's Ada" });
    // Both fields are cleared with the sent application.
    await flushUntil(() => textarea(app.root, t("contacts.addPlaceholder")).value === "");
    expect(textarea(app.root, t("friends.greetingPlaceholder")).value).toBe("");
  });

  it("goes with a card imported from a file, and stays for a retry after a refusal", async () => {
    const addContact = vi
      .fn<() => Promise<typeof REQUESTED>>()
      .mockRejectedValueOnce({ code: "no_relays", message: "raw" })
      .mockResolvedValueOnce(REQUESTED);
    const app = await openContacts({ add_contact: addContact });
    type(textarea(app.root, t("friends.greetingPlaceholder")), "from the office");
    const file = new File([CARD], "card.txt", { type: "text/plain" });
    // jsdom's File has no `text()`; the browser reads the bytes.
    Object.defineProperty(file, "text", { value: () => Promise.resolve(CARD) });
    const input = app.root.querySelector<HTMLInputElement>('[data-testid="card-file-input"]')!;
    Object.defineProperty(input, "files", { value: [file], configurable: true });
    input.dispatchEvent(new Event("change", { bubbles: true }));
    // The file is read on its own timer; `flush` only drains microtasks.
    await new Promise((resolve) => setTimeout(resolve, 20));
    await flushUntil(() => addContact.mock.calls.length === 1);
    expect(addContact).toHaveBeenCalledTimes(1);
    // A refused add keeps what was typed, greeting included, for the retry.
    expect(textarea(app.root, t("friends.greetingPlaceholder")).value).toBe("from the office");
    type(textarea(app.root, t("contacts.addPlaceholder")), CARD);
    buttonNamed(app.root, t("contacts.addBtn")).click();
    await flushUntil(() => addContact.mock.calls.length === 2);
    expect(addContact).toHaveBeenLastCalledWith({ cardHex: CARD, greeting: "from the office" });
    await flushUntil(() => textarea(app.root, t("friends.greetingPlaceholder")).value === "");
  });

  it("words a refused over-long greeting, never the raw message", async () => {
    const app = await openContacts({
      add_contact: () => {
        throw { code: "greeting_too_long", message: "greeting over 320 bytes" };
      },
    });
    type(textarea(app.root, t("contacts.addPlaceholder")), CARD);
    type(textarea(app.root, t("friends.greetingPlaceholder")), "too long somehow");
    buttonNamed(app.root, t("contacts.addBtn")).click();
    await flushUntil(() => (app.root.textContent ?? "").includes(t("contacts.error.greetingTooLong")));
    expect(app.root.textContent).toContain(t("contacts.error.greetingTooLong"));
    expect(app.root.textContent).not.toContain("greeting over 320 bytes");
    // What was typed stays for a shorter retry.
    expect(textarea(app.root, t("friends.greetingPlaceholder")).value).toBe("too long somehow");
  });
});
