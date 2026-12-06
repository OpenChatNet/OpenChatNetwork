// @vitest-environment jsdom
// The paste preview bar (V1.3 spec §3.1): a thumbnail, the hint, a way
// out — and the thumbnail's url does not outlive the bar.
import { describe, expect, it } from "vitest";
import PastePreview from "./components/PastePreview";
import { t } from "./i18n";
import { disposeApps, installDomStubs, mountComponent, stubObjectUrls } from "./testShell";

installDomStubs();

describe("paste preview", () => {
  it("shows_the_picture_the_hint_and_a_way_out", () => {
    const urls = stubObjectUrls();
    const sent: number[] = [];
    const cancelled: number[] = [];
    const root = mountComponent(() => (
      <PastePreview
        picture={{ mime: "image/webp", bytes: new Uint8Array([1, 2, 3]), width: 360, height: 240 }}
        onSend={() => sent.push(1)}
        onCancel={() => cancelled.push(1)}
      />
    ));
    expect(root.querySelector('[data-testid="paste-preview"]')).not.toBeNull();
    expect(root.textContent).toContain(t("paste.hint"));
    expect(root.querySelector("img")!.getAttribute("src")).toBe(urls.created[0]);
    expect(urls.created).toHaveLength(1);
    (root.querySelector('[data-testid="paste-cancel"]') as HTMLElement).click();
    expect(cancelled).toHaveLength(1);
    expect(sent).toHaveLength(0);
    // The bar goes: its url is revoked, not leaked.
    disposeApps();
    expect(urls.revoked).toEqual([urls.created[0]]);
  });
});
