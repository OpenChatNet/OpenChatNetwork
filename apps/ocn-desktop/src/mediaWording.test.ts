// @vitest-environment jsdom
// Wording of inline media (V1.3 spec §10): failures by code, previews by kind.
import { afterEach, describe, expect, it, vi } from "vitest";
import { setLocalePref, t } from "./i18n";
import { groupPreview, mediaErrorCopy, mediaKindCopy, voiceErrorCopy } from "./mapping";
import { CONVERSATION, GROUP_CONVERSATION } from "./testShell";

afterEach(() => setLocalePref("auto"));

describe("media wording", () => {
  it("words_a_media_failure_by_its_code", () => {
    expect(mediaErrorCopy("media_too_large", "ImageMedia(TooLarge)")).toBe(t("media.error.tooLarge"));
    expect(mediaErrorCopy("media_invalid", "x")).toBe(t("media.error.invalid"));
    expect(mediaErrorCopy("image_unreadable", "")).toBe(t("media.error.unreadable"));
    expect(mediaErrorCopy("sticker_too_large", "")).toBe(t("media.error.stickerTooLarge"));
    expect(mediaErrorCopy("not_found", "x")).toBe(t("media.error.gone"));
    expect(mediaErrorCopy("no_relays", "x")).toBe(t("chats.retry.noRelays"));
    expect(mediaErrorCopy("save_failed", "x")).toBe(t("media.error.saveFailed"));
    expect(mediaErrorCopy("service_down", "pump gone")).toBe(t("auth.error.generic"));
  });

  it("an_unknown_code_is_a_generic_failure_and_the_detail_stays_in_the_console", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect(mediaErrorCopy("something_new", "raw detail")).toBe(t("media.error.failed"));
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it("known_but_generic_codes_take_the_generic_line_without_the_warning", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    // Codes the shell really emits (internal, store, locked, compress_failed): the generic line is deliberate.
    for (const code of ["internal", "store", "locked", "compress_failed"]) {
      expect(mediaErrorCopy(code, "raw detail")).toBe(t("media.error.failed"));
    }
    expect(warn).not.toHaveBeenCalled();
    // An unknown code still warns.
    expect(mediaErrorCopy("something_new", "raw detail")).toBe(t("media.error.failed"));
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it("words_a_voice_failure_and_says_nothing_for_a_cancelled_take", () => {
    expect(voiceErrorCopy("unsupported")).toBe(t("voice.error.unsupported"));
    expect(voiceErrorCopy("denied")).toBe(t("voice.error.denied"));
    expect(voiceErrorCopy("noDevice")).toBe(t("voice.error.noDevice"));
    expect(voiceErrorCopy("failed")).toBe(t("voice.error.failed"));
    expect(voiceErrorCopy("tooShort")).toBe(t("voice.error.tooShort"));
    expect(voiceErrorCopy("cancelled")).toBe("");
    expect(voiceErrorCopy("nope")).toBe("");
  });

  it("previews_a_media_row_as_its_kind_with_the_sender_in_a_group", () => {
    setLocalePref("en");
    expect(mediaKindCopy("image")).toBe("[Picture]");
    expect(mediaKindCopy("sticker")).toBe("[Sticker]");
    expect(mediaKindCopy("voice")).toBe("[Voice]");
    expect(groupPreview({ ...CONVERSATION, lastMessageKind: "image", lastMessagePreview: null })).toBe("[Picture]");
    expect(
      groupPreview({ ...GROUP_CONVERSATION, lastMessageKind: "voice", lastMessagePreview: null, lastMessageSenderName: "Ada" }),
    ).toBe("Ada: [Voice]");
    expect(groupPreview({ ...GROUP_CONVERSATION, lastMessageKind: "sticker", lastMessagePreview: null })).toBe("[Sticker]");
  });
});
