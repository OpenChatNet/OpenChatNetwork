// @vitest-environment jsdom
// Wording of files and original pictures (docs/15 §8.2, §8.1): a failed
// transfer by its class, never by its raw code; the list's preview by kind.
import { afterEach, describe, expect, it, vi } from "vitest";
import { setLocalePref, t } from "./i18n";
import { attachmentFailCopy, attachmentRetryable, groupPreview, mediaErrorCopy, retryErrorCopy } from "./mapping";
import { CONVERSATION, GROUP_CONVERSATION } from "./testShell";

afterEach(() => setLocalePref("auto"));

describe("attachment wording", () => {
  it("words_a_failed_transfer_in_five_lines", () => {
    expect(attachmentFailCopy(5001)).toBe(t("chat.file.reason.unsupported"));
    expect(attachmentFailCopy(9004)).toBe(t("chat.file.reason.unsupported"));
    expect(attachmentFailCopy(5004)).toBe(t("chat.file.reason.relayFull"));
    expect(attachmentFailCopy(5003)).toBe(t("chat.file.reason.gone"));
    expect(attachmentFailCopy(5003)).not.toBe(t("chat.file.expired"));
    for (const code of [2002, 2003, 2004, 2005, 2006]) {
      expect(attachmentFailCopy(code)).toBe(t("chat.file.reason.unauthorized"));
    }
    expect(attachmentFailCopy(9002)).toBe(t("chat.file.reason.failed"));
    expect(attachmentFailCopy(9003)).toBe(t("chat.file.reason.failed"));
    expect(attachmentFailCopy(0)).toBe(t("chat.file.reason.failed"));
  });

  it("codes_that_deliberately_have_no_line_of_their_own_do_not_warn_and_a_new_one_stays_out_of_the_copy", () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    // Codes the shell and the relays really emit that take the generic line on purpose.
    for (const code of [1002, 3001, 3006, 5002, 5005, 5006, 5007, 5008, 9001, 9002, 9003, 0]) {
      expect(attachmentFailCopy(code)).toBe(t("chat.file.reason.failed"));
    }
    expect(warn).not.toHaveBeenCalled();
    const unmapped = attachmentFailCopy(7777);
    expect(unmapped).toBe(t("chat.file.reason.failed"));
    expect(unmapped).not.toContain("7777");
    expect(warn).toHaveBeenCalledTimes(1);
  });

  it("only_a_file_whose_no_address_this_version_understands_is_not_worth_another_try", () => {
    expect(attachmentRetryable(9001)).toBe(false);
    expect(attachmentRetryable(5003)).toBe(false); // the relay's copy is gone: trying again cannot bring it back
    for (const code of [0, 9002, 9003, 9004, 5001, 5004, 2002]) {
      expect(attachmentRetryable(code)).toBe(true);
    }
  });

  it("the_composer_says_why_a_file_did_not_go", () => {
    expect(mediaErrorCopy("attachment_too_large", "Attachment(TooLarge)")).toBe(t("chat.attach.tooLarge"));
    expect(mediaErrorCopy("attachment_invalid", "x")).toBe(t("chat.attach.invalid"));
    expect(mediaErrorCopy("attachment_file_gone", "x")).toBe(t("chat.attach.gone"));
    expect(retryErrorCopy("attachment_file_gone", "x")).toBe(t("chat.attach.gone"));
  });

  it("previews_a_file_and_an_original_by_their_word_and_name", () => {
    setLocalePref("en");
    const file = { ...CONVERSATION, lastMessageKind: "file" as const, lastMessagePreview: "notes.txt" };
    expect(groupPreview(file)).toBe("[File] notes.txt");
    expect(groupPreview({ ...file, lastMessageKind: "picture_file", lastMessagePreview: "holiday.jpg" })).toBe(
      "[Picture] holiday.jpg",
    );
    expect(groupPreview({ ...GROUP_CONVERSATION, lastMessageKind: "file", lastMessagePreview: "notes.txt", lastMessageSenderName: "Ada" })).toBe(
      "Ada: [File] notes.txt",
    );
  });
});
