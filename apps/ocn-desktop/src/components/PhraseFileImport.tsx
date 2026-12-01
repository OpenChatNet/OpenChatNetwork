import { t } from "../i18n";
import { readPhraseFile } from "../phraseFile";

const LINK_BTN =
  "self-start cursor-pointer text-[12px] font-medium text-[var(--accent)] hover:underline disabled:cursor-not-allowed disabled:opacity-50";

/**
 * "Import from file" under a recovery-phrase textarea: a hidden file
 * input behind a link-style button. Picking a file only fills the
 * textarea — the words are then checked by the backend like typed ones.
 * A file without a 24-word phrase is reported through `onError`.
 */
export default function PhraseFileImport(props: {
  id: string;
  disabled?: boolean;
  onPhrase: (phrase: string) => void;
  onError: (message: string) => void;
}) {
  let input: HTMLInputElement | undefined;

  const onPick = async (file: File | undefined) => {
    if (!file) return;
    // A fresh attempt: an earlier complaint no longer applies.
    props.onError("");
    const result = await readPhraseFile(file);
    if (result.ok) props.onPhrase(result.phrase);
    else props.onError(t("auth.importPhraseNo24"));
  };

  return (
    <>
      <button type="button" class={LINK_BTN} disabled={props.disabled} onClick={() => input?.click()}>
        {t("auth.importPhraseFile")}
      </button>
      <input
        ref={input}
        type="file"
        accept=".txt,.text,text/plain"
        class="hidden"
        data-testid={`phrase-file-${props.id}`}
        onChange={(e) => {
          // Cleared first, so picking the same file again fires again.
          const file = e.currentTarget.files?.[0];
          e.currentTarget.value = "";
          void onPick(file);
        }}
      />
    </>
  );
}
