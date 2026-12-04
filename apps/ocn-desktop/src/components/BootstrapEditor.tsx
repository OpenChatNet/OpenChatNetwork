import { Show, createSignal, onMount } from "solid-js";
import { cmd, errorCode, errorMessage, type BootstrapViewDto } from "../bindings";
import { bootstrapErrorCopy } from "../mapping";
import { t } from "../i18n";

const FIELD =
  "w-full rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[12px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)] read-only:opacity-60";

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2 text-[12.5px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50";

const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";

type Note = { kind: "ok" | "bad"; text: string } | null;

/**
 * The bootstrap list editor (relays page): `relays.txt` in the config
 * dir, one multiaddr per line. Files only, so it works before an identity
 * exists; what is saved takes effect at the next start, which the hint
 * says. Read-only while `OCN_BOOTSTRAP` is set, since that wins.
 */
export default function BootstrapEditor() {
  const [view, setView] = createSignal<BootstrapViewDto | null>(null);
  const [text, setText] = createSignal("");
  const [loadError, setLoadError] = createSignal("");
  const [note, setNote] = createSignal<Note>(null);
  const [busy, setBusy] = createSignal(false);

  const load = async () => {
    try {
      const v = await cmd.bootstrapView();
      setView(v);
      setText(v.text);
      setLoadError("");
    } catch (e) {
      setLoadError(t("relays.bootstrap.loadFailed"));
      console.warn(`bootstrap view failed: code=${errorCode(e)} message=${errorMessage(e)}`);
    }
  };

  onMount(() => void load());

  // The list on disk is the view's text; an edit that comes back to it
  // has nothing to save.
  const dirty = () => view() !== null && text() !== view()!.text;
  const readOnly = () => view()?.source === "env";

  const save = async () => {
    if (busy() || readOnly() || !dirty()) return;
    setBusy(true);
    try {
      const result = await cmd.bootstrapSave(text());
      if (result.invalidLines.length > 0) {
        setNote({ kind: "bad", text: t("relays.bootstrap.invalidLines", { lines: result.invalidLines.join(", ") }) });
      } else {
        // Read the view back: the user may have added, removed or moved the
        // `replace` directive, and what the file now means is the loader's to say.
        await load();
        setNote({ kind: "ok", text: t("relays.bootstrap.saved") });
      }
    } catch (e) {
      setNote({ kind: "bad", text: bootstrapErrorCopy(errorCode(e), errorMessage(e)) });
    } finally {
      setBusy(false);
    }
  };

  const reset = async () => {
    if (busy() || readOnly()) return;
    setBusy(true);
    try {
      await cmd.bootstrapReset();
      await load();
      setNote({ kind: "ok", text: t("relays.bootstrap.resetDone") });
    } catch (e) {
      setNote({ kind: "bad", text: bootstrapErrorCopy(errorCode(e), errorMessage(e)) });
    } finally {
      setBusy(false);
    }
  };

  return (
    <section data-testid="bootstrap-editor" class="rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
      <h2 class="text-[14px] font-semibold text-[var(--text-primary)]">{t("relays.bootstrap.title")}</h2>
      <p class="mt-1.5 text-[12px] leading-relaxed text-[var(--text-secondary)]">{t("relays.bootstrap.hint")}</p>
      <Show when={view()?.source === "env"}>
        <p class="mt-2 text-[12px] text-[var(--warning)]">{t("relays.bootstrap.envNote")}</p>
      </Show>
      <Show when={view()?.replacesSeed}>
        <p data-testid="bootstrap-replace-note" class="mt-2 text-[12px] text-[var(--warning)]">
          {t("relays.bootstrap.replaceNote")}
        </p>
      </Show>
      <Show when={loadError()}>
        <div class="mt-2 text-[12px] text-[var(--danger)]">{loadError()}</div>
      </Show>
      <textarea
        data-testid="bootstrap-text"
        class={`${FIELD} mt-3 min-h-[88px] resize-y`}
        spellcheck={false}
        readOnly={readOnly()}
        disabled={view() === null}
        value={text()}
        onInput={(e) => {
          setText(e.currentTarget.value);
          setNote(null);
        }}
      />
      <div class="mt-3 flex items-center gap-2.5">
        <button type="button" class={PRIMARY_BTN} disabled={busy() || readOnly() || !dirty()} onClick={() => void save()}>
          {t("relays.bootstrap.save")}
        </button>
        <button type="button" class={QUIET_BTN} disabled={busy() || readOnly() || view()?.source === "builtIn"} onClick={() => void reset()}>
          {t("relays.bootstrap.reset")}
        </button>
        <Show when={note()}>
          {(n) => (
            <span data-testid="bootstrap-note" class={`text-[12px] ${n().kind === "bad" ? "text-[var(--danger)]" : "text-[var(--text-secondary)]"}`}>
              {n().text}
            </span>
          )}
        </Show>
      </div>
    </section>
  );
}
